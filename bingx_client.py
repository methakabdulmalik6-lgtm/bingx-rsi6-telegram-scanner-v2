"""P05: conservative process-wide pacing and bounded retries for public GETs."""
import logging
import math
import threading
import time
from collections import Counter
from datetime import timezone
from email.utils import parsedate_to_datetime

import requests
from market_data import MarketDataError


class BingXRequestError(RuntimeError):
    """Sanitized request failure with scheduling hints (P06)."""

    def __init__(self, message, *, retryable=False, systemic=False, deferred=False):
        super().__init__(message)
        self.retryable = retryable
        self.systemic = systemic
        self.deferred = deferred


def retry_after_seconds(value, wall_clock=time.time):
    if not value:
        return 0.0
    try:
        seconds = float(value)
    except (ValueError, TypeError):
        try:
            stamp = parsedate_to_datetime(value)
            if stamp.tzinfo is None:
                stamp = stamp.replace(tzinfo=timezone.utc)
            seconds = stamp.timestamp() - wall_clock()
        except (ValueError, TypeError, OverflowError, OSError):
            return 0.0
    return max(0.0, seconds) if math.isfinite(seconds) else 0.0


class BingXClient:
    # Conservative shared spacing, not a claim about the maximum combined quota.
    BASE_INTERVAL = 1.05
    MAX_INTERVAL = 8.4
    MAX_ATTEMPTS = 4
    MAX_COOLDOWN_WAIT = 60.0
    RECOVERY_SUCCESSES = 20
    RETRYABLE_HTTP = {408, 500, 502, 503, 504}

    def __init__(self, base_url, *, clock=time.monotonic, sleep=time.sleep,
                 wall_clock=time.time):
        self.base_url = base_url
        self.clock = clock
        self.sleep = sleep
        self.wall_clock = wall_clock
        self.lock = threading.Lock()
        self.interval = self.BASE_INTERVAL
        self.last_finish = None
        self.cooldown_until = 0.0
        self.success_streak = 0
        self.counts = Counter()

    def snapshot(self):
        with self.lock:
            return {**self.counts, 'interval_seconds': self.interval,
                    'cooldown_remaining_seconds': max(0, self.cooldown_until - self.clock())}

    def _rate_limited(self, attempt, retry_after):
        self.counts['rate_limited'] += 1
        self.success_streak = 0
        self.interval = min(self.MAX_INTERVAL, self.interval * 2)
        cooldown = max(5.0 * 2 ** (attempt - 1), retry_after)
        self.cooldown_until = max(self.cooldown_until, self.clock() + cooldown)
        logging.warning('P05 BingX rate limit: shared cooldown %.2fs, spacing %.2fs',
                        cooldown, self.interval)

    def _success(self):
        self.counts['successful_requests'] += 1
        self.success_streak += 1
        if self.success_streak >= self.RECOVERY_SUCCESSES:
            self.interval = max(self.BASE_INTERVAL, self.interval / 2)
            self.success_streak = 0

    def get(self, session_factory, path, params=None, *, stop_requested=None):
        """Each physical attempt is paced; no automatic redirects or adapter retries."""
        def check_stop():
            if stop_requested is not None and stop_requested():
                raise BingXRequestError('BingX request deferred for session shutdown', retryable=True, deferred=True)

        def pause(seconds):
            if stop_requested is None:
                self.sleep(seconds)
                return
            end = self.clock() + seconds
            while self.clock() < end:
                check_stop()
                self.sleep(min(1.0, max(0, end - self.clock())))
            check_stop()

        for attempt in range(1, self.MAX_ATTEMPTS + 1):
            # Serialize actual transport calls across endpoints. Release the lock
            # during pacing waits; check the shared cooldown again after waking.
            while True:
                check_stop()
                with self.lock:
                    check_stop()
                    now = self.clock()
                    cooldown = self.cooldown_until - now
                    if cooldown > self.MAX_COOLDOWN_WAIT:
                        self.counts['cooldown_skips'] += 1
                        self.counts['failed_requests'] += 1
                        raise BingXRequestError(f'BingX shared cooldown active for {path}; deferred ({cooldown:.1f}s)', retryable=True, systemic=True, deferred=True)
                    spacing = 0 if self.last_finish is None else self.last_finish + self.interval - now
                    wait = max(0, cooldown, spacing)
                    if wait <= 0:
                        self.counts['attempts'] += 1
                        if attempt > 1:
                            self.counts['retries'] += 1
                        try:
                            result, error, retryable = self._attempt(session_factory, path, params, attempt)
                        finally:
                            self.last_finish = self.clock()
                        if error is None:
                            self._success()
                            return result
                        self.success_streak = 0
                        if isinstance(error, BingXRequestError):
                            error.retryable = retryable
                            error.systemic = error.systemic or retryable
                        if not retryable or attempt == self.MAX_ATTEMPTS:
                            self.counts['failed_requests'] += 1
                            raise error
                        break
                pause(wait)
            logging.warning('P05 BingX retry %s/%s %s: %s', attempt + 1,
                            self.MAX_ATTEMPTS, path, error)
            # Local transient backoff, in addition to shared rate-limit cooldown.
            pause(2 ** (attempt - 1))
        raise AssertionError('unreachable')

    def _attempt(self, session_factory, path, params, attempt):
        try:
            response = session_factory().get(self.base_url + path, params=params or {},
                                             timeout=(5, 25), allow_redirects=False)
        except (requests.exceptions.SSLError, requests.exceptions.InvalidURL,
                requests.exceptions.InvalidSchema) as exc:
            return None, BingXRequestError(f'BingX transport {type(exc).__name__} for {path}', systemic=True), False
        except (requests.exceptions.Timeout, requests.exceptions.ConnectionError,
                requests.exceptions.ChunkedEncodingError) as exc:
            self.counts['transient_errors'] += 1
            return None, BingXRequestError(f'BingX transport {type(exc).__name__} for {path}'), True
        except requests.exceptions.RequestException as exc:
            return None, BingXRequestError(f'BingX transport {type(exc).__name__} for {path}'), False

        status = response.status_code
        retry_after = retry_after_seconds(response.headers.get('Retry-After'), self.wall_clock)
        if status == 429:
            self.counts['http_429'] += 1
            self._rate_limited(attempt, retry_after)
            return None, BingXRequestError(f'BingX HTTP 429 for {path}'), True
        if status in self.RETRYABLE_HTTP:
            self.counts['transient_errors'] += 1
            if retry_after:
                self.cooldown_until = max(self.cooldown_until, self.clock() + retry_after)
            return None, BingXRequestError(f'BingX HTTP {status} for {path}'), True
        if not 200 <= status < 300:
            return None, BingXRequestError(f'BingX HTTP {status} for {path}', systemic=status in (401, 403)), False
        try:
            payload = response.json()
        except ValueError:
            self.counts['transient_errors'] += 1
            return None, BingXRequestError(f'Invalid BingX JSON for {path}'), True
        if not isinstance(payload, dict):
            return None, BingXRequestError(f'Unexpected BingX response for {path}'), False
        code = payload.get('code')
        if type(code) in (int, str) and str(code) == '100410':
            self.counts['code_100410'] += 1
            self._rate_limited(attempt, retry_after)
            return None, BingXRequestError(f'BingX error 100410 for {path}'), True
        if type(code) not in (int, str) or str(code) != '0':
            # Do not log arbitrary server messages or request URLs/parameters.
            safe_code = str(code) if type(code) is int or (isinstance(code, str) and code.isascii() and code.isdigit() and len(code) <= 12) else 'invalid'
            return None, BingXRequestError(f'BingX error {safe_code} for {path}'), False
        if 'data' not in payload or payload['data'] is None:
            return None, MarketDataError(f'Missing BingX data for {path}'), False
        return payload['data'], None, False
