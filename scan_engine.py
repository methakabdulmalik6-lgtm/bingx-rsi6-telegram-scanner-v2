"""P06 bounded pair scheduler. No API, Telegram or persistent state side effects."""
from dataclasses import dataclass, field
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
import logging
import math
import time

from bingx_client import BingXRequestError
from market_data import MarketDataError


@dataclass(frozen=True)
class Failure:
    reason: str
    retryable: bool = False
    systemic: bool = False
    deferred: bool = False


@dataclass
class ScanReport:
    expected: tuple
    results: dict = field(default_factory=dict)
    failures: dict = field(default_factory=dict)
    attempts: dict = field(default_factory=dict)
    first_pass_successes: int = 0
    recovered: int = 0
    stop_reason: str = ''
    elapsed_seconds: float = 0.0
    dispatch_counts: dict = field(default_factory=dict)
    dispatch_deferred: tuple = ()

    @property
    def unattempted(self):
        return tuple(p for p in self.expected if p not in self.attempts)

    @property
    def missing(self):
        return tuple(p for p in self.expected if p not in self.results)

    @property
    def next_priority(self):
        # Previously unserved pairs go before failed pairs; healthy pairs follow.
        return tuple(dict.fromkeys(self.dispatch_deferred + self.unattempted + tuple(p for p in self.missing if p in self.attempts)))

    @property
    def coverage(self):
        return 100 * len(self.results) / len(self.expected) if self.expected else 0.0


def _run_pair(scan, pair):
    try:
        item = scan(*pair)
        if not isinstance(item, dict) or (item.get('symbol'), item.get('timeframe')) != pair:
            raise MarketDataError('Invalid scan result identity')
        rsi = item.get('rsi')
        if isinstance(rsi, bool) or not isinstance(rsi, (float, int)) or not math.isfinite(rsi) or not 0 <= rsi <= 100:
            raise MarketDataError('Invalid or unavailable RSI')
        return item, None
    except BingXRequestError as exc:
        return None, Failure(str(exc), exc.retryable, exc.systemic, exc.deferred)
    except MarketDataError as exc:
        # A newly listed market with insufficient history is not repaired by rapid retry.
        return None, Failure(str(exc), retryable='Not enough candles' not in str(exc))
    except Exception as exc:
        # Never log arbitrary exception strings (may contain request URLs/secrets).
        return None, Failure('Unexpected worker error: ' + type(exc).__name__)


def next_cycle_delay(pause, outage_streak, cooldown, remaining):
    """Bound the pause by remaining session time, honoring P05 shared cooldown."""
    outage_delay = min(300, 30 * 2 ** min(outage_streak - 1, 4)) if outage_streak else 0
    return min(max(0.0, pause, outage_delay, cooldown), max(0.0, remaining))


def scan_pairs(symbols, timeframes, scan, *, priority=(), max_workers=4,
               systemic_limit=4, deadline=None, cooldown_remaining=lambda: 0,
               clock=time.monotonic, on_result=None, stop_requested=lambda: False):
    """One first pass over unique active pairs, then at most one retry pass.

    Bounded in-flight work. A shared long cooldown or repeated systemic errors
    stops new submissions; already running tasks finish. Priority is in-memory
    across cycles, never permission to skip healthy pairs in a normal cycle.
    on_result runs once per validated pair (including recovery), on the scheduler
    thread. It must enqueue promptly, not perform network I/O.
    """
    if max_workers < 1 or systemic_limit < 1:
        raise ValueError('Positive worker and circuit limits required')
    started = clock()
    expected = tuple(dict.fromkeys((s, tf) for s in symbols for tf in timeframes))
    active = set(expected)
    order = tuple(dict.fromkeys([p for p in priority if p in active] + list(expected)))
    report = ScanReport(order)
    systemic_streak = 0

    def should_stop():
        if report.stop_reason:
            return True
        if stop_requested():
            report.stop_reason = 'shutdown'
        elif deadline is not None and clock() >= deadline:
            report.stop_reason = 'deadline'
        elif cooldown_remaining() > 60:
            report.stop_reason = 'shared_cooldown'
        return bool(report.stop_reason)

    def run_pass(pool, pairs, retry=False):
        nonlocal systemic_streak
        queue = iter(pairs)
        pending = {}
        exhausted = False
        while pending or not exhausted:
            while not exhausted and len(pending) < max_workers and not should_stop():
                try:
                    pair = next(queue)
                except StopIteration:
                    exhausted = True
                    break
                report.attempts[pair] = report.attempts.get(pair, 0) + 1
                pending[pool.submit(_run_pair, scan, pair)] = pair
            if not pending:
                break
            done, _ = wait(pending, return_when=FIRST_COMPLETED)
            for future in done:
                pair = pending.pop(future)
                result, failure = future.result()
                if failure is None:
                    report.results[pair] = result
                    if on_result is not None:
                        on_result(result)
                    report.failures.pop(pair, None)
                    systemic_streak = 0
                    if retry:
                        report.recovered += 1
                    else:
                        report.first_pass_successes += 1
                else:
                    report.failures[pair] = failure
                    logging.warning('P06 pair failed %s %s attempt %s: %s', *pair,
                                    report.attempts[pair], failure.reason)
                    if failure.deferred:
                        report.stop_reason = report.stop_reason or 'shared_cooldown'
                    if failure.systemic:
                        systemic_streak += 1
                        if systemic_streak >= systemic_limit:
                            report.stop_reason = report.stop_reason or 'systemic_failures'
                    else:
                        systemic_streak = 0
            should_stop()

    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        run_pass(pool, order)
        if not should_stop():
            retry_pairs = [p for p in order if p in report.failures and report.failures[p].retryable]
            run_pass(pool, retry_pairs, retry=True)
    report.elapsed_seconds = clock() - started
    return report
