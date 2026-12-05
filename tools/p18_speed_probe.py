"""P18 isolated read-only full-scope benchmark; no alerts, orders or state writes."""
import argparse
import json
import logging
import math
import sys
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from bingx_client import BingXClient, BingXRequestError
from market_data import MarketDataError, active_contracts, integer, symbol_text, number, MIN_EPOCH_MS
from tools import p171_scope_probe as p
from tools.p182_history import recover_history


class P18Client(BingXClient):
    """Serial public reads with bounded adaptive request spacing."""

    # BingX publishes a shared 500/10s market-data limit per IP. Keep the
    # original 1.05s floor because this runner cannot see other IP traffic.
    MAX_INTERVAL = 2.5
    RATE_LIMIT_STEP = 0.25
    RECOVERY_SUCCESSES = 20

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.last_start = None
        self.wait_seconds = 0.0
        self.transport_seconds = 0.0
        self.min_start_gap = None

    def _rate_limited(self, attempt, retry_after):
        self.counts['rate_limited'] += 1
        self.success_streak = 0
        self.interval = min(self.MAX_INTERVAL, self.interval + self.RATE_LIMIT_STEP)
        cooldown = max(5.0 * 2 ** (attempt - 1), retry_after)
        self.cooldown_until = max(self.cooldown_until, self.clock() + cooldown)
        logging.warning('P18 BingX rate limit: shared cooldown %.2fs, spacing %.2fs',
                          cooldown, self.interval)

    def _success(self):
        self.counts['successful_requests'] += 1
        self.success_streak += 1
        if self.success_streak >= self.RECOVERY_SUCCESSES:
            self.interval = max(self.BASE_INTERVAL, self.interval - self.RATE_LIMIT_STEP)
            self.success_streak = 0

    def snapshot(self):
        data = super().snapshot()
        data.update(wait_seconds=round(self.wait_seconds, 3),
                    transport_seconds=round(self.transport_seconds, 3),
                    min_start_gap_seconds=self.min_start_gap,
                    pacing='serial_start_to_start', base_interval_seconds=self.BASE_INTERVAL,
                    max_interval_seconds=self.MAX_INTERVAL)
        return data

    def get(self, session_factory, path, params=None, *, stop_requested=None):
        def check():
            if stop_requested and stop_requested():
                raise BingXRequestError('BingX request deferred for deadline', deferred=True, retryable=True)

        def pause(seconds):
            end = self.clock() + seconds
            while self.clock() < end:
                check()
                before = self.clock()
                self.sleep(min(1.0, end - before))
                self.wait_seconds += self.clock() - before
            check()

        # Hold lock across a logical request including its retries; strictly serial.
        with self.lock:
            retry_at = 0.0
            for attempt in range(1, self.MAX_ATTEMPTS + 1):
                check()
                now = self.clock()
                cooldown = self.cooldown_until - now
                if cooldown > self.MAX_COOLDOWN_WAIT:
                    self.counts['cooldown_skips'] += 1
                    self.counts['failed_requests'] += 1
                    raise BingXRequestError('BingX shared cooldown active; deferred', retryable=True, systemic=True, deferred=True)
                spacing = 0 if self.last_start is None else self.last_start + self.interval - now
                pause(max(0, cooldown, spacing, retry_at - now))
                start = self.clock()
                if self.last_start is not None:
                    gap = start - self.last_start
                    self.min_start_gap = gap if self.min_start_gap is None else min(gap, self.min_start_gap)
                self.last_start = start
                self.counts['attempts'] += 1
                if attempt > 1:
                    self.counts['retries'] += 1
                try:
                    result, error, retryable = self._attempt(session_factory, path, params, attempt)
                finally:
                    self.transport_seconds += self.clock() - start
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
                # Wait once for the largest of local backoff, server cooldown
                # and spacing. The next iteration enforces shared constraints.
                retry_at = self.clock() + 2 ** (attempt - 1)
        raise AssertionError('unreachable')


def ticker_valid(raw):
    if isinstance(raw, dict): raw = [raw]
    if not isinstance(raw, list): raise MarketDataError('Invalid ticker response')
    seen, valid = set(), set()
    for row in raw:
        if not isinstance(row, dict): continue
        try: s = symbol_text(row.get('symbol'))
        except MarketDataError: continue
        if s in seen:
            valid.discard(s); continue
        seen.add(s)
        try:
            number(row.get('quoteVolume'), 'quoteVolume', allow_zero=True)
            if integer(row.get('closeTime'), 'closeTime') >= MIN_EPOCH_MS: valid.add(s)
        except MarketDataError: pass
    return valid


def status_evidence(rows):
    """Keep undocumented statuses and status-1 rows with API open disabled for audit."""
    out = {}
    for r in rows:
        if r['currency'].upper() != 'USDT': continue
        s, status = symbol_text(r['symbol']), integer(r['status'], 'status')
        if status == 1 and r.get('apiStateOpen') not in (False, 'false'): continue
        out[s] = {'symbol': s, 'status': status, 'known_metal_registry': s.removesuffix('-USDT') in p.METALS,
                  **{k:r[k] for k in ('asset','apiStateOpen','apiStateClose','launchTime','maintainTime','offTime')
                     if k in r and isinstance(r[k], (str,int,bool))}}
    return [out[s] for s in sorted(out)]


def run(output, *, mode='full', minutes=60, client=None, get=None, clock=time.monotonic,
        now_ms=lambda:time.time_ns()//1_000_000, session_factory=None, recover_missing=False, crypto_hourly=False):
    if mode not in ('sample','full') or not 1 <= minutes <= 90: raise ValueError('Invalid mode or budget')
    from tools import p183_scope
    frames = p183_scope.FRAMES if crypto_hourly else p.FRAMES
    in_scope = p183_scope.IN_SCOPE if crypto_hourly else p.IN_SCOPE
    started = clock(); deadline = started + minutes*60
    client = client or P18Client(p.scanner.BASE_URL)
    session_factory = session_factory or p.scanner.get_session
    get = get or (lambda path, params=None: client.get(session_factory, path, params, stop_requested=lambda:clock()>=deadline))
    r = {'scope':('P18.3 read-only; crypto candidates 1h only; no signals' if crypto_hourly else 'P18 read-only; crypto candidates and gold/silver; no signals'), 'mode':mode,
         'started_at':datetime.now(timezone.utc).isoformat(),'errors':[], 'pairs':[], 'stop_reason':'none',
         'classification_certified':False, 'chart_parity_certified':False, 'production_ready':False,
         'scope_expected_pairs':None,'validated_pairs':0,'selected_pairs':0, 'attempted_pairs':0,
         'status_policy':'Only status 1 selected; status 25 retained for audit, eligibility not certified.'}
    pairs = {}; eligible=[]; selected=[]; calendars={}
    try:
        rows = get(p.CONTRACTS)
        symbols = active_contracts(rows)
        pairs = {(s,f):{'symbol':s,'timeframe':f,'outcome':'classification_unavailable'} for s in symbols for f in frames}
        r.update(contracts=len(symbols), expected_pairs=len(pairs), status_evidence=status_evidence(rows))
        schedule = get(p.p17.SCHEDULE)
        mapping = (p183_scope.classify_crypto_scope if crypto_hourly else p.classify_scope)(symbols,schedule)
        r['classification_counts'] = dict(Counter(x['scope_class'] for x in mapping.values()))
        r['unresolved_pairs'] = len(frames)*sum(x['scope_class']=='unresolved' for x in mapping.values())
        eligible = [s for s in symbols if mapping[s]['scope_class'] in in_scope]
        r['scope_expected_pairs']=len(frames)*len(eligible)
        r['metal_registry_missing_from_active']=sorted(s+'-USDT' for s in p.METALS if s+'-USDT' not in symbols)
        metals = [s for s in eligible if mapping[s]['scope_class']!='crypto_candidate']
        crypto = [s for s in eligible if s not in metals]
        for pair, entry in pairs.items():
            entry.update(mapping[pair[0]])
            c=entry['scope_class']
            entry['outcome']='classification_pending' if c=='unresolved' else 'not_selected' if c in in_scope else 'excluded_by_scope'
        deferred={}
        for s in metals:
            try:
                calendars[s]=p.sessions_for(s,schedule)
                state=p.metal_ready(mapping[s],calendars[s],now_ms())
            except MarketDataError: state='calendar_unavailable'
            if state!='ready': deferred[s]=state
        chosen_crypto = list(dict.fromkeys([s for s in ('BTC-USDT','ETH-USDT','SOL-USDT') if s in crypto]+crypto))
        selected = [s for s in metals if s not in deferred]+(chosen_crypto if mode=='full' else chosen_crypto[:10])
        r['selected_pairs']=len(selected)*len(frames)
        for s in eligible:
            for f in frames:
                pairs[s,f]['outcome']=deferred.get(s,'not_attempted' if s in selected else 'not_selected')
        try: valid=ticker_valid(get('/openApi/swap/v2/quote/ticker'))
        except (BingXRequestError,MarketDataError):
            valid=set(); r['errors'].append('Ticker unavailable')
        r['ticker_missing']=[s for s in eligible if s not in valid]
        systemic=0
        # Both frames per symbol, metals first. A failed validation is not retried blindly.
        for s in selected:
            for f in frames:
                if clock()>=deadline: r['stop_reason']='deadline'; break
                if client.snapshot()['cooldown_remaining_seconds']>60: r['stop_reason']='shared_cooldown'; break
                e=pairs[s,f]; e['attempts']=1; r['attempted_pairs']+=1
                before=clock()
                try:
                    def get_history(path, params):
                        raw = get(path, params)
                        e['history_received'] = True
                        if recover_missing:
                            raw, recovery = recover_history(get, path, params, raw)
                            if recovery['attempted']:
                                e['history_recovery'] = recovery
                        return raw

                    item = (p.checked_metal_scan(s, f, calendars[s], get=get_history, clock_ms=now_ms)
                            if s in calendars else p.p17.strict_scan(s, f, get=get_history, clock_ms=now_ms))
                    v=item.get('rsi')
                    if isinstance(v,bool) or not isinstance(v,(int,float)) or not math.isfinite(v) or not 0<=v<=100 or (item.get('symbol'),item.get('timeframe'))!=(s,f): raise MarketDataError('Invalid scan result')
                    e.update(item,outcome='validated',observed_at_ms=now_ms()); systemic=0
                except MarketDataError as exc:
                    reason=str(exc); systemic=0
                    outcome=('documented_closure_parity_pending' if 'documented closure gap' in reason else 'historical_gap_pending' if 'unverified historical gap' in reason else 'metal_session_changed' if 'no longer regular' in reason else p.p17.reason_group(reason))
                    e.update(outcome=outcome,reason=reason)
                except BingXRequestError as exc:
                    e.update(outcome='api_deferred' if exc.deferred else 'api_failure',reason=str(exc))
                    systemic=systemic+1 if exc.systemic else 0
                    if exc.deferred: r['stop_reason']='deadline' if clock()>=deadline else 'shared_cooldown'
                    elif systemic>=4: r['stop_reason']='systemic_failures'
                e['elapsed_seconds']=round(clock()-before,3)
                if r['stop_reason']!='none': break
            if r['stop_reason']!='none': break
    except Exception as exc:
        r['errors'].append('Probe: '+type(exc).__name__)
        if r['stop_reason']=='none': r['stop_reason']='probe_error'
    finally:
        r['pairs']=list(pairs.values())
        r['validated_pairs']=sum(e['outcome']=='validated' for e in pairs.values())
        r['outcome_counts']=dict(Counter(e['outcome'] for e in pairs.values()))
        r['timeframes']={f: {'scope_expected':sum(e.get('scope_class') in in_scope and e['timeframe']==f for e in pairs.values()), 'validated':sum(e['outcome']=='validated' and e['timeframe']==f for e in pairs.values()), 'attempted':sum('attempts' in e and e['timeframe']==f for e in pairs.values())} for f in frames}
        r['scope_class_outcomes']={c:dict(Counter(e['outcome'] for e in pairs.values() if e.get('scope_class')==c)) for c in sorted({e['scope_class'] for e in pairs.values() if 'scope_class' in e})}
        r['history_received_pairs'] = sum(e.get('history_received', False) for e in pairs.values())
        r['selected_history_coverage_percent'] = (
            100 * r['history_received_pairs'] / r['selected_pairs'] if r['selected_pairs'] else None)
        r['selected_history_complete'] = bool(
            r['selected_pairs'] and r['history_received_pairs'] == r['selected_pairs'])
        r['history_recovery_attempts'] = sum('history_recovery' in e for e in pairs.values())
        r['history_recovery_validated'] = sum('history_recovery' in e and e['outcome'] == 'validated' for e in pairs.values())
        r['scope_coverage_percent']=100*r['validated_pairs']/r['scope_expected_pairs'] if r['scope_expected_pairs'] else None
        r['selected_coverage_percent']=100*r['validated_pairs']/r['selected_pairs'] if r['selected_pairs'] else None
        r['api']=client.snapshot(); r['elapsed_seconds']=round(clock()-started,3)
        r['validated_pairs_per_minute']=60*r['validated_pairs']/r['elapsed_seconds'] if r['elapsed_seconds'] else None
        r['finished_at']=datetime.now(timezone.utc).isoformat()
        r['provisional_full_scope_scan']=bool(mode=='full' and r['scope_expected_pairs'] and r['validated_pairs']==r['scope_expected_pairs'] and not r.get('unresolved_pairs') and not r.get('ticker_missing') and not r['errors'])
        output=Path(output); tmp=output.with_suffix(output.suffix+'.tmp')
        tmp.write_text(json.dumps(r,indent=2,allow_nan=False)+'\n',encoding='utf-8'); tmp.replace(output)
        print(json.dumps({k:v for k,v in r.items() if k not in ('pairs','status_evidence','ticker_missing','metal_registry_missing_from_active')},indent=2))
    return bool(not r['errors'] and r['selected_pairs'] and r['validated_pairs']==r['selected_pairs'] and not any(s in r.get('ticker_missing',[]) for s in selected) and (mode=='sample' or r['provisional_full_scope_scan']))


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--mode',choices=('sample','full'),default='full')
    parser.add_argument('--minutes',type=int,default=60)
    parser.add_argument('--output',type=Path,default=Path('p18_market.json'))
    parser.add_argument('--use-env-proxy', action='store_true',
                        help='Use the environment proxy and CA configuration for public BingX reads')
    parser.add_argument('--recover-missing', action='store_true',
                        help='Make one targeted historical read for short or gapped candle responses')
    parser.add_argument('--crypto-hourly', action='store_true', help='P18.3 crypto candidates on 1h only')
    args = parser.parse_args()
    if args.use_env_proxy:
        with requests.Session() as session:
            ok = run(args.output, mode=args.mode, minutes=args.minutes, session_factory=lambda: session,
                     recover_missing=args.recover_missing, crypto_hourly=args.crypto_hourly)
    else:
        ok = run(args.output, mode=args.mode, minutes=args.minutes, recover_missing=args.recover_missing, crypto_hourly=args.crypto_hourly)
    sys.exit(0 if ok else 1)
