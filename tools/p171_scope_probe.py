"""P17.1 isolated read-only scope pilot; never sends alerts or writes production state."""
import argparse
import json
import sys
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from tools import p17_market_probe as p17
from market_data import MarketDataError, active_contracts, integer, symbol_text
from scan_engine import scan_pairs

scanner = p17.scanner
FRAMES = p17.FRAMES
CONTRACTS = '/openApi/swap/v2/quote/contracts'
# Metal registry verified against BingX contract display names. Classification
# also requires the matching nonCryptoCommodity schedule type.
GOLD = frozenset('NCCOGOLD2USD NCCOXAUAUD2USD NCCOXAUCAD2USD NCCOXAUCHF2USD NCCOXAUEUR2USD NCCOXAUGBP2USD NCCOXAUINR2USD NCCOXAUJPY2USD NCCOXAUKRW2USD NCCOXAUSGD2USD NCCOXAUZAR2USD'.split())
SILVER = frozenset('NCCOXAG2USD NCCOXAGEUR2USD NCCOXAGJPYUSD'.split())
BOTH = frozenset({'NCCOXAUXAG2USD'})
OTHER_METALS = frozenset('NCCOXPT2USD NCCO724COPPER2USD NCCOPALLADIUM2USD NCCOXAUXPT2USD NCCOALUMINIUM2USD NCCOLEAD2USD NCCOZINC2USD NCCONICKEL2USD'.split())
OTHER = frozenset('NCCOHEATINGOIL2USD NCCO1OILWTI2USD NCCO1OILBRENT2USD NCCO7241NATGAS2USD'.split())
METALS = GOLD | SILVER | BOTH | OTHER_METALS
IN_SCOPE = {'crypto_candidate', 'gold', 'silver', 'gold_silver', 'other_metal'}


def classify_scope(symbols, schedule):
    base = p17.classify(symbols, schedule)
    result = {}
    for symbol, row in base.items():
        asset = symbol.removesuffix('-USDT')
        kind = row.get('contract_type')
        if row['cohort'] == 'confirmed_tradfi':
            if kind != 'nonCryptoCommodity':
                scope = 'excluded_other_tradfi' if asset not in METALS else 'unresolved'
            elif asset in GOLD:
                scope = 'gold'
            elif asset in SILVER:
                scope = 'silver'
            elif asset in BOTH:
                scope = 'gold_silver'
            elif asset in OTHER_METALS:
                scope = 'other_metal'
            elif asset in OTHER:
                scope = 'excluded_other_commodity'
            else:
                scope = 'unresolved'  # new commodity may be a new metal listing
        elif row['cohort'] == 'unresolved_candidate' or asset in METALS or asset in OTHER or asset in {'XAU','XAG','GOLD','SILVER','100XAG','100SILVER'}:
            scope = 'unresolved'
        else:
            scope = 'crypto_candidate'  # absence from schedule does not certify crypto
        result[symbol] = {**row, 'scope_class': scope}
    return result


def sessions_for(symbol, rows):
    matches = [r for r in rows if symbol_text(r.get('symbol')) == symbol]
    if not matches or any(r != matches[0] for r in matches):
        raise MarketDataError('Missing or conflicting calendar')
    row = matches[0]
    if row.get('timeZone') != 'UTC+08:00' or not isinstance(row.get('sessions'), list) or not row['sessions']:
        raise MarketDataError('Missing calendar window')
    sessions = []
    for item in row['sessions']:
        if not isinstance(item, dict):
            raise MarketDataError('Invalid calendar session')
        a, b = integer(item.get('startTime'), 'startTime'), integer(item.get('endTime'), 'endTime')
        kind = item.get('type')
        if a >= b or kind not in ('REGULAR', 'NO_TRADING') or (sessions and a < sessions[-1][1]):
            raise MarketDataError('Invalid or overlapping calendar session')
        sessions.append((a,b,kind))
    return sessions


def closed_interval(start, end, sessions):
    """True only if every millisecond in the interval is explicitly NO_TRADING."""
    cursor = start
    if end <= start:
        return False
    for a,b,kind in sessions:
        if b <= cursor:
            continue
        if a > cursor or kind != 'NO_TRADING':
            return False
        cursor = min(end,b)
        if cursor == end:
            return True
    return False


def metal_ready(row, sessions, now):
    if row['market_status'] != 'open':
        return 'market_closed_or_paused'
    if not any(a <= now < b and kind == 'REGULAR' for a,b,kind in sessions):
        return 'calendar_not_regular_or_unknown'
    return 'ready'


def checked_metal_scan(symbol, frame, sessions, *, get=None, clock_ms=None):
    get = get or scanner.bingx_get
    clock_ms = clock_ms or (lambda: time.time_ns() // 1_000_000)
    requested = clock_ms()
    if not any(a <= requested < b and k == 'REGULAR' for a,b,k in sessions):
        raise MarketDataError('Metal calendar no longer regular')
    raw = get('/openApi/swap/v3/quote/klines', {'symbol':symbol,'interval':frame,'limit':scanner.KLINE_LIMIT})
    observed = clock_ms()
    if not any(a <= observed < b and k == 'REGULAR' for a,b,k in sessions):
        raise MarketDataError('Metal calendar no longer regular')
    try:
        return p17.strict_scan(symbol,frame,get=lambda *a:raw,clock_ms=iter((requested, observed)).__next__)
    except MarketDataError as exc:
        if 'Candle gap' not in str(exc):
            raise
        # The strict validator already checked all rows before continuity.
        from market_data import INTERVAL_MS
        step = INTERVAL_MS[frame]
        times = sorted(integer(r['time'],'time') for r in raw)
        gaps = [(a+step,b) for a,b in zip(times,times[1:]) if b-a != step]
        if gaps and all(b > a and (b-a)%step == 0 and closed_interval(a,b,sessions) for a,b in gaps):
            raise MarketDataError('Metal documented closure gap; chart parity pending') from exc
        raise MarketDataError('Metal unverified historical gap; historical calendar unavailable or missing candles') from exc


def run(output, mode='sample', minutes=15, *, contracts=None, schedule=None, tickers=None, scan=None, now_ms=None):
    if mode not in ('classify','sample','full') or not 1 <= minutes <= 90:
        raise ValueError('Invalid mode or budget')
    started = time.monotonic(); deadline = started + minutes*60
    old = scanner._session_deadline
    result = {'scope':'P17.1 read-only crypto candidates + gold and silver; no signals', 'mode':mode,
              'started_at':datetime.now(timezone.utc).isoformat(),'errors':[],'pairs':[], 'scope_coverage_percent':None,
              'full_scope_validated':False,'classification_certified':False}
    scanner._session_deadline = deadline
    try:
        rows = (contracts or (lambda:scanner.bingx_get(CONTRACTS)))()
        symbols = active_contracts(rows)
        pairs = {(s,f):{'symbol':s,'timeframe':f,'outcome':'classification_unavailable'} for s in symbols for f in FRAMES}
        result.update(contracts=len(symbols), expected_pairs=len(pairs), pairs=list(pairs.values()))
        result['non_active_or_undocumented_usdt'] = sorted({(symbol_text(r['symbol']),integer(r['status'],'status')) for r in rows if r['currency'].upper()=='USDT' and integer(r['status'],'status')!=1})
        sched = (schedule or (lambda:scanner.bingx_get(p17.SCHEDULE)))()
        mapping = classify_scope(symbols,sched)
        now = now_ms if now_ms is not None else time.time_ns()//1_000_000
        result['classification_counts'] = dict(Counter(r['scope_class'] for r in mapping.values()))
        result['metal_registry_missing_from_active'] = sorted(a+'-USDT' for a in METALS if a+'-USDT' not in symbols)
        eligible = [s for s in symbols if mapping[s]['scope_class'] in IN_SCOPE]
        crypto = [s for s in eligible if mapping[s]['scope_class']=='crypto_candidate']
        metals = [s for s in eligible if mapping[s]['scope_class']!='crypto_candidate']
        calendars = {}; deferred = {}
        for s in metals:
            try:
                calendars[s] = sessions_for(s,sched)
                state = metal_ready(mapping[s],calendars[s],now)
            except MarketDataError:
                state = 'calendar_unavailable'
            if state != 'ready': deferred[s] = state
        # Directly test all currently open recognized metals, and up to ten crypto candidates.
        chosen_crypto = list(dict.fromkeys([s for s in ('BTC-USDT','ETH-USDT','SOL-USDT') if s in crypto]+crypto))[:10]
        chosen = [] if mode=='classify' else [s for s in metals if s not in deferred]+(crypto if mode=='full' else chosen_crypto)
        for (s,f), entry in pairs.items():
            entry.update(mapping[s])
            sc = entry['scope_class']
            entry['outcome'] = ('classification_pending' if sc=='unresolved' else 'excluded_by_scope' if sc not in IN_SCOPE else
                                deferred[s] if s in deferred else 'not_attempted' if s in chosen else 'not_selected')
        result.update(scope_expected_pairs=len(eligible)*2, selected_pairs=len(chosen)*2,
                      unresolved_pairs=2*sum(r['scope_class']=='unresolved' for r in mapping.values()),
                      metal_expected_pairs=len(metals)*2, metal_deferred=deferred,
                      crypto_classification_note='Provisional: schedule absence is not positive crypto identification.')
        if chosen:
            try:
                ticker_map=(tickers or scanner.get_24h_ticker_map)()
                result['ticker_missing']=[s for s in chosen if ticker_map.get(s,{}).get('quoteVolume_decimal') is None or ticker_map.get(s,{}).get('quoteVolume_close_ms') is None]
            except Exception as exc:
                result['errors'].append('Ticker: '+type(exc).__name__); result['ticker_missing']=chosen
            def worker(s,f):
                return scan(s,f) if scan else checked_metal_scan(s,f,calendars[s]) if s in calendars else p17.strict_scan(s,f)
            report=scan_pairs(chosen,FRAMES,worker,max_workers=scanner.MAX_WORKERS,deadline=deadline,cooldown_remaining=lambda:scanner._bingx_client.snapshot()['cooldown_remaining_seconds'])
            for pair,entry in pairs.items():
                if pair in report.results: entry.update(report.results[pair],outcome='validated')
                elif pair in report.failures:
                    reason=report.failures[pair].reason
                    entry.update(reason=reason,outcome=('documented_closure_parity_pending' if 'documented closure gap' in reason else 'historical_gap_pending' if 'unverified historical gap' in reason else p17.reason_group(reason)))
                if pair in report.attempts: entry['attempts']=report.attempts[pair]
            result.update(attempted_pairs=len(report.attempts),pair_attempts=sum(report.attempts.values()),stop_reason=report.stop_reason or 'none')
        validated=sum(p['outcome']=='validated' for p in pairs.values())
        result['validated_pairs']=validated
        result['metal_validated_pairs']=sum(p['outcome']=='validated' and p['scope_class'] in {'gold','silver','gold_silver','other_metal'} for p in pairs.values())
        result['scope_coverage_percent']=100*validated/result['scope_expected_pairs'] if result['scope_expected_pairs'] else None
        result['selected_coverage_percent']=100*validated/result['selected_pairs'] if result['selected_pairs'] else None
        result['provisional_full_scope_scan']=bool(result['scope_expected_pairs'] and validated==result['scope_expected_pairs'] and not result['unresolved_pairs'] and not result.get('ticker_missing'))
        # Do not certify scope while positive crypto identification and chart parity remain unresolved.
    except Exception as exc:
        result['errors'].append('Probe: '+type(exc).__name__)
    finally:
        scanner._session_deadline=old
        result['outcome_counts']=dict(Counter(p['outcome'] for p in result['pairs']))
        result['api']=scanner._bingx_client.snapshot()
        result['elapsed_seconds']=round(time.monotonic()-started,3)
        output.write_text(json.dumps(result,indent=2,allow_nan=False)+'\n',encoding='utf-8')
    print(json.dumps({k:v for k,v in result.items() if k!='pairs'},indent=2))
    return not result['errors'] and 'classification_counts' in result and (mode=='classify' or (result.get('selected_pairs',0)>0 and result.get('validated_pairs')==result['selected_pairs'] and not result.get('ticker_missing') and (mode!='full' or result['provisional_full_scope_scan'])))


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--mode',choices=('classify','sample','full'),default='sample')
    parser.add_argument('--minutes',type=int,default=15)
    parser.add_argument('--output',type=Path,default=Path('p171_market.json'))
    args=parser.parse_args()
    sys.exit(0 if run(args.output,args.mode,args.minutes) else 1)
