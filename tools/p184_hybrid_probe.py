"""Bounded public-market pilot. No Telegram, orders, secrets or production writes."""
import argparse
import gzip
import io
import json
import sys
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from market_data import (MarketDataError, active_contracts, integer, symbol_text,
                         validate_klines, INTERVAL_MS)
from rsi_engine import calculate_rsi
from tools.p183_scope import classify_crypto_scope
from tools.p18_speed_probe import P18Client
from tools.p182_history import recover_history
import scanner

URL = 'wss://open-api-swap.bingx.com/swap-market'
KLINES = '/openApi/swap/v3/quote/klines'
STEP = INTERVAL_MS['1h']
LIMIT = 100
MAX_FRAME = 1024 * 1024


def now_ms():
    return time.time_ns() // 1_000_000


def decode_frame(frame):
    if isinstance(frame, bytes):
        if len(frame) > MAX_FRAME:
            raise ValueError('oversize compressed frame')
        if frame.startswith(b'\x1f\x8b'):
            with gzip.GzipFile(fileobj=io.BytesIO(frame)) as stream:
                frame = stream.read(MAX_FRAME + 1)
        if len(frame) > MAX_FRAME:
            raise ValueError('oversize frame')
        frame = frame.decode('utf-8')
    if not isinstance(frame, str) or len(frame) > MAX_FRAME:
        raise ValueError('invalid frame')
    return 'Ping' if frame == 'Ping' else json.loads(frame)


def parse_kline(message, allowed, observed):
    if not isinstance(message, dict):
        raise MarketDataError('invalid message')
    payload = message['data']
    symbol = symbol_text(payload['s'])
    if symbol not in allowed or message.get('dataType') != symbol + '@kline_1h':
        raise MarketDataError('unexpected symbol or interval')
    k = payload['K']
    start = integer(k['t'], 'start time')
    end = integer(k['T'], 'end time')
    if end not in (start + STEP - 1, start + STEP):
        raise MarketDataError('unexpected candle end')
    if not start <= observed < start + STEP:
        raise MarketDataError('not a current hourly candle')
    raw = dict(time=start, open=k['o'], high=k['h'], low=k['l'], close=k['c'], volume=k['v'])
    validate_klines([raw], '1h', min_count=1, limit=1, requested_ms=observed, observed_ms=observed)
    return symbol, raw


def seed_history(get, symbol, clock_ms=now_ms):
    requested = clock_ms()
    params = dict(symbol=symbol, interval='1h', limit=LIMIT)
    raw = get(KLINES, params)
    raw, recovery = recover_history(get, KLINES, params, raw)
    observed = clock_ms()
    validated = validate_klines(raw, '1h', min_count=LIMIT, limit=LIMIT,
                                requested_ms=requested, observed_ms=observed)
    if validated[-1]['status'] == 'Unknown':
        raise MarketDataError('REST boundary unknown')
    return sorted(raw, key=lambda row: integer(row['time'], 'time')), validated[-1]['status'], recovery


def merge_live(seed, live, observed):
    """Never finalize an old live candle merely because the next hour appeared."""
    history, status, _ = seed
    last = integer(history[-1]['time'], 'time')
    t = integer(live['time'], 'time')
    if not t <= observed < t + STEP:
        raise MarketDataError('stale live update')
    if t == last and status == 'Live':
        if str(history[-1]['open']) != str(live['open']):
            from decimal import Decimal
            if Decimal(str(history[-1]['open'])) != Decimal(str(live['open'])):
                raise MarketDataError('REST/WS open mismatch')
        candidate = history[:-1] + [live]
    elif t == last + STEP and status == 'Closed':
        candidate = history[1:] + [live]
    else:
        raise MarketDataError('REST reconciliation required')
    validated = validate_klines(candidate, '1h', min_count=LIMIT, limit=LIMIT,
                                requested_ms=observed, observed_ms=observed)
    return calculate_rsi([row['close_decimal'] for row in validated], length=6)


def ws_stage(symbols, seeds, seconds=60, connect=None, clock=time.monotonic, clock_ms=now_ms):
    import websocket
    connect = connect or (lambda: websocket.create_connection(URL, timeout=8, enable_multithread=True))
    started = clock()
    result = {'requested': list(symbols), 'acks': [], 'updates': [], 'hybrid_validated': [],
              'rejected': {}, 'errors': {}, 'latest_rsi': {}, 'first_update_seconds': {},
              'ping_count': 0, 'pong_count': 0, 'messages': 0, 'connections': 0}
    pending = {}
    acks, updates, good = set(), set(), set()
    errs = Counter()
    latest = {}
    ws = None
    try:
        ws = connect()
        result['connections'] = 1
        ws.settimeout(0.25)
        index, next_send = 0, clock()
        hard_deadline = clock() + seconds + len(symbols) * 0.25 + 10
        observation_end = None
        while clock() < hard_deadline and (observation_end is None or clock() < observation_end):
            if index < len(symbols) and clock() >= next_send:
                symbol = symbols[index]
                ident = str(uuid4())
                pending[ident] = symbol
                ws.send(json.dumps({'id': ident, 'reqType': 'sub', 'dataType': symbol + '@kline_1h'}))
                index += 1
                next_send = clock() + 0.2
                if index == len(symbols):
                    observation_end = clock() + seconds
            try:
                frame = ws.recv()
                if frame in (None, '', b''):
                    raise ConnectionError('server closed')
            except websocket.WebSocketTimeoutException:
                continue
            try:
                msg = decode_frame(frame)
                if msg == 'Ping':
                    result['ping_count'] += 1
                    ws.send('Pong')
                    result['pong_count'] += 1
                    continue
                if not isinstance(msg, dict):
                    raise ValueError('not an object')
                ident = msg.get('id')
                if ident in pending and 'code' in msg:
                    if msg['code'] in (0, '0'):
                        acks.add(pending[ident])
                    else:
                        result['rejected'][pending[ident]] = str(msg['code'])
                    if 'data' not in msg:
                        continue
                observed = clock_ms()
                symbol, row = parse_kline(msg, set(symbols), observed)
                if symbol not in pending.values():
                    raise MarketDataError('update before subscription')
                result['messages'] += 1
                updates.add(symbol)
                result['first_update_seconds'].setdefault(symbol, round(clock()-started, 3))
                if symbol not in seeds:
                    errs['missing_seed'] += 1
                    continue
                # Within an hour, cumulative high/low/volume must not regress.
                prev = latest.get(symbol)
                if prev and prev['time'] == row['time']:
                    from decimal import Decimal
                    if (Decimal(str(row['high'])) < Decimal(str(prev['high']))
                            or Decimal(str(row['low'])) > Decimal(str(prev['low']))
                            or Decimal(str(row['volume'])) < Decimal(str(prev['volume']))):
                        raise MarketDataError('regressing cumulative candle')
                value = merge_live(seeds[symbol], row, observed)
                latest[symbol] = row
                good.add(symbol)
                result['latest_rsi'][symbol] = value
            except (ValueError, KeyError, TypeError, ArithmeticError, MarketDataError, OSError) as exc:
                errs[type(exc).__name__ + ': ' + str(exc)[:100]] += 1
    except Exception as exc:
        errs['connection: ' + type(exc).__name__] += 1
    finally:
        if ws is not None:
            try:
                ws.close(timeout=2)
            except Exception:
                errs['close_failed'] += 1
        result.update(acks=sorted(acks), updates=sorted(updates), hybrid_validated=sorted(good),
                      errors=dict(errs), elapsed_seconds=round(clock()-started,3),
                      missing_updates=sorted(set(symbols)-updates),
                      missing_hybrid=sorted(set(symbols)-good))
    result['passed'] = bool(symbols and len(good)==len(symbols) and not errs
                            and not result['rejected'] and result['ping_count']==result['pong_count'])
    return result


def run(output, sizes=(10,50,100), seconds=60):
    started = time.monotonic()
    deadline = started + 20*60
    client = P18Client(scanner.BASE_URL)
    get = lambda path, params=None: client.get(scanner.get_session, path, params,
                                              stop_requested=lambda:time.monotonic()>=deadline)
    report = {'scope':'P18.4 hybrid public read-only crypto 1h RSI6', 'started_at':datetime.now(timezone.utc).isoformat(),
              'classification_certified':False,'chart_parity_certified':False,'production_ready':False,
              'stages':[],'errors':[],'seed_failures':{},'requested_stages':list(sizes)}
    seeds = {}
    try:
        rows = get('/openApi/swap/v2/quote/contracts')
        symbols = active_contracts(rows)
        mapping = classify_crypto_scope(symbols,get('/openApi/swap/v1/quote/tradingSchedule'))
        eligible = [s for s in symbols if mapping[s]['scope_class']=='crypto_candidate']
        eligible = list(dict.fromkeys([s for s in ('BTC-USDT','ETH-USDT','SOL-USDT') if s in eligible]+eligible))
        report.update(active_contracts=len(symbols), eligible=len(eligible),
                      classification_counts=dict(Counter(x['scope_class'] for x in mapping.values())),
                      non_status_1_usdt=sum(1 for r in rows if r['currency'].upper()=='USDT' and integer(r['status'],'status')!=1))
        for size in sizes:
            if size>len(eligible):
                report['errors'].append('insufficient eligible symbols for stage')
                break
            selected=eligible[:size]
            seed_before=client.snapshot()['attempts']
            for symbol in selected:
                try:
                    if symbol in seeds:
                        last = integer(seeds[symbol][0][-1]['time'],'time')
                        if last<=now_ms()<last+STEP:
                            continue
                    seeds[symbol]=seed_history(get,symbol)
                except (MarketDataError, RuntimeError) as exc:
                    seeds.pop(symbol,None)
                    report['seed_failures'][symbol]=str(exc)[:150]
            stage=ws_stage(selected,seeds,seconds)
            stage['stage_size']=size
            stage['rest_attempts_for_seed']=client.snapshot()['attempts']-seed_before
            stage['seeded']=sum(s in seeds for s in selected)
            report['stages'].append(stage)
            print(json.dumps({'stage_size':size,'acked':len(stage['acks']),'updates':len(stage['updates']),
                              'hybrid':len(stage['hybrid_validated']),'passed':stage['passed'],
                              'errors':stage['errors']},allow_nan=False),flush=True)
            if not stage['passed']:
                break
    except Exception as exc:
        report['errors'].append(type(exc).__name__+': '+str(exc)[:150])
    finally:
        report.update(api=client.snapshot(),elapsed_seconds=round(time.monotonic()-started,3),
                      finished_at=datetime.now(timezone.utc).isoformat())
        report['pilot_passed']=bool(len(report['stages'])==len(sizes)
                                    and all(s['passed'] for s in report['stages']) and not report['errors'])
        path=Path(output); tmp=path.with_suffix('.tmp')
        tmp.write_text(json.dumps(report,indent=2,allow_nan=False)+'\n',encoding='utf-8');tmp.replace(path)
    return report['pilot_passed']


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output',default='p184_hybrid.json')
    parser.add_argument('--max-stage',type=int,choices=(10,50,100),default=100)
    parser.add_argument('--seconds',type=int,choices=(30,60,120),default=60)
    args=parser.parse_args()
    sys.exit(0 if run(args.output,tuple(n for n in (10,50,100) if n<=args.max_stage),args.seconds) else 1)
