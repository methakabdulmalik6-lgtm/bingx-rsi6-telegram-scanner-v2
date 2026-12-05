"""P19 isolated public-market hybrid pilot. No orders, alerts or production state."""
import argparse
import json
import math
import sys
import threading
import time
from collections import Counter
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from market_data import MarketDataError, active_contracts, integer, validate_klines
from rsi_engine import calculate_rsi
from tools.p183_scope import classify_crypto_scope, USER_EXCLUDED
from tools.p184_hybrid_probe import URL, KLINES, STEP, LIMIT, now_ms, decode_frame, parse_kline
from tools.p18_speed_probe import P18Client
from tools.p182_history import recover_history
import scanner

# Guard bands are pilot heuristics, not certified price-error bounds.
LOW, HIGH = 5, 98
GUARD_LOW, GUARD_HIGH = 6, 97
MIN_RECHECK_MS = 20_000
STALE_MS = 30_000
AUDIT_MS = 900_000  # Pilot baseline; tune from measured load, not a production SLA.
FIRST_UPDATE_GRACE_MS = 45_000
FAIL_RECHECK_MS = 300_000
PRIORITY = {'candidate':0, 'rollover':1, 'reconnect':1, 'regression':1,
            'no_seed':2, 'stale':2, 'audit':3}


def direction(value):
    return 'long' if value <= LOW else 'short' if value >= HIGH else None


def rest_snapshot(get, symbol, clock_ms=now_ms):
    """Only genuine REST candles can produce a final RSI; bounded gap recovery."""
    requested = clock_ms()
    params = {'symbol':symbol, 'interval':'1h', 'limit':LIMIT}
    raw = get(KLINES, params)
    recovery = []
    for _ in range(3):
        merged, meta = recover_history(get, KLINES, params, raw)
        if not meta['attempted']:
            break
        recovery.append(meta)
        if len(merged) <= len(raw):
            break
        raw = merged
    observed = clock_ms()
    rows = validate_klines(raw,'1h',min_count=LIMIT,limit=LIMIT,
                           requested_ms=requested,observed_ms=observed)
    last = rows[-1]
    if last['status'] == 'Unknown':
        raise MarketDataError('REST boundary unknown')
    return {'rows':rows,'requested_ms':requested,'observed_ms':observed,
            'rsi':calculate_rsi([c['close_decimal'] for c in rows],length=6),
            'recovery':recovery}


def preliminary(snapshot, row, observed):
    """Use 99 REST closed closes and WS current close, never WS OHLC as final."""
    t = integer(row['time'],'time')
    if not t <= observed < t+STEP:
        raise MarketDataError('stale WS candle')
    rows = snapshot['rows']
    last = rows[-1]
    if last['time'] == t and last['status'] == 'Live':
        closed = rows[:-1]
    elif last['time'] == t-STEP and last['status'] == 'Closed':
        closed = rows[-99:]
    else:
        raise MarketDataError('REST rollover reconciliation required')
    if len(closed)!=99 or closed[-1]['time']!=t-STEP or any(c['status']!='Closed' for c in closed):
        raise MarketDataError('REST closed history unavailable')
    return calculate_rsi([c['close_decimal'] for c in closed]+[str(row['close'])],length=6)


def final_observation(snapshot, observed):
    """A previous-hour or late snapshot is not a live signal."""
    row = snapshot['rows'][-1]
    if (not 0 <= observed-snapshot['observed_ms'] <= STALE_MS
            or row['status']!='Live' or not row['time']<=observed<row['time']+STEP):
        raise MarketDataError('REST snapshot not current')
    return {'rsi':snapshot['rsi'],'direction':direction(snapshot['rsi']),
            'candle_time':row['time'],'observed_ms':snapshot['observed_ms'],
            'close':row['close_decimal'],'source':'REST_only'}


class Engine:
    """Coalesced bounded per-symbol work; all state belongs to this pilot."""
    def __init__(self,symbols):
        self.symbols = frozenset(symbols)
        self.lock = threading.RLock()
        self.seeds, self.last, self.last_rest, self.pending = {}, {}, {}, {}
        self.acks, self.updates, self.previews, self.verified = set(),set(),set(),set()
        self.counts, self.errors, self.seed_errors = Counter(),Counter(),{}
        self.finals, self.mismatches, self.latest_previews = {},{},{}
        self.active = False
        self.subscribed_ms, self.retry_after = {}, {}

    def enqueue(self,symbol,reason,ms):
        with self.lock:
            if symbol not in self.symbols:
                raise ValueError('out of scope')
            current=self.pending.get(symbol)
            if current is None or PRIORITY[reason]<PRIORITY[current[0]]:
                self.pending[symbol]=(reason,ms)
            self.counts['queue_high_water']=max(self.counts['queue_high_water'],len(self.pending))

    def seed(self,symbol,snapshot):
        with self.lock:
            self.seeds[symbol]=snapshot
            self.last_rest[symbol]=snapshot['observed_ms']
            self.seed_errors.pop(symbol,None)
            self.retry_after.pop(symbol,None)

    def fail_seed(self,symbol,exc,ms):
        with self.lock:
            self.seeds.pop(symbol,None)
            self.last_rest[symbol]=ms
            self.seed_errors[symbol]=str(exc)[:160]
            self.retry_after[symbol]=ms+FAIL_RECHECK_MS

    def disconnected(self,ms):
        with self.lock:
            self.active=False
            self.acks.clear()
            self.subscribed_ms.clear()
            self.last.clear()
            # No stale stream can be used as current after a disconnect.
            for s in self.symbols:
                self.enqueue(s,'reconnect',ms)

    def observe(self,symbol,row,ms):
        with self.lock:
            if symbol not in self.symbols:
                raise MarketDataError('unexpected symbol')
            self.updates.add(symbol)
            self.counts['valid_ws_updates']+=1
            prev=self.last.get(symbol)
            if prev and prev[0]['time']==row['time']:
                old=prev[0]
                if (Decimal(str(row['high']))<Decimal(str(old['high']))
                        or Decimal(str(row['low']))>Decimal(str(old['low']))
                        or Decimal(str(row['volume']))<Decimal(str(old['volume']))):
                    self.counts['ws_regressions']+=1
                    self.enqueue(symbol,'regression',ms)
                    return
            self.last[symbol]=(dict(row),ms)
            snapshot=self.seeds.get(symbol)
            if snapshot is None:
                self.enqueue(symbol,'no_seed',ms)
                return
            rest=snapshot['rows'][-1]
            if rest['time']==row['time'] and Decimal(str(rest['open']))!=Decimal(str(row['open'])):
                self.counts['open_mismatch_updates']+=1
                self.mismatches[symbol]={'time':row['time'],'rest_open':str(rest['open']),'ws_open':str(row['open'])}
            try:
                value=preliminary(snapshot,row,ms)
            except MarketDataError:
                self.enqueue(symbol,'rollover',ms)
                return
            self.previews.add(symbol)
            self.latest_previews[symbol]={'rsi':value,'time':row['time'],'observed_ms':ms}
            if value<=GUARD_LOW or value>=GUARD_HIGH:
                self.counts['candidate_updates']+=1
                self.enqueue(symbol,'candidate',ms)

    def maintenance(self,ms):
        with self.lock:
            for s in sorted(self.symbols):
                last=self.last.get(s)
                subscribed=self.subscribed_ms.get(s)
                if subscribed is None or ms-subscribed<FIRST_UPDATE_GRACE_MS:
                    continue
                if last is None or ms-last[1]>STALE_MS:
                    if ms-self.last_rest.get(s,0)>=AUDIT_MS:
                        self.enqueue(s,'stale',ms)
                elif ms-self.last_rest.get(s,0)>=AUDIT_MS:
                    self.enqueue(s,'audit',ms)

    def pop(self,ms):
        with self.lock:
            ready=[(PRIORITY[r],t,s,r) for s,(r,t) in self.pending.items()
                   if ms-self.last_rest.get(s,0)>=MIN_RECHECK_MS and ms>=self.retry_after.get(s,0)]
            if not ready:
                return None
            _,t,s,r=min(ready)
            del self.pending[s]
            self.last_rest[s]=ms
            return s,r,t

    def confirm(self,symbol,reason,queued_ms,snapshot,ms):
        with self.lock:
            self.seed(symbol,snapshot)
            result=final_observation(snapshot,ms)
            self.verified.add(symbol)
            self.counts['rest_confirmations']+=1
            self.counts['rest_'+reason]+=1
            self.counts['rest_'+(result['direction'] or 'neutral')]+=1
            result.update(reason=reason,queue_age_ms=ms-queued_ms)
            preview=self.latest_previews.get(symbol)
            if preview and preview['time']==result['candle_time']:
                result['preview_rsi']=preview['rsi']
                result['preview_age_ms']=ms-preview['observed_ms']
                result['preview_minus_rest']=preview['rsi']-result['rsi']
            # This is a report-only snapshot, never a delivered alert.
            self.finals[symbol]=result


def receiver(engine,stop,*,connect=None,clock=time.monotonic,clock_ms=now_ms):
    import websocket
    connect=connect or (lambda:websocket.create_connection(URL,timeout=8,enable_multithread=True))
    symbols=sorted(engine.symbols)
    for attempt in range(3):
        if stop.is_set():
            return
        ws=None
        ids={}
        try:
            ws=connect()
            ws.settimeout(.25)
            with engine.lock:
                engine.active=True
                engine.counts['connections']+=1
            i=0
            next_send=clock()
            while not stop.is_set():
                if i<len(symbols) and clock()>=next_send:
                    s=symbols[i]; ident=str(uuid4()); ids[ident]=s
                    ws.send(json.dumps({'id':ident,'reqType':'sub','dataType':s+'@kline_1h'}))
                    with engine.lock:engine.subscribed_ms[s]=clock_ms()
                    i+=1;next_send=clock()+.2
                try:
                    frame=ws.recv()
                    if frame in (None,'',b''):
                        raise ConnectionError('server closed')
                except websocket.WebSocketTimeoutException:
                    continue
                try:
                    msg=decode_frame(frame)
                    if msg=='Ping':
                        # A gate must not observe a partially handled heartbeat.
                        # A send failure leaves an unmatched ping and is recorded
                        # by the existing frame error handling.
                        with engine.lock:
                            engine.counts['ping']+=1
                            ws.send('Pong')
                            engine.counts['pong']+=1
                        continue
                    if not isinstance(msg,dict):
                        raise MarketDataError('invalid message')
                    ident=msg.get('id')
                    if ident in ids and 'code' in msg:
                        with engine.lock:
                            if msg['code'] in (0,'0'):
                                engine.acks.add(ids[ident])
                            else:
                                engine.errors['subscription_rejected']+=1
                        if msg.get('data') is None:
                            continue
                    observed=clock_ms()
                    try:
                        symbol,row=parse_kline(msg,engine.symbols,observed)
                    except MarketDataError as exc:
                        if str(exc)!='not a current hourly candle':raise
                        # Validate previous-hour frame separately; never use it as current.
                        symbol,row=parse_kline(msg,engine.symbols,observed-STEP)
                        if symbol not in ids.values():raise MarketDataError('unsolicited update')
                        with engine.lock:engine.counts['previous_hour_frames_ignored']+=1
                        continue
                    if symbol not in ids.values():
                        raise MarketDataError('unsolicited update')
                    engine.observe(symbol,row,observed)
                except (MarketDataError,ValueError,KeyError,TypeError,ArithmeticError,OSError) as exc:
                    with engine.lock:engine.errors['frame: '+str(exc)[:120]]+=1
        except Exception as exc:
            if not stop.is_set():
                with engine.lock:engine.counts['disconnects']+=1
                engine.disconnected(clock_ms())
        finally:
            if ws is not None:
                try:ws.close(timeout=2)
                except Exception:pass
        if stop.is_set():
            return
        if stop.wait(2**attempt):
            return
    with engine.lock:
        engine.errors['reconnect_exhausted']+=1


def stage(selected,get,seconds,deadline,seed_cache):
    e=Engine(selected)
    start=time.monotonic()
    for s in selected:
        try:
            cached=seed_cache.get(s)
            if cached and cached['rows'][-1]['time']+STEP>now_ms():
                e.seed(s,cached)
            else:
                e.seed(s,rest_snapshot(get,s))
        except (MarketDataError,RuntimeError,ValueError,KeyError) as exc:
            e.fail_seed(s,exc,now_ms())
    initial_seeded=len(e.seeds)
    # Explicit small REST audit sample; no full-cohort startup stale burst.
    for s in selected[:3]:
        if s in e.seeds:e.enqueue(s,'audit',now_ms())
    stop=threading.Event()
    thread=threading.Thread(target=receiver,args=(e,stop),daemon=True)
    thread.start()
    # Allow the subscription pacing plus a bounded observation window.
    end=min(deadline,time.monotonic()+max(seconds,len(selected)*1.6)+len(selected)*.25+5)
    try:
        while time.monotonic()<end:
            ms=now_ms()
            if time.monotonic()+15<end:
                # Avoid treating pending work at the deadline as a verified signal.
                e.maintenance(ms)
                job=e.pop(ms)
                if job:
                    s,reason,queued=job
                    try:
                        snapshot=rest_snapshot(get,s)
                        e.confirm(s,reason,queued,snapshot,now_ms())
                    except (MarketDataError,RuntimeError,ValueError,KeyError) as exc:
                        e.fail_seed(s,exc,now_ms())
                        with e.lock:e.counts['rest_confirmation_failures']+=1
                    continue
            stop.wait(.1)
    finally:
        stop.set();thread.join(12)
    with e.lock:
        seed_cache.update(e.seeds)
        for s in e.seed_errors:seed_cache.pop(s,None)
        observed=now_ms()
        fresh={s for s,(row,ms) in e.last.items() if 0<=observed-ms<=STALE_MS and row['time']<=observed<row['time']+STEP}
        transport=bool(selected and set(selected)==e.acks==fresh and not e.errors
                       and e.counts['ping']==e.counts['pong'] and not thread.is_alive())
        return {'selected':selected,'initial_seeded':initial_seeded,'seeded':len(e.seeds),
                'acks':sorted(e.acks),'updates':sorted(e.updates),'fresh':sorted(fresh),
                'preliminary_validated':sorted(e.previews),'rest_verified_during_stream':sorted(e.verified),
                'final_observations':e.finals,'open_mismatches':e.mismatches,
                'seed_failures':e.seed_errors,'pending':e.pending,'counts':dict(e.counts),
                'errors':dict(e.errors),'transport_passed':transport,
                'all_preliminary_seen':e.previews==set(selected),
                'all_seeded':len(e.seeds)==len(selected),
                'elapsed_seconds':round(time.monotonic()-start,3)}


def run(output,sizes=(10,50,100),seconds=90):
    started=time.monotonic();deadline=started+20*60
    client=P18Client(scanner.BASE_URL)
    get=lambda path,params=None:client.get(scanner.get_session,path,params,
                                          stop_requested=lambda:time.monotonic()>=deadline)
    report={'scope':'P19 hybrid V2 public read-only crypto candidates 1h RSI6',
            'strategy':{'length':6,'long_max':LOW,'short_min':HIGH,'guard_low':GUARD_LOW,'guard_high':GUARD_HIGH},
            'requested_stages':list(sizes),'stages':[],'errors':[],
            'classification_certified':False,'chart_parity_certified':False,
            'cross_run_cache_certified':False,'production_ready':False,
            'started_at':datetime.now(timezone.utc).isoformat()}
    cache={}
    try:
        rows=get('/openApi/swap/v2/quote/contracts')
        symbols=active_contracts(rows)
        mapping=classify_crypto_scope(symbols,get('/openApi/swap/v1/quote/tradingSchedule'))
        eligible=[s for s in symbols if mapping[s]['scope_class']=='crypto_candidate']
        # Retain the two prior precision mismatch cases for independent verification.
        priority=('BTC-USDT','ETH-USDT','SOL-USDT','1000000MOG-USDT','10000NEX-USDT')
        eligible=list(dict.fromkeys([s for s in priority if s in eligible]+eligible))
        report.update(active_contracts=len(symbols),eligible=len(eligible),
                      explicit_exclusions=sorted(USER_EXCLUDED),
                      exclusions_present_in_active=sorted(USER_EXCLUDED.intersection(symbols)),
                      classification_counts=dict(Counter(x['scope_class'] for x in mapping.values())))
        for size in sizes:
            if size>len(eligible) or time.monotonic()>=deadline:
                report['errors'].append('stage unavailable');break
            before=client.snapshot().get('attempts',0)
            result=stage(eligible[:size],get,seconds,deadline,cache)
            result['stage_size']=size
            result['rest_attempts']=client.snapshot().get('attempts',0)-before
            report['stages'].append(result)
            print(json.dumps({'stage':size,'acks':len(result['acks']),'fresh':len(result['fresh']),
                'previews':len(result['preliminary_validated']),'rest_verified':len(result['rest_verified_during_stream']),
                'seed_failures':result['seed_failures'],'pending':len(result['pending']),
                'transport_passed':result['transport_passed'],'errors':result['errors'],
                'counts':result['counts']},allow_nan=False),flush=True)
            # Transport gate is separate from data readiness: short histories
            # cannot silently shrink denominators or block a scale experiment.
            if not result['transport_passed']:break
    except Exception as exc:
        report['errors'].append(type(exc).__name__+': '+str(exc)[:160])
    finally:
        report.update(api=client.snapshot(),elapsed_seconds=round(time.monotonic()-started,3),
                      finished_at=datetime.now(timezone.utc).isoformat())
        report['transport_pilot_passed']=bool(len(report['stages'])==len(sizes) and
            all(s['transport_passed'] for s in report['stages']) and not report['errors'])
        report['data_pilot_passed']=bool(report['transport_pilot_passed'] and
            all(s['all_seeded'] and s['all_preliminary_seen'] and not s['pending']
                and s['rest_verified_during_stream'] and not s['counts'].get('rest_confirmation_failures',0)
                for s in report['stages']))
        path=Path(output);tmp=path.with_suffix('.tmp')
        tmp.write_text(json.dumps(report,indent=2,allow_nan=False)+'\n',encoding='utf-8');tmp.replace(path)
    return report['data_pilot_passed']


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output',default='p19_hybrid.json')
    parser.add_argument('--max-stage',type=int,choices=(10,50,100),default=100)
    parser.add_argument('--seconds',type=int,choices=(60,90,120),default=90)
    args=parser.parse_args()
    sys.exit(0 if run(args.output,tuple(n for n in (10,50,100) if n<=args.max_stage),args.seconds) else 1)
