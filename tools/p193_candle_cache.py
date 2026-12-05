"""Public-only REST closed-candle cache and bounded hourly rollover test."""
import argparse
import hashlib
import json
import sys
import threading
import time
from collections import Counter
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from market_data import MarketDataError, integer, validate_klines
from rsi_engine import calculate_rsi
from tools.p19_hybrid import (Engine, receiver, preliminary, final_observation, now_ms,
                              STEP, LIMIT, STALE_MS, MIN_RECHECK_MS, PRIORITY,
                              GUARD_LOW, GUARD_HIGH, LOW, HIGH)
from tools.p184_hybrid_probe import KLINES
from tools.p192_full_market import inventory, shards, summarize
from tools.p18_speed_probe import P18Client
from tools.p183_scope import USER_EXCLUDED
import scanner

CACHE_LIMIT=110
DELTA_LIMIT=5
PROVISIONAL_MAX_AGE_MS=30_000
AGE_PRIORITY_MS=120_000
FIELDS=('open','high','low','close','volume')


def hour(ms):
    return ms//STEP*STEP


def normalize(raw, observed, limit):
    if not isinstance(raw,list) or not raw or len(raw)>limit:
        raise MarketDataError('invalid REST candle response size')
    result={}
    for row in raw:
        if isinstance(row,list) and len(row)>=6:
            row=dict(zip(('time','open','high','low','close','volume'),row[:6]))
        if not isinstance(row,dict):
            raise MarketDataError('invalid REST candle row')
        t=integer(row.get('time'),'time')
        if t%STEP or t>observed or t in result:
            raise MarketDataError('duplicate, unaligned or future REST time')
        clean={'time':t,**{k:str(row[k]) for k in FIELDS}}
        # Validate each historic row in its own time context. Full continuity
        # and the actual request/observation clock are checked after assembly.
        validate_klines([clean],'1h',min_count=1,limit=1,requested_ms=t,observed_ms=t)
        result[t]=clean
    return result


class CandleCache:
    """Closed REST rows only. WS never enters this store."""
    def __init__(self,symbols):
        self.symbols=set(symbols)
        if not self.symbols or self.symbols&USER_EXCLUDED:
            raise ValueError('invalid cache scope')
        self.closed={}
        self.counts=Counter()
        self.revisions={}

    def read(self,get,symbol,limit,clock_ms,kind,window=None):
        requested=clock_ms()
        params={'symbol':symbol,'interval':'1h','limit':limit}
        if window is not None:
            params.update(startTime=window[0],endTime=window[1])
        self.counts[kind+'_reads']+=1
        raw=get(KLINES,params)
        observed=clock_ms()
        if observed<requested:
            raise MarketDataError('clock moved backwards')
        self.counts['rows_downloaded']+=len(raw) if isinstance(raw,list) else 0
        return normalize(raw,observed,limit),requested,observed

    def merge_closed(self,symbol,rows,requested):
        prior=self.closed.setdefault(symbol,{})
        for t,row in rows.items():
            # A response requested before close cannot certify that candle.
            if t+STEP>requested:
                continue
            old=prior.get(t)
            if old and any(Decimal(old[k])!=Decimal(row[k]) for k in FIELDS):
                self.counts['closed_revisions']+=1
                self.revisions[symbol]={'time':t,'old':old,'new':row}
            prior[t]=row
        self.closed[symbol]={t:prior[t] for t in sorted(prior)[-CACHE_LIMIT:]}

    def refresh(self,get,symbol,clock_ms=now_ms,force_full=False):
        if symbol not in self.symbols:
            raise ValueError('out of cache scope')
        current=hour(clock_ms())
        old=self.closed.get(symbol,{})
        use_delta=not force_full and len(old)>=99 and max(old,default=0)>=current-3*STEP
        rows,requested,observed=self.read(get,symbol,DELTA_LIMIT if use_delta else CACHE_LIMIT,
                                          clock_ms,'delta' if use_delta else 'full')
        self.merge_closed(symbol,rows,requested)
        if hour(requested)!=hour(observed):
            raise MarketDataError('REST request crossed hour boundary')
        current=hour(observed)
        required=list(range(current-99*STEP,current,STEP))
        missing=[t for t in required if t not in self.closed.get(symbol,{})]
        if use_delta and (missing or current not in rows):
            # One independent full fallback; never fill with a WS close.
            rows,requested,observed=self.read(get,symbol,CACHE_LIMIT,clock_ms,'full_fallback')
            self.merge_closed(symbol,rows,requested)
            if hour(requested)!=hour(observed):
                raise MarketDataError('REST fallback crossed hour boundary')
            current=hour(observed)
            required=list(range(current-99*STEP,current,STEP))
        for _ in range(2):
            missing=[t for t in required if t not in self.closed.get(symbol,{})]
            if not missing:
                break
            first=last=missing[0]
            for t in missing[1:]:
                if t!=last+STEP:
                    break
                last=t
            extra,req,obs=self.read(get,symbol,CACHE_LIMIT,clock_ms,'gap',
                                     (first,last+STEP-1))
            if hour(req)!=current or hour(obs)!=current:
                raise MarketDataError('gap recovery crossed hour boundary')
            before=len([t for t in required if t in self.closed.get(symbol,{})])
            self.merge_closed(symbol,{t:r for t,r in extra.items() if first<=t<=last},req)
            after=len([t for t in required if t in self.closed.get(symbol,{})])
            if after<=before:
                break
        missing=[t for t in required if t not in self.closed.get(symbol,{})]
        if missing or current not in rows:
            raise MarketDataError(f'Not enough current consecutive candles: {100-len(missing)-(current not in rows)}/100; missing closed={len(missing)}')
        assembled=[self.closed[symbol][t] for t in required]+[rows[current]]
        checked=validate_klines(assembled,'1h',min_count=LIMIT,limit=LIMIT,
                                 requested_ms=requested,observed_ms=observed)
        if checked[-1]['status']!='Live' or any(r['status']!='Closed' for r in checked[:-1]):
            raise MarketDataError('REST finality not current')
        return {'rows':checked,'requested_ms':requested,'observed_ms':observed,
                'rsi':calculate_rsi([r['close_decimal'] for r in checked],length=6),
                'recovery':[]}

    def checkpoint(self,path,observed):
        """Atomic public-data checkpoint, with strict read-back in the same run."""
        path=Path(path)
        payload={'schema':1,'source':'BingX_REST_closed_only','interval':'1h',
                 'captured_ms':observed,'symbols':sorted(self.symbols),
                 'closed':{s:[r for _,r in sorted(v.items())] for s,v in sorted(self.closed.items()) if v}}
        encoded=json.dumps(payload,separators=(',',':'),allow_nan=False).encode()
        tmp=path.with_suffix('.tmp')
        tmp.write_bytes(encoded);tmp.replace(path)
        reread=path.read_bytes()
        if hashlib.sha256(reread).digest()!=hashlib.sha256(encoded).digest():
            raise MarketDataError('checkpoint read-back mismatch')
        loaded=json.loads(reread)
        if loaded['schema']!=1 or loaded['symbols']!=sorted(self.symbols) or loaded['source']!='BingX_REST_closed_only':
            raise MarketDataError('checkpoint scope mismatch')
        restored={}
        for s,rows in loaded['closed'].items():
            if s not in self.symbols:
                raise MarketDataError('checkpoint unexpected symbol')
            parsed=normalize(rows,observed,CACHE_LIMIT)
            if any(t+STEP>observed for t in parsed):
                raise MarketDataError('checkpoint contains live candle')
            restored[s]=parsed
        if restored!={s:v for s,v in self.closed.items() if v}:
            raise MarketDataError('checkpoint changed closed history')
        self.closed=restored
        return {'symbols':len(restored),'rows':sum(map(len,restored.values())),
                'sha256':hashlib.sha256(reread).hexdigest(),'bytes':len(reread)}


def provisional(snapshot,prior,current,observed):
    """A near-close WS value may be used only for a labelled preview."""
    if not prior:
        raise MarketDataError('missing previous WS observation')
    row,received=prior
    t=integer(current['time'],'current time')
    if (row['time']!=t-STEP or not 0<=t-received<=PROVISIONAL_MAX_AGE_MS
            or not t<=observed<t+STEP):
        raise MarketDataError('previous WS observation too old')
    rows=snapshot['rows']
    if rows[-1]['time']!=t-STEP or rows[-1]['status']!='Live':
        raise MarketDataError('no matching previous REST live seed')
    closed=rows[:-1][-98:]
    if len(closed)!=98 or closed[-1]['time']!=t-2*STEP or any(r['status']!='Closed' for r in closed):
        raise MarketDataError('provisional history incomplete')
    return calculate_rsi([r['close_decimal'] for r in closed]+[str(row['close']),str(current['close'])],length=6)


class RolloverEngine(Engine):
    def __init__(self,symbols,target):
        super().__init__(symbols)
        self.target=target
        self.ws_tail={}
        self.seen_before=set()
        self.seen_after=set()
        self.preview_kind={}
        self.target_verified=set()
        self.target_verified_ms={}
        self.audit_verified=set()
        self.ever_seeded=set()
        self.pre_target_seeded=set()

    def seed(self,symbol,snapshot):
        with self.lock:
            super().seed(symbol,snapshot)
            self.ever_seeded.add(symbol)
            if snapshot['observed_ms']<self.target:self.pre_target_seeded.add(symbol)
            latest=self.last.get(symbol)
            if latest and 0<=snapshot['observed_ms']-latest[1]<=STALE_MS:
                self.refresh_preview(symbol,latest[0],latest[1])

    def refresh_preview(self,symbol,row,ms):
        snapshot=self.seeds.get(symbol)
        if snapshot is None:
            self.enqueue(symbol,'no_seed',ms);return
        try:
            value=preliminary(snapshot,row,ms)
            kind='REST_closed'
        except MarketDataError:
            self.enqueue(symbol,'rollover',ms)
            try:
                value=provisional(snapshot,self.ws_tail.get(symbol),row,ms)
                kind='WS_provisional'
                self.counts['provisional_updates']+=1
            except MarketDataError:
                self.latest_previews.pop(symbol,None);self.preview_kind.pop(symbol,None)
                return
        self.previews.add(symbol)
        self.latest_previews[symbol]={'rsi':value,'time':row['time'],'observed_ms':ms,'source':kind}
        self.preview_kind[symbol]=kind
        if value<=GUARD_LOW or value>=GUARD_HIGH:
            self.counts['candidate_updates']+=1;self.enqueue(symbol,'candidate',ms)

    def observe(self,symbol,row,ms):
        with self.lock:
            if symbol not in self.symbols:raise MarketDataError('unexpected symbol')
            self.updates.add(symbol);self.counts['valid_ws_updates']+=1
            prev=self.last.get(symbol)
            if prev and prev[0]['time']==row['time']:
                old=prev[0]
                if (Decimal(str(row['high']))<Decimal(str(old['high'])) or
                    Decimal(str(row['low']))>Decimal(str(old['low'])) or
                    Decimal(str(row['volume']))<Decimal(str(old['volume']))):
                    self.counts['ws_regressions']+=1
                    self.enqueue(symbol,'regression',ms);return
            if prev and prev[0]['time']+STEP==row['time']:
                self.ws_tail[symbol]=prev
            self.last[symbol]=(dict(row),ms)
            if row['time']==self.target-STEP:self.seen_before.add(symbol)
            if row['time']==self.target:self.seen_after.add(symbol)
            snap=self.seeds.get(symbol)
            if snap and snap['rows'][-1]['time']==row['time'] and Decimal(str(snap['rows'][-1]['open']))!=Decimal(str(row['open'])):
                self.counts['open_mismatch_updates']+=1
                self.mismatches[symbol]={'time':row['time'],'rest_open':str(snap['rows'][-1]['open']),'ws_open':str(row['open'])}
            self.refresh_preview(symbol,row,ms)

    def disconnected(self,ms):
        with self.lock:
            super().disconnected(ms)
            self.ws_tail.clear();self.latest_previews.clear();self.preview_kind.clear()

    def verified_snapshot(self,symbol,reason,queued,snapshot,ms,audit=False):
        with self.lock:
            super().confirm(symbol,reason,queued,snapshot,ms)
            if snapshot['requested_ms']>=self.target and snapshot['rows'][-1]['time']==self.target:
                self.target_verified.add(symbol)
                self.target_verified_ms[symbol]=ms
                if audit:self.audit_verified.add(symbol)
            # If the latest update arrived during the REST read, recompute it.
            latest=self.last.get(symbol)
            if latest and 0<=ms-latest[1]<=STALE_MS:
                self.refresh_preview(symbol,latest[0],latest[1])


def take_work(engines,ms):
    ready=[]
    for i,e in enumerate(engines):
        with e.lock:
            for s,(reason,t) in e.pending.items():
                if ms-e.last_rest.get(s,0)>=MIN_RECHECK_MS and ms>=e.retry_after.get(s,0):
                    priority=-1 if ms-t>=AGE_PRIORITY_MS else PRIORITY[reason]
                    ready.append((priority,t,s,i))
    if not ready:return None
    _,t,s,i=min(ready)
    e=engines[i]
    with e.lock:
        job=e.pending.pop(s,None)
        if job is None:return None
        e.last_rest[s]=ms
        return e,(s,job[0],job[1])


def coverage(engines,selected,audit,observed,target,live_threads=0):
    r=summarize(engines,selected,audit,observed,live_threads)
    before,after,canonical,temporary,verified,audited,seeded_before=set(),set(),set(),set(),set(),set(),set()
    delays={}
    for e in engines:
        with e.lock:
            before.update(e.seen_before);after.update(e.seen_after)
            verified.update(e.target_verified);audited.update(e.audit_verified);seeded_before.update(e.pre_target_seeded)
            delays.update({s:max(0,v-target) for s,v in e.target_verified_ms.items()})
            for s,p in e.latest_previews.items():
                if 0<=observed-p['observed_ms']<=STALE_MS and p['time']==hour(observed):
                    if e.preview_kind.get(s)=='REST_closed':canonical.add(s)
                    elif e.preview_kind.get(s)=='WS_provisional':temporary.add(s)
    expected=set(selected)
    r.update(target_hour_ms=target,actual_rollover_observed=bool(before and after and observed>=target),
             seen_before_count=len(before),seen_after_count=len(after),pre_target_seeded=len(seeded_before),
             canonical_current_previews=len(canonical),provisional_current_previews=len(temporary),
             post_rollover_rest_verified=len(verified),post_rollover_full_audit=len(audited),
             missing_before=sorted(expected-before),missing_after=sorted(expected-after),
             missing_canonical_preview=sorted(expected-canonical),missing_post_rollover_rest=sorted(expected-verified),
             missing_post_rollover_audit=sorted(set(audit)-audited),
             rollover_recovery_ms_max=max(delays.values(),default=None),
             rollover_recovery_ms_by_symbol=delays)
    # P19.2's historical failure counter is kept for audit. Recovered failures
    # no longer block the new gate if every current, strict check is satisfied.
    r['rollover_passed']=bool(r['transport_passed'] and hour(observed)==target and before==after==expected
          and canonical==verified==expected and r['ready_history']==len(expected)
          and not r['pending'] and not r['seed_failures'] and set(audit)<=audited)
    return r


def full_stage(selected,get,deadline,cache_path):
    started=time.monotonic()
    # Start sockets before REST bootstrap. Guarantee at least 90s subscription time.
    wall=now_ms();target=hour(wall)+STEP
    if target-wall<90_000:target+=STEP
    groups=shards(selected);engines=[RolloverEngine(g,target) for g in groups]
    cache=CandleCache(selected);owner={s:e for e in engines for s in e.symbols}
    audit={s for group in groups for s in group[:3]}
    stop=threading.Event();threads=[]
    target_scheduled=False;checkpoint=None;bootstrap_done=set();failure_log={}
    last_progress=0;first_coverage=None;ready_since=None
    try:
        for e in engines:
            thread=threading.Thread(target=receiver,args=(e,stop),daemon=True)
            thread.start();threads.append(thread);stop.wait(1)
        # Single paced REST consumer throughout, including initial bootstrap.
        boot=list(selected)
        while time.monotonic()<deadline-20:
            ms=now_ms()
            if hour(ms)>target:
                break
            if ms>=target and not target_scheduled:
                checkpoint=cache.checkpoint(cache_path,ms)
                target_scheduled=True
                for s,e in owner.items():
                    with e.lock:
                        if s not in e.target_verified:e.enqueue(s,'rollover',ms)
                print(json.dumps({'event':'hour_boundary','target_ms':target,'checkpoint':checkpoint,
                                  'bootstrap_attempted':len(bootstrap_done)}),flush=True)
            if time.monotonic()-last_progress>=60:
                last_progress=time.monotonic()
                with_counts=[]
                for e in engines:
                    with e.lock:with_counts.append((len(e.acks),len(e.updates),len(e.seeds),len(e.target_verified),len(e.pending)))
                print(json.dumps({'event':'progress','expected':len(selected),'bootstrap_attempted':len(bootstrap_done),
                                  'acks':sum(x[0] for x in with_counts),'received':sum(x[1] for x in with_counts),
                                  'seeded':sum(x[2] for x in with_counts),'post_rollover_rest':sum(x[3] for x in with_counts),
                                  'pending':sum(x[4] for x in with_counts)}),flush=True)
            if boot:
                s=boot.pop(0);e=owner[s];reason='no_seed';queued=ms
                with e.lock:e.pending.pop(s,None);e.last_rest[s]=ms
                bootstrap_done.add(s)
            else:
                work=take_work(engines,ms)
                if not work:
                    if target_scheduled:
                        snap=coverage(engines,selected,audit,ms,target)
                        if snap['rollover_passed']:
                            if ready_since is None:ready_since=time.monotonic()
                            if time.monotonic()-ready_since>=30:
                                first_coverage=snap;break
                        else:ready_since=None
                    stop.wait(.2);continue
                e,(s,reason,queued)=work
            try:
                full_audit=ms>=target and s in audit and s not in e.audit_verified
                snapshot=cache.refresh(get,s,force_full=full_audit)
                e.verified_snapshot(s,reason,queued,snapshot,now_ms(),audit=full_audit)
                failure_log.pop(s,None)
            except (MarketDataError,RuntimeError,ValueError,KeyError) as exc:
                e.fail_seed(s,exc,now_ms())
                with e.lock:
                    e.counts['rest_confirmation_failures']+=1
                    e.enqueue(s,'rollover' if now_ms()>=target else 'no_seed',now_ms())
                failure_log[s]=str(exc)[:180]
        # Capture simultaneous state before stopping sockets, then separately verify shutdown.
        observed=now_ms()
        result=coverage(engines,selected,audit,observed,target)
    finally:
        stop.set()
        join_end=time.monotonic()+15
        for t in threads:t.join(max(0,join_end-time.monotonic()))
    live=sum(t.is_alive() for t in threads)
    result['live_threads_after_stop']=live
    if live:result['rollover_passed']=False;result['transport_passed']=False
    result.update(bootstrap_attempted=len(bootstrap_done),cache_counts=dict(cache.counts),
                  closed_revisions=cache.revisions,boundary_checkpoint=checkpoint,
                  final_checkpoint=cache.checkpoint(cache_path,now_ms()),
                  remaining_failures=failure_log,sustained_gate_30s=first_coverage is not None,
                  elapsed_seconds=round(time.monotonic()-started,3))
    result['rollover_passed']=bool(result['rollover_passed'] and result['sustained_gate_30s'])
    return result


def run(output,cache_path,minutes=85):
    started=time.monotonic();deadline=started+minutes*60
    client=P18Client(scanner.BASE_URL)
    get=lambda path,params=None:client.get(scanner.get_session,path,params,
                                          stop_requested=lambda:time.monotonic()>=deadline)
    report={'scope':'P19.3 public full candidate cache and actual hourly rollover',
            'started_at':datetime.now(timezone.utc).isoformat(),'errors':[],
            'strategy':{'length':6,'interval':'1h','long_max':LOW,'short_min':HIGH,
                        'guard_low':GUARD_LOW,'guard_high':GUARD_HIGH},
            'classification_certified':False,'chart_parity_certified':False,
            'cross_run_cache_certified':False,'production_ready':False}
    try:
        selected,meta=inventory(get('/openApi/swap/v2/quote/contracts'),
                                get('/openApi/swap/v1/quote/tradingSchedule'))
        report.update(meta,eligible=len(selected))
        report['full']=full_stage(selected,get,deadline,cache_path)
        print(json.dumps({k:report['full'][k] for k in
                          ('expected','acked','fresh','canonical_current_previews','provisional_current_previews',
                           'post_rollover_rest_verified','post_rollover_full_audit','rollover_passed','cache_counts',
                           'elapsed_seconds')},allow_nan=False),flush=True)
    except Exception as exc:
        report['errors'].append(type(exc).__name__+': '+str(exc)[:200])
    finally:
        report.update(api=client.snapshot(),elapsed_seconds=round(time.monotonic()-started,3),
                      finished_at=datetime.now(timezone.utc).isoformat())
        report['coverage_passed']=bool(report.get('full',{}).get('rollover_passed')
                                      and not report['errors'] and not report.get('classification_unresolved'))
        path=Path(output);tmp=path.with_suffix('.tmp')
        tmp.write_text(json.dumps(report,indent=2,allow_nan=False)+'\n',encoding='utf-8');tmp.replace(path)
    return report['coverage_passed']


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output',default='p193_report.json')
    parser.add_argument('--cache',default='p193_closed_cache.json')
    parser.add_argument('--minutes',type=int,choices=(70,85,90),default=85)
    args=parser.parse_args()
    sys.exit(0 if run(args.output,args.cache,args.minutes) else 1)
