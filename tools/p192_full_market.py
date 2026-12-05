"""P19.2 simultaneous full-candidate hybrid coverage, public/read-only."""
import argparse
import json
import sys
import threading
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from market_data import MarketDataError, active_contracts, integer
from tools.p183_scope import classify_crypto_scope, USER_EXCLUDED
from tools.p18_speed_probe import P18Client, status_evidence
from tools.p19_hybrid import (Engine, receiver, rest_snapshot, now_ms, STEP, STALE_MS,
                              MIN_RECHECK_MS, PRIORITY, LOW, HIGH, GUARD_LOW, GUARD_HIGH)
import scanner

MAX_SHARD = 100


def inventory(rows, schedule):
    active = active_contracts(rows)
    mapping = classify_crypto_scope(active, schedule)
    eligible = [s for s in active if mapping[s]['scope_class'] == 'crypto_candidate']
    if not eligible or set(eligible) & USER_EXCLUDED:
        raise MarketDataError('empty or excluded candidate universe')
    # Keep the known precision-mismatch examples in the first shard for audit.
    priority = ('BTC-USDT', 'ETH-USDT', 'SOL-USDT', '1000000MOG-USDT', '10000NEX-USDT')
    eligible = list(dict.fromkeys([s for s in priority if s in eligible] + eligible))
    return eligible, {'active_contracts': len(active),
                      'classification_counts': dict(Counter(v['scope_class'] for v in mapping.values())),
                      'classification_unresolved': sorted(s for s,v in mapping.items() if v['scope_class']=='unresolved'),
                      'explicit_exclusions': sorted(USER_EXCLUDED),
                      'exclusions_present_in_active': sorted(USER_EXCLUDED.intersection(active)),
                      'non_status_1_usdt': sum(1 for r in rows if r['currency'].upper()=='USDT' and integer(r['status'],'status')!=1),
                      'status_evidence': status_evidence(rows)}


def shards(symbols, size=MAX_SHARD):
    if not 1<=size<=MAX_SHARD or not symbols or len(symbols)!=len(set(symbols)):
        raise ValueError('invalid or duplicated shard universe')
    if set(symbols)&USER_EXCLUDED:
        raise ValueError('explicitly excluded contract')
    return [list(symbols[i:i+size]) for i in range(0,len(symbols),size)]


def choose_work(engines, ms):
    """One consumer; globally prioritize candidates across all connections."""
    ready=[]
    for i,e in enumerate(engines):
        with e.lock:
            for s,(reason,t) in e.pending.items():
                if ms-e.last_rest.get(s,0)>=MIN_RECHECK_MS and ms>=e.retry_after.get(s,0):
                    ready.append((PRIORITY[reason],t,s,i))
    if not ready:
        return None
    e=engines[min(ready)[-1]]
    job=e.pop(ms)
    return (e,job) if job else None


def summarize(engines, selected, audit_samples, observed, live_threads=0):
    """A simultaneous, end-of-window coverage snapshot; no denominator shrinkage."""
    if len(selected)!=len(set(selected)) or Counter(s for e in engines for s in e.symbols)!=Counter(selected):
        raise ValueError('shards must partition the selected universe exactly')
    expected=set(selected)
    acked,received,fresh,preview_current,seeded,verified=set(),set(),set(),set(),set(),set()
    pending,failures,errors,finals,mismatches={}, {}, {}, {}, {}
    per_shard=[]
    total=Counter()
    for i,e in enumerate(engines):
        with e.lock:
            a=set(e.acks); u=set(e.updates)
            f={s for s,(row,ms) in e.last.items()
               if 0<=observed-ms<=STALE_MS and row['time']<=observed<row['time']+STEP}
            p={s for s,v in e.latest_previews.items() if s in f and
               0<=observed-v['observed_ms']<=STALE_MS and v['time']<=observed<v['time']+STEP}
            current_seeds={s for s,v in e.seeds.items() if
                           (v['rows'][-1]['status']=='Live' and v['rows'][-1]['time']<=observed<v['rows'][-1]['time']+STEP)
                           or (v['rows'][-1]['status']=='Closed' and
                               v['rows'][-1]['time']+STEP<=observed<v['rows'][-1]['time']+2*STEP)}
            acked.update(a); received.update(u); fresh.update(f); preview_current.update(p); seeded.update(current_seeds)
            verified.update(e.verified); pending.update(e.pending); failures.update(e.seed_errors)
            finals.update(e.finals); mismatches.update(e.mismatches); total.update(e.counts)
            if e.errors:errors[str(i+1)]=dict(e.errors)
            per_shard.append({'shard':i+1,'symbols':sorted(e.symbols),'expected':len(e.symbols),
                              'acked':len(a),'received':len(u),'fresh':len(f),
                              'current_previews':len(p),'ready_history':len(current_seeds),
                              'missing_ack':sorted(e.symbols-a),'missing_fresh':sorted(e.symbols-f),
                              'missing_preview':sorted(e.symbols-p),'counts':dict(e.counts),
                              'errors':dict(e.errors)})
    transport=(acked==received==fresh==expected and not errors and
               total['ping']==total['pong'] and live_threads==0)
    data=(transport and seeded==preview_current==expected and not pending and not failures
          and set(audit_samples)<=verified and not total['rest_confirmation_failures'])
    return {'expected':len(expected),'selected':list(selected),'shards':per_shard,
            'acked':len(acked),'received':len(received),'fresh':len(fresh),
            'current_previews':len(preview_current),'ready_history':len(seeded),
            'rest_verified_during_stream':sorted(verified),'audit_samples':sorted(audit_samples),
            'audit_missing':sorted(set(audit_samples)-verified),
            'missing_ack':sorted(expected-acked),'missing_received':sorted(expected-received),
            'missing_fresh':sorted(expected-fresh),'missing_current_previews':sorted(expected-preview_current),
            'missing_ready_history':sorted(expected-seeded),'pending':pending,'seed_failures':failures,
            'errors':errors,'final_observations':finals,'open_mismatches':mismatches,
            'counts':dict(total),'live_threads_after_stop':live_threads,'observed_ms':observed,
            'transport_passed':bool(transport),'data_passed':bool(data)}


def full_stage(selected,get,seconds,deadline):
    started=time.monotonic()
    groups=shards(selected)
    engines=[Engine(group) for group in groups]
    audit_samples=[]
    seed_attempts=0
    # Bootstrap every candidate using the single paced REST client.
    # No concurrent REST bursts and no synthetic candles.
    for group,e in zip(groups,engines):
        for s in group:
            if time.monotonic()>=deadline-30:
                e.fail_seed(s,MarketDataError('bootstrap deadline'),now_ms());continue
            seed_attempts+=1
            try:e.seed(s,rest_snapshot(get,s))
            except (MarketDataError,RuntimeError,ValueError,KeyError) as exc:e.fail_seed(s,exc,now_ms())
        audit_samples.extend(group[:3])
        print(json.dumps({'bootstrap_shard':len(audit_samples)//3,'attempted_symbols':seed_attempts,
                          'ready_symbols_in_shard':len(e.seeds),'expected_in_shard':len(group)}),flush=True)
    initial_seeded=sum(len(e.seeds) for e in engines)
    bootstrap_seconds=time.monotonic()-started
    stop=threading.Event()
    threads=[]
    observation_started=time.monotonic()
    try:
        for group,e in zip(groups,engines):
            for s in group[:3]:
                if s in e.seeds:e.enqueue(s,'audit',now_ms())
            thread=threading.Thread(target=receiver,args=(e,stop),daemon=True)
            thread.start();threads.append(thread)
            # Small connection-start stagger, not a certified exchange limit.
            if len(threads)<len(engines):stop.wait(1)
        end=min(deadline, time.monotonic()+seconds+MAX_SHARD*.25+10)
        last_progress=0
        while time.monotonic()<end:
            ms=now_ms()
            if time.monotonic()-last_progress>=30:
                last_progress=time.monotonic()
                current_acks=current_updates=0
                for e in engines:
                    with e.lock:
                        current_acks+=len(e.acks);current_updates+=len(e.updates)
                print(json.dumps({'expected':len(selected),'acks':current_acks,
                                  'received_symbols':current_updates}),flush=True)
            if time.monotonic()+15<end:
                for e in engines:e.maintenance(ms)
                work=choose_work(engines,ms)
                if work:
                    e,(s,reason,queued)=work
                    try:e.confirm(s,reason,queued,rest_snapshot(get,s),now_ms())
                    except (MarketDataError,RuntimeError,ValueError,KeyError) as exc:
                        e.fail_seed(s,exc,now_ms())
                        with e.lock:e.counts['rest_confirmation_failures']+=1
                    continue
            stop.wait(.1)
    finally:
        stop.set()
        # Stop all connections before joining; bounded aggregate shutdown.
        join_end=time.monotonic()+15
        for thread in threads:thread.join(max(0,join_end-time.monotonic()))
    result=summarize(engines,selected,audit_samples,now_ms(),sum(t.is_alive() for t in threads))
    result.update(initial_seeded=initial_seeded,bootstrap_attempted_symbols=seed_attempts,
                  bootstrap_seconds=round(bootstrap_seconds,3),
                  observation_seconds=round(time.monotonic()-observation_started,3),
                  elapsed_seconds=round(time.monotonic()-started,3))
    return result


def run(output,seconds=240):
    started=time.monotonic()
    deadline=started+35*60
    client=P18Client(scanner.BASE_URL)
    get=lambda path,params=None:client.get(scanner.get_session,path,params,
                                          stop_requested=lambda:time.monotonic()>=deadline)
    report={'scope':'P19.2 simultaneous full candidate coverage, public read-only',
            'started_at':datetime.now(timezone.utc).isoformat(),'errors':[],
            'strategy':{'length':6,'interval':'1h','long_max':LOW,'short_min':HIGH,
                        'guard_low':GUARD_LOW,'guard_high':GUARD_HIGH},
            'shard_limit':MAX_SHARD,'classification_certified':False,'chart_parity_certified':False,
            'cross_run_cache_certified':False,'production_ready':False}
    try:
        rows=get('/openApi/swap/v2/quote/contracts')
        selected,meta=inventory(rows,get('/openApi/swap/v1/quote/tradingSchedule'))
        report.update(meta,eligible=len(selected))
        result=full_stage(selected,get,seconds,deadline)
        report['full']=result
        print(json.dumps({k:result[k] for k in ('expected','acked','received','fresh','current_previews',
                         'ready_history','initial_seeded','transport_passed','data_passed','counts',
                         'bootstrap_seconds','observation_seconds','elapsed_seconds')},allow_nan=False),flush=True)
    except Exception as exc:
        report['errors'].append(type(exc).__name__+': '+str(exc)[:200])
    finally:
        report.update(api=client.snapshot(),elapsed_seconds=round(time.monotonic()-started,3),
                      finished_at=datetime.now(timezone.utc).isoformat())
        report['coverage_passed']=bool(report.get('full',{}).get('data_passed')
            and not report['errors'] and not report.get('classification_unresolved'))
        path=Path(output);tmp=path.with_suffix('.tmp')
        tmp.write_text(json.dumps(report,indent=2,allow_nan=False)+'\n',encoding='utf-8');tmp.replace(path)
    return report['coverage_passed']


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output',default='p192_full_market.json')
    parser.add_argument('--seconds',type=int,choices=(180,240,300),default=240)
    args=parser.parse_args()
    sys.exit(0 if run(args.output,args.seconds) else 1)
