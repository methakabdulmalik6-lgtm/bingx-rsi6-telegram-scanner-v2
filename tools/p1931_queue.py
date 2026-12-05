"""P19.3.1: separate recovery and candidate work, public market pilot only."""
import argparse
import json
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from market_data import MarketDataError
from tools.p193_candle_cache import (CandleCache, RolloverEngine, coverage, hour, now_ms,
                                     STEP, MIN_RECHECK_MS,
                                     receiver, shards, inventory, P18Client, scanner)
from tools.p19_hybrid import LOW, HIGH, GUARD_LOW, GUARD_HIGH, STALE_MS, final_observation

# Explicit pilot service objectives, not exchange guarantees. Every observed
# candidate remains outstanding until a same-hour REST request covers it.
HARD_SLA_MS=30_000
GUARD_SLA_MS=60_000
GATE_HOLD_SECONDS=30
MAX_GATE_SAMPLE_GAP=10
DRAIN_SECONDS=65
MAX_CANDIDATE_SAMPLES=4096
HARD_REPEAT_MS=10_000
# Reserve time for pacing and a normal response before the candle closes.
BOUNDARY_RESERVE_MS=15_000


def candidate_deadline(candidate):
    deadline=candidate['first_ms']+GUARD_SLA_MS
    if candidate['hard_ms'] is not None:
        deadline=min(deadline,candidate['hard_ms']+HARD_SLA_MS)
    return min(deadline,candidate['hour']+STEP)


class QueueEngine(RolloverEngine):
    def __init__(self,symbols,target):
        super().__init__(symbols,target)
        self.candidates={}
        self.covered_ms={}
        self.recovery_latest={}
        self.candidate_violations=[]
        self.candidate_latency_max_ms=0
        self.hard_latency_max_ms=0
        self.last_sample={}
        self.last_hard_covered={}
        self.first_target_verified_ms={}
        # This generation captures readiness losses between gate snapshots.
        self.readiness_epoch=0

    def enqueue(self,symbol,reason,ms):
        with self.lock:
            if symbol not in self.symbols:raise ValueError('out of scope')
            if reason!='candidate':
                self.readiness_epoch+=1
                # Repeated no-seed/rollover observations are one requirement.
                # Regression/reconnect events require a read started after them.
                if reason in ('regression','reconnect'):
                    self.recovery_latest[symbol]=ms
                super().enqueue(symbol,reason,ms)
                return
            p=self.latest_previews.get(symbol)
            if not p or p['observed_ms']!=ms:
                return
            sample=(ms,p['time'],p['rsi'])
            if ms<self.covered_ms.get(symbol,-1) or sample==self.last_sample.get(symbol):
                self.counts['candidate_duplicate_suppressed']+=1
                return
            self.last_sample[symbol]=sample
            hard=p['rsi']<=LOW or p['rsi']>=HIGH
            old=self.candidates.get(symbol)
            if old and old['hour']!=p['time']:
                self.violation(symbol,old,'hour_expired',ms)
                old=None
            if old is None:
                self.candidates[symbol]={'hour':p['time'],'first_ms':ms,'last_ms':ms,
                    'hard_ms':ms if hard else None,'latest_rsi':p['rsi'],'overdue_logged':False,
                    'samples':[(ms,p['rsi'])]}
                self.counts['candidate_jobs_created']+=1
            else:
                if len(old['samples'])>=MAX_CANDIDATE_SAMPLES:
                    if not old.get('overflow_logged'):
                        self.violation(symbol,old,'sample_overflow',ms);old['overflow_logged']=True
                    return
                old['samples'].append((ms,p['rsi']))
                old['last_ms']=ms;old['latest_rsi']=p['rsi']
                if hard and old['hard_ms'] is None:old['hard_ms']=ms
                self.counts['candidate_coalesced']+=1
            self.counts['candidate_queue_high_water']=max(self.counts['candidate_queue_high_water'],len(self.candidates))

    def fail_seed(self,symbol,exc,ms):
        with self.lock:
            self.readiness_epoch+=1
            super().fail_seed(symbol,exc,ms)

    def observe(self,symbol,row,ms):
        with self.lock:
            # An update may repair an expired feed before the next snapshot.
            # Record that gap before the old observation is replaced.
            previous=self.last.get(symbol)
            preview=self.latest_previews.get(symbol)
            if previous and not 0<=ms-previous[1]<=STALE_MS:
                self.readiness_epoch+=1
            if preview and not 0<=ms-preview['observed_ms']<=STALE_MS:
                self.readiness_epoch+=1
            super().observe(symbol,row,ms)

    def refresh_preview(self,symbol,row,ms):
        with self.lock:
            previous=self.preview_kind.get(symbol)
            super().refresh_preview(symbol,row,ms)
            if previous=='REST_closed' and self.preview_kind.get(symbol)!='REST_closed':
                self.readiness_epoch+=1

    def violation(self,symbol,c,kind,ms):
        self.candidate_violations.append({'symbol':symbol,'kind':kind,'hour':c['hour'],
            'first_ms':c['first_ms'],'hard_ms':c['hard_ms'],'observed_ms':ms})
        self.counts['candidate_'+kind]+=1

    def check_candidates(self,ms):
        with self.lock:
            for s,c in list(self.candidates.items()):
                if hour(ms)!=c['hour']:
                    self.violation(s,c,'hour_expired',ms);del self.candidates[s]
                    continue
                deadline=candidate_deadline(c)
                if ms>deadline and not c['overdue_logged']:
                    self.violation(s,c,'deadline_missed',ms);c['overdue_logged']=True

    def verified_snapshot(self,symbol,reason,queued,snapshot,ms,audit=False):
        with self.lock:
            final_observation(snapshot,ms)
            req=snapshot['requested_ms']
            # Validate latency before clearing anything, including time spent in REST.
            self.check_candidates(ms)
            c=self.candidates.get(symbol)
            self.covered_ms[symbol]=req
            super().verified_snapshot(symbol,reason,queued,snapshot,ms,audit)
            if symbol in self.target_verified:
                first=self.target_verified_ms[symbol]
                # Base class updates its timestamp on every read; retain first below.
                self.target_verified_ms[symbol]=self.first_target_verified_ms.setdefault(symbol,first)
            if c and c['hour']==snapshot['rows'][-1]['time'] and c['first_ms']<req:
                self.candidate_latency_max_ms=max(self.candidate_latency_max_ms,ms-c['first_ms'])
                if c['hard_ms'] is not None and c['hard_ms']<req:
                    self.hard_latency_max_ms=max(self.hard_latency_max_ms,ms-c['hard_ms'])
                self.counts['candidate_jobs_served']+=1
                # New WS observations after request start are NOT covered by it.
                covered=[(t,v) for t,v in c['samples'] if t<req]
                later=[(t,v) for t,v in c['samples'] if t>=req]
                hard_covered=[(t,v) for t,v in covered if v<=LOW or v>=HIGH]
                if hard_covered:
                    self.last_hard_covered[symbol]=(ms,'long' if hard_covered[-1][1]<=LOW else 'short')
                if not later:
                    self.candidates.pop(symbol,None)
                else:
                    # Preserve the FIRST post-request observation and every
                    # hard crossing, not just the latest (possibly guard-only) value.
                    self.candidates[symbol]={'hour':c['hour'],'first_ms':later[0][0],
                        'last_ms':later[-1][0],
                        'hard_ms':next((t for t,v in later if v<=LOW or v>=HIGH),None),
                        'latest_rsi':later[-1][1],'overdue_logged':False,'samples':later}
            # Clear only satisfied recovery work. An event during the request
            # still needs its own reconciliation, even after a successful read.
            if self.recovery_latest.get(symbol,-1)<req:
                self.pending.pop(symbol,None);self.recovery_latest.pop(symbol,None)

    def candidate_ready(self,s,ms):
        c=self.candidates[s]
        if ms<self.retry_after.get(s,0):return False
        if candidate_deadline(c)-ms<=BOUNDARY_RESERVE_MS:return True
        if c['hard_ms'] is not None:
            hard_zones={'long' if v<=LOW else 'short' for _,v in c['samples'] if v<=LOW or v>=HIGH}
            last=self.last_hard_covered.get(s)
            # New/opposite hard direction gets immediate priority. Continuing
            # hard observations use a 10s cooldown within the 30s SLA.
            return (last is None or hard_zones!={last[1]} or
                    ms-last[0]>=HARD_REPEAT_MS or ms-c['hard_ms']>=HARD_SLA_MS-5000)
        return ms-self.last_rest.get(s,0)>=MIN_RECHECK_MS


def next_work(engines,ms,candidates_only=False):
    choices=[]
    for i,e in enumerate(engines):
        with e.lock:
            e.check_candidates(ms)
            for s,c in e.candidates.items():
                if e.candidate_ready(s,ms):
                    choices.append((0,candidate_deadline(c),s,i,'candidate',c['first_ms']))
            if not candidates_only and hour(ms)+STEP-ms>BOUNDARY_RESERVE_MS:
                for s,(reason,t) in e.pending.items():
                    if ms>=e.retry_after.get(s,0) and ms-e.last_rest.get(s,0)>=MIN_RECHECK_MS:
                        choices.append((1,t,s,i,reason,t))
    if not choices:return None
    _,_,s,i,reason,t=min(choices)
    e=engines[i]
    with e.lock:
        if reason!='candidate':
            job=e.pending.pop(s,None)
            if job is None:return None
            reason,t=job
        elif s not in e.candidates or not e.candidate_ready(s,ms):
            return None
        e.last_rest[s]=ms
        return e,(s,reason,t)


def queue_status(engines,ms):
    pending={};violations=[];max_age=0;hard_max_age=0;deadline_missed=[]
    for e in engines:
        with e.lock:
            e.check_candidates(ms)
            violations.extend(e.candidate_violations)
            for s,c in e.candidates.items():
                age=ms-c['first_ms']
                hard_age=ms-c['hard_ms'] if c['hard_ms'] is not None else None
                pending[s]={**{k:v for k,v in c.items() if k!='samples'},'sample_count':len(c['samples']),'age_ms':age,'hard_age_ms':hard_age}
                max_age=max(max_age,age)
                hard_max_age=max(hard_max_age,hard_age or 0)
                if age>GUARD_SLA_MS or (hard_age is not None and hard_age>HARD_SLA_MS):
                    deadline_missed.append(s)
    return {'candidate_pending':pending,'candidate_violations':violations,
            'candidate_overdue':sorted(deadline_missed),'candidate_max_pending_age_ms':max_age,
            'candidate_max_hard_pending_age_ms':hard_max_age,
            'candidate_max_served_latency_ms':max((e.candidate_latency_max_ms for e in engines),default=0),
            'candidate_max_hard_served_latency_ms':max((e.hard_latency_max_ms for e in engines),default=0)}


def gate(engines,selected,audit,ms,target):
    # One simultaneous snapshot under all shard locks. No denominator shrinkage.
    from contextlib import ExitStack
    with ExitStack() as stack:
        for e in engines:stack.enter_context(e.lock)
        if ms is None:ms=now_ms()
        observed_monotonic=time.monotonic()
        r=coverage(engines,selected,audit,ms,target)
        q=queue_status(engines,ms)
        r.update(q)
        r['observed_monotonic']=observed_monotonic
        r['readiness_epochs']=[e.readiness_epoch for e in engines]
        r['recovery_gate_passed']=r['rollover_passed']
        # Any observed deadline miss or expired candidate is retained and blocks
        # acceptance. A live candidate within SLA does not mean corrupt history.
        r['live_gate_passed']=bool(r['recovery_gate_passed'] and not q['candidate_overdue'] and not q['candidate_violations'])
        return r



class SustainedReadiness:
    """Track whether a passing gate stayed valid between sampled snapshots."""
    def __init__(self):
        self.ready_since=None
        self.last_sample=None
        self.last_wall_ms=None
        self.epochs=None
        self.max_sample_gap=0

    def sample(self,snapshot,mono):
        gap=mono-self.last_sample if self.last_sample is not None else 0
        wall_ms=snapshot['observed_ms']
        wall_reversed=self.last_wall_ms is not None and wall_ms<self.last_wall_ms
        epochs=tuple(snapshot['readiness_epochs'])
        changed=self.epochs is not None and epochs!=self.epochs
        self.last_sample=mono
        self.last_wall_ms=wall_ms
        self.epochs=epochs
        if not snapshot['live_gate_passed']:
            self.ready_since=None
            return False
        if self.ready_since is None or changed or wall_reversed or gap<0 or gap>MAX_GATE_SAMPLE_GAP:
            self.ready_since=mono
            self.max_sample_gap=0
            return False
        self.max_sample_gap=max(self.max_sample_gap,gap)
        return mono-self.ready_since>=GATE_HOLD_SECONDS


def serve(cache,get,e,s,reason,queued,audit,target,failures,failure_events):
    try:
        ms=now_ms()
        full_audit=ms>=target and s in audit and s not in e.audit_verified
        snap=cache.refresh(get,s,force_full=full_audit)
        e.verified_snapshot(s,reason,queued,snap,now_ms(),audit=full_audit)
        failures.pop(s,None)
    except (MarketDataError,RuntimeError,ValueError,KeyError) as exc:
        e.fail_seed(s,exc,now_ms())
        with e.lock:
            e.counts['rest_confirmation_failures']+=1
            # Even a candidate failure invalidates the available seed until
            # verified again. Candidate remains pending and its age is retained.
            e.enqueue(s,'rollover' if now_ms()>=target else 'no_seed',now_ms())
        failures[s]=str(exc)[:180]
        failure_events.append({'symbol':s,'reason':reason,'queued_ms':queued,
                               'observed_ms':now_ms(),'error':failures[s]})


def full_stage(selected,get,deadline,cache_path):
    started=time.monotonic()
    wall=now_ms();target=hour(wall)+STEP
    if target-wall<90_000:target+=STEP
    groups=shards(selected);engines=[QueueEngine(g,target) for g in groups]
    cache=CandleCache(selected);owner={s:e for e in engines for s in e.symbols}
    audit={s for group in groups for s in group[:3]}
    stop=threading.Event();threads=[]
    target_scheduled=False;checkpoint=None;bootstrap_done=set();failures={};failure_events=[]
    last_progress=0;last_sample=0;accepted=None;sample_count=0
    sustained=SustainedReadiness()
    boot=list(selected)
    last_target_snapshot=None
    try:
        for e in engines:
            t=threading.Thread(target=receiver,args=(e,stop),daemon=True)
            t.start();threads.append(t);stop.wait(1)
        while time.monotonic()<deadline-DRAIN_SECONDS-15:
            ms=now_ms()
            if hour(ms)>target:break
            # Finish observation inside the target candle. Leave a full drain
            # budget and receiver shutdown time before the next rollover.
            closing_target=(ms>=target+STEP-(DRAIN_SECONDS+15)*1000)
            if ms>=target and not target_scheduled:
                checkpoint=cache.checkpoint(cache_path,ms);target_scheduled=True
                for s,e in owner.items():
                    with e.lock:
                        if s not in e.target_verified:e.enqueue(s,'rollover',ms)
                print(json.dumps({'event':'hour_boundary','target_ms':target,'checkpoint':checkpoint,
                                  'bootstrap_attempted':len(bootstrap_done)}),flush=True)
            # Evaluate the live gate while work is flowing, not just when idle.
            mono=time.monotonic()
            if target_scheduled and not boot and mono-last_sample>=1:
                snap=gate(engines,selected,audit,None,target)
                mono=time.monotonic()
                last_sample=mono;sample_count+=1
                last_target_snapshot=snap
                if sustained.sample(snap,snap['observed_monotonic']):
                    accepted=snap;break
            if closing_target:
                break
            if mono-last_progress>=60:
                last_progress=mono
                q=queue_status(engines,ms)
                metrics=[]
                for e in engines:
                    with e.lock:metrics.append((len(e.acks),len(e.updates),len(e.seeds),len(e.target_verified),len(e.pending)))
                print(json.dumps({'event':'progress','expected':len(selected),'bootstrap_attempted':len(bootstrap_done),
                    'acks':sum(x[0] for x in metrics),'received':sum(x[1] for x in metrics),
                    'seeded':sum(x[2] for x in metrics),'post_rollover_rest':sum(x[3] for x in metrics),
                    'recovery_pending':sum(x[4] for x in metrics),'candidate_pending':len(q['candidate_pending']),
                    'candidate_violations':len(q['candidate_violations'])}),flush=True)
            # During bootstrap, don't starve already observed signal candidates.
            work=next_work(engines,ms,candidates_only=bool(boot))
            if work is None and boot and hour(ms)+STEP-ms>BOUNDARY_RESERVE_MS:
                s=boot.pop(0);e=owner[s];queued=ms;reason='no_seed'
                with e.lock:e.pending.pop(s,None);e.last_rest[s]=ms
                bootstrap_done.add(s);work=e,(s,reason,queued)
            if work:
                e,(s,reason,queued)=work
                serve(cache,get,e,s,reason,queued,audit,target,failures,failure_events)
            else:stop.wait(.2)
        result=accepted or last_target_snapshot or gate(engines,selected,audit,None,target)
    finally:
        stop.set()
        join_end=time.monotonic()+15
        for t in threads:t.join(max(0,join_end-time.monotonic()))
    live=sum(t.is_alive() for t in threads)
    # Freeze new intake, then drain every outstanding candidate. The coverage
    # snapshot above represents the LIVE window, not the subsequent drain.
    # No extra structural failures or deadline violations may be hidden.
    drain_started=time.monotonic()
    drain_end=min(deadline-5,drain_started+DRAIN_SECONDS)
    if not live:
        while time.monotonic()<drain_end and hour(now_ms())==target:
            q=queue_status(engines,now_ms())
            if not q['candidate_pending']:break
            work=next_work(engines,now_ms(),candidates_only=True)
            if work:
                e,(s,reason,queued)=work
                serve(cache,get,e,s,reason,queued,audit,target,failures,failure_events)
            else:time.sleep(.2)
    q=queue_status(engines,now_ms())
    residual={s:r for e in engines for s,r in e.pending.items()}
    residual_failures={s:r for e in engines for s,r in e.seed_errors.items()}
    result.update(live_threads_after_stop=live,bootstrap_attempted=len(bootstrap_done),
                  cache_counts=dict(cache.counts),closed_revisions=cache.revisions,
                  boundary_checkpoint=checkpoint,final_checkpoint=cache.checkpoint(cache_path,now_ms()),
                  remaining_failures=failures,rest_failure_events=failure_events,sustained_gate_30s=accepted is not None,
                  gate_sample_count=sample_count,gate_max_sample_gap_seconds=round(sustained.max_sample_gap,3),
                  candidate_drain=q,drain_seconds=round(time.monotonic()-drain_started,3),
                  post_drain_recovery_pending=residual,post_drain_seed_failures=residual_failures,
                  elapsed_seconds=round(time.monotonic()-started,3))
    result['rollover_passed']=bool(accepted is not None and not live and not failures and not residual
         and not residual_failures and not q['candidate_pending'] and not q['candidate_violations'])
    return result


def run(output,cache_path,minutes=85):
    started=time.monotonic();deadline=started+minutes*60
    client=P18Client(scanner.BASE_URL)
    get=lambda path,params=None:client.get(scanner.get_session,path,params,
                                          stop_requested=lambda:time.monotonic()>=deadline)
    report={'scope':'P19.3.1 full candidate coverage and bounded verification queue',
            'started_at':datetime.now(timezone.utc).isoformat(),'errors':[],
            'strategy':{'length':6,'interval':'1h','long_max':LOW,'short_min':HIGH,
                        'guard_low':GUARD_LOW,'guard_high':GUARD_HIGH},
            'candidate_sla_ms':{'hard':HARD_SLA_MS,'guard':GUARD_SLA_MS},
            'classification_certified':False,'chart_parity_certified':False,
            'cross_run_cache_certified':False,'production_ready':False}
    try:
        selected,meta=inventory(get('/openApi/swap/v2/quote/contracts'),
                                get('/openApi/swap/v1/quote/tradingSchedule'))
        report.update(meta,eligible=len(selected))
        report['full']=full_stage(selected,get,deadline,cache_path)
        f=report['full']
        print(json.dumps({k:f[k] for k in ('expected','acked','fresh','canonical_current_previews',
             'post_rollover_rest_verified','post_rollover_full_audit','rollover_passed',
             'sustained_gate_30s','cache_counts','elapsed_seconds')},allow_nan=False),flush=True)
    except Exception as exc:report['errors'].append(type(exc).__name__+': '+str(exc)[:200])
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
    parser.add_argument('--output',default='p1931_report.json')
    parser.add_argument('--cache',default='p1931_closed_cache.json')
    parser.add_argument('--minutes',type=int,choices=(70,85,90),default=85)
    args=parser.parse_args()
    sys.exit(0 if run(args.output,args.cache,args.minutes) else 1)
