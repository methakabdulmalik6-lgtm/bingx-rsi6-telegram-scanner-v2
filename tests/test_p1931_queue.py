"""Queue acceptance tests: no quiet-market assumption, no hidden misses."""
import unittest
from unittest.mock import Mock, patch
from tools.p1931_queue import QueueEngine, next_work, queue_status, gate, SustainedReadiness, HARD_SLA_MS, GUARD_SLA_MS
from tools.p193_candle_cache import CandleCache, STEP
from test_p193_candle_cache import T,S,raw,history

def preview(e,ms,rsi):
    e.latest_previews[S]={'rsi':rsi,'time':ms//STEP*STEP,'observed_ms':ms}
    e.enqueue(S,'candidate',ms)

def seeded():
    cache=CandleCache([S]);e=QueueEngine([S],T+STEP)
    old=cache.refresh(Mock(return_value=history(T)),S,clock_ms=lambda:T+1000)
    e.seed(S,old);e.acks.add(S);e.observe(S,raw(T),T+STEP-1000)
    new=T+STEP
    snap=cache.refresh(Mock(return_value=history(new,5)),S,clock_ms=lambda:new+1000)
    e.observe(S,raw(new),new+500)
    e.verified_snapshot(S,'rollover',new,snap,new+1000,audit=True)
    return e,cache,new

class QueueTests(unittest.TestCase):
    def test_gate_duration_uses_snapshot_time_before_aggregation_finishes(self):
        e,c,new=seeded()
        with patch('tools.p1931_queue.time.monotonic',return_value=29):
            final=gate([e],[S],[S],new+1001,new)
        self.assertEqual(final['observed_monotonic'],29)
        tracker=SustainedReadiness()
        for second in (0,10,20):
            earlier=dict(final,observed_monotonic=second)
            self.assertFalse(tracker.sample(earlier,earlier['observed_monotonic']))
        # Aggregation completes at 30, but the readiness snapshot was at 29.
        self.assertFalse(tracker.sample(final,final['observed_monotonic']))

    def test_readiness_window_restarts_after_recovery_between_samples(self):
        e,c,new=seeded()
        tracker=SustainedReadiness()
        initial=gate([e],[S],[S],new+1001,new)
        self.assertFalse(tracker.sample(initial,0))
        e.enqueue(S,'regression',new+1100)
        snap=c.refresh(Mock(return_value=history(new,5)),S,clock_ms=lambda:new+1200)
        e.verified_snapshot(S,'regression',new+1100,snap,new+1200)
        recovered=gate([e],[S],[S],new+1201,new)
        self.assertTrue(recovered['live_gate_passed'])
        self.assertFalse(tracker.sample(recovered,1))
        for second in range(2,31):
            self.assertFalse(tracker.sample(recovered,second))
        self.assertTrue(tracker.sample(recovered,31))

    def test_disconnect_changes_readiness_generation(self):
        e,c,new=seeded()
        epoch=e.readiness_epoch
        e.disconnected(new+2000)
        self.assertGreater(e.readiness_epoch,epoch)
        self.assertIn(S,e.pending)

    def test_feed_staleness_repaired_between_samples_is_recorded(self):
        e,c,new=seeded()
        before=e.readiness_epoch
        e.observe(S,raw(new),new+31_001)
        self.assertGreater(e.readiness_epoch,before)

    def test_regular_updates_do_not_reset_window(self):
        e,c,new=seeded()
        tracker=SustainedReadiness()
        self.assertFalse(tracker.sample(gate([e],[S],[S],new+1001,new),0))
        for second in range(1,31):
            e.observe(S,raw(new),new+1000+second*1000)
            passed=tracker.sample(gate([e],[S],[S],new+1001+second*1000,new),second)
            self.assertEqual(passed,second==30)

    def test_long_sample_gap_and_backwards_clock_restart_window(self):
        tracker=SustainedReadiness()
        snapshot={'live_gate_passed':True,'readiness_epochs':[0],'observed_ms':100}
        tracker.sample(snapshot,0)
        self.assertFalse(tracker.sample(snapshot,11))
        snapshot=dict(snapshot,observed_ms=99)
        self.assertFalse(tracker.sample(snapshot,20))
        for second in (25,30,35,40,45):
            self.assertFalse(tracker.sample(snapshot,second))
        self.assertTrue(tracker.sample(snapshot,50))

    def test_hour_rollover_cannot_complete_ready_window(self):
        e,c,new=seeded()
        tracker=SustainedReadiness()
        tracker.sample(gate([e],[S],[S],new+1001,new),0)
        self.assertFalse(tracker.sample(gate([e],[S],[S],new+STEP,new),5))

    def test_different_observations_in_same_millisecond_keep_hard_crossing(self):
        e=QueueEngine([S],T+STEP)
        preview(e,T+100,5.4)
        preview(e,T+100,4.9)
        self.assertEqual(e.candidates[S]['hard_ms'],T+100)
        self.assertEqual(len(e.candidates[S]['samples']),2)

    def test_observation_at_request_timestamp_remains_pending(self):
        e,c,new=seeded()
        preview(e,new+3000,5)
        snap=c.refresh(Mock(return_value=history(new,5)),S,clock_ms=lambda:new+3000)
        e.verified_snapshot(S,'candidate',new+3000,snap,new+3001)
        self.assertEqual(e.candidates[S]['hard_ms'],new+3000)

    def test_guard_is_separate_and_coalesced(self):
        e=QueueEngine([S],T+STEP)
        preview(e,T+1,5.4);preview(e,T+2,5.3)
        self.assertFalse(e.pending)
        self.assertEqual(e.candidates[S]['first_ms'],T+1)
        self.assertEqual(e.candidates[S]['last_ms'],T+2)
    def test_hard_upgrade_preserves_first_and_hard_time(self):
        e=QueueEngine([S],T+STEP)
        preview(e,T+1,5.4);preview(e,T+10,5);preview(e,T+11,5.4)
        self.assertEqual(e.candidates[S]['hard_ms'],T+10)
        e.last_rest[S]=T+9
        self.assertEqual(next_work([e],T+12)[1][1],'candidate')
    def test_ready_guard_preempts_aged_recovery_for_another_symbol(self):
        guard=QueueEngine([S],T+STEP)
        recovery=QueueEngine(['ETH-USDT'],T+STEP)
        recovery.enqueue('ETH-USDT','rollover',T)
        preview(guard,T+180_000,5.4)
        self.assertEqual(next_work([recovery,guard],T+180_001)[1][1],'candidate')

    def test_boundary_reserve_keeps_recovery_from_blocking_candidates(self):
        e=QueueEngine([S],T+STEP)
        ms=T+STEP-2000
        e.enqueue(S,'rollover',T)
        self.assertIsNone(next_work([e],ms))
        e.last_rest[S]=ms-1000
        preview(e,ms,5.4)
        self.assertEqual(next_work([e],ms)[1][1],'candidate')

    def test_earlier_guard_deadline_preempts_later_hard_deadline(self):
        guard=QueueEngine([S],T+STEP)
        hard=QueueEngine(['ETH-USDT'],T+STEP)
        preview(guard,T+1000,5.4)
        hard.latest_previews['ETH-USDT']={'rsi':5,'time':T,'observed_ms':T+40_000}
        hard.enqueue('ETH-USDT','candidate',T+40_000)
        self.assertIs(next_work([hard,guard],T+40_001)[0],guard)

    def test_recent_guard_does_not_block_data_gate(self):
        e,c,new=seeded();preview(e,new+2000,5.4)
        r=gate([e],[S],[S],new+2001,new)
        self.assertTrue(r['recovery_gate_passed'])
        self.assertTrue(r['live_gate_passed'])
        self.assertIn(S,r['candidate_pending'])
    def test_overdue_blocks_and_remains_visible(self):
        e=QueueEngine([S],T+STEP)
        preview(e,T+1,5)
        q=queue_status([e],T+HARD_SLA_MS+2)
        self.assertEqual(q['candidate_overdue'],[S])
        self.assertEqual(q['candidate_violations'][0]['kind'],'deadline_missed')
        self.assertEqual(len(queue_status([e],T+HARD_SLA_MS+3)['candidate_violations']),1)
    def test_expired_at_boundary_not_silent(self):
        e=QueueEngine([S],T+STEP);preview(e,T+STEP-1,98)
        q=queue_status([e],T+STEP+1)
        self.assertFalse(q['candidate_pending'])
        self.assertEqual(q['candidate_violations'][0]['kind'],'hour_expired')
    def test_success_clears_duplicate_recovery(self):
        e,c,new=seeded()
        e.enqueue(S,'rollover',new+2000)
        snap=c.refresh(Mock(return_value=history(new,5)),S,clock_ms=lambda:new+3000)
        e.verified_snapshot(S,'rollover',new+2000,snap,new+3000)
        self.assertFalse(e.pending)
        self.assertEqual(e.target_verified_ms[S],new+1000)
    def test_regression_during_request_stays_pending(self):
        e,c,new=seeded()
        snap=c.refresh(Mock(return_value=history(new,5)),S,clock_ms=lambda:new+2000)
        e.enqueue(S,'regression',new+2001)
        e.verified_snapshot(S,'candidate',new+1500,snap,new+2002)
        self.assertIn(S,e.pending)
    def test_recovery_at_request_timestamp_remains_pending(self):
        for reason in ('regression','reconnect'):
            with self.subTest(reason=reason):
                e,c,new=seeded()
                snap=c.refresh(Mock(return_value=history(new,5)),S,clock_ms=lambda:new+3000)
                e.enqueue(S,reason,new+3000)
                e.verified_snapshot(S,'candidate',new+1500,snap,new+3001)
                self.assertIn(S,e.pending)
                self.assertEqual(e.recovery_latest[S],new+3000)

    def test_new_observation_after_request_not_discarded(self):
        e,c,new=seeded()
        preview(e,new+2000,5.4)
        snap=c.refresh(Mock(return_value=history(new,5)),S,clock_ms=lambda:new+3000)
        preview(e,new+3001,4.9)
        e.verified_snapshot(S,'candidate',new+2000,snap,new+3002)
        self.assertEqual(e.candidates[S]['first_ms'],new+3001)
        self.assertEqual(e.candidates[S]['hard_ms'],new+3001)
        self.assertIsNone(e.finals[S]['direction'])
    def test_same_sample_not_requeued_after_confirmation(self):
        e,c,new=seeded()
        preview(e,new+2000,5.4)
        snap=c.refresh(Mock(return_value=history(new,5)),S,clock_ms=lambda:new+3000)
        e.verified_snapshot(S,'candidate',new+2000,snap,new+3000)
        preview(e,new+2000,5.4)
        self.assertFalse(e.candidates)
    def test_guard_latency_recorded_on_success(self):
        e,c,new=seeded();preview(e,new+2000,5.4)
        snap=c.refresh(Mock(return_value=history(new,5)),S,clock_ms=lambda:new+23000)
        e.verified_snapshot(S,'candidate',new+2000,snap,new+23000)
        self.assertEqual(e.candidate_latency_max_ms,21000)
        self.assertFalse(e.candidates)
    def test_late_confirmation_does_not_erase_violation(self):
        e,c,new=seeded();preview(e,new+2000,5)
        snap=c.refresh(Mock(return_value=history(new,5)),S,clock_ms=lambda:new+33000)
        e.verified_snapshot(S,'candidate',new+2000,snap,new+33000)
        self.assertFalse(e.candidates)
        self.assertTrue(e.candidate_violations)
    def test_recovery_not_hidden_by_candidate(self):
        e,c,new=seeded();preview(e,new+2000,5.4);e.enqueue(S,'regression',new+2001)
        self.assertFalse(gate([e],[S],[S],new+2002,new)['live_gate_passed'])

    def test_post_request_earliest_and_hard_crossing_preserved(self):
        e,c,new=seeded();preview(e,new+2000,5)
        snap=c.refresh(Mock(return_value=history(new,5)),S,clock_ms=lambda:new+3000)
        preview(e,new+3001,5.5);preview(e,new+3002,4.9);preview(e,new+3003,5.5)
        e.verified_snapshot(S,'candidate',new+2000,snap,new+3004)
        self.assertEqual(e.candidates[S]['first_ms'],new+3001)
        self.assertEqual(e.candidates[S]['hard_ms'],new+3002)
        self.assertEqual(len(e.candidates[S]['samples']),3)
    def test_redundant_no_seed_during_successful_read_cleared(self):
        e,c,new=seeded()
        snap=c.refresh(Mock(return_value=history(new,5)),S,clock_ms=lambda:new+3000)
        e.enqueue(S,'no_seed',new+3001)
        e.verified_snapshot(S,'no_seed',new+2000,snap,new+3002)
        self.assertFalse(e.pending)
    def test_repeated_hard_throttle_and_opposite_priority(self):
        e,c,new=seeded();preview(e,new+2000,5)
        snap=c.refresh(Mock(return_value=history(new,5)),S,clock_ms=lambda:new+3000)
        e.verified_snapshot(S,'candidate',new+2000,snap,new+3000)
        preview(e,new+4000,4.9)
        self.assertFalse(e.candidate_ready(S,new+4001))
        preview(e,new+4002,98)
        self.assertTrue(e.candidate_ready(S,new+4003))
