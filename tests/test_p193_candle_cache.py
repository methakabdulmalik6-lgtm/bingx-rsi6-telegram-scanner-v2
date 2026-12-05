"""Deterministic regression tests for cache and actual-boundary gate."""
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock
from tools.p193_candle_cache import (CandleCache,RolloverEngine,normalize,provisional,
                                     coverage,take_work,hour,STEP,CACHE_LIMIT)
from market_data import MarketDataError
from rsi_engine import calculate_rsi

T=hour(1700000000000)
S='BTC-USDT'

def raw(t,c='10',v='100'):
    return dict(time=t,open='10',high='20',low='1',close=c,volume=v)

def history(t,n=110):
    return [raw(t-i*STEP) for i in reversed(range(n))]

class CacheTests(unittest.TestCase):
    def test_user_excluded_ta_cannot_enter_cache(self):
        with self.assertRaisesRegex(ValueError, 'invalid cache scope'):
            CandleCache(['BTC-USDT','TA-USDT'])

    def test_full_bootstrap_and_delta_exact_math(self):
        c=CandleCache([S]);get=Mock(return_value=history(T))
        first=c.refresh(get,S,clock_ms=lambda:T+1000)
        self.assertEqual(get.call_args.args[1]['limit'],110)
        self.assertEqual(len(first['rows']),100)
        self.assertNotIn(T,c.closed[S])
        new=T+STEP
        get.return_value=history(new,5);get.return_value[-1]=raw(new,'15')
        result=c.refresh(get,S,clock_ms=lambda:new+1000)
        self.assertEqual(get.call_args.args[1]['limit'],5)
        self.assertEqual(result['rsi'],calculate_rsi(['10']*99+['15']))
        self.assertIn(T,c.closed[S]);self.assertNotIn(new,c.closed[S])
    def test_99_history_recovery_no_fabrication(self):
        c=CandleCache([S]);get=Mock(side_effect=[history(T,99),[raw(T-99*STEP)]])
        result=c.refresh(get,S,clock_ms=lambda:T+1000)
        self.assertEqual(len(result['rows']),100)
        self.assertEqual(c.counts['gap_reads'],1)
        c=CandleCache([S]);get=Mock(return_value=history(T,99))
        with self.assertRaisesRegex(MarketDataError,'Not enough'):c.refresh(get,S,clock_ms=lambda:T+1000)
    def test_boundary_request_not_final(self):
        c=CandleCache([S]);clock=iter([T+STEP-2,T+STEP-1,T+STEP+1])
        with self.assertRaisesRegex(MarketDataError,'crossed hour'):
            c.refresh(Mock(return_value=history(T)),S,clock_ms=lambda:next(clock))
        self.assertNotIn(T,c.closed[S])
    def test_duplicate_unaligned_and_ohlc(self):
        bad=raw(T);bad['close']='30'
        for rows in ([raw(T),raw(T)],[raw(T+1)],[bad]):
            with self.assertRaises(MarketDataError):normalize(rows,T+1000,110)
    def test_closed_revision_detected(self):
        c=CandleCache([S]);c.refresh(Mock(return_value=history(T)),S,clock_ms=lambda:T+1000)
        rows=history(T+STEP,5);rows[-3]=raw(T-STEP,'12')
        c.refresh(Mock(return_value=rows),S,clock_ms=lambda:T+STEP+1000)
        self.assertEqual(c.counts['closed_revisions'],1)
        self.assertEqual(c.closed[S][T-STEP]['close'],'12')
    def test_checkpoint_only_closed_and_roundtrip(self):
        c=CandleCache([S]);c.refresh(Mock(return_value=history(T)),S,clock_ms=lambda:T+1000)
        with tempfile.TemporaryDirectory() as d:
            r=c.checkpoint(Path(d)/'cache.json',T+1000)
            self.assertEqual(r['symbols'],1);self.assertEqual(r['rows'],109)
            self.assertNotIn(T,c.closed[S])
    def test_provisional_never_final_and_refresh(self):
        c=CandleCache([S]);old=c.refresh(Mock(return_value=history(T)),S,clock_ms=lambda:T+1000)
        target=T+STEP;e=RolloverEngine([S],target);e.seed(S,old);e.acks.add(S)
        e.observe(S,raw(T,'11'),target-1000)
        e.observe(S,raw(target,'15'),target+1000)
        self.assertEqual(e.preview_kind[S],'WS_provisional')
        self.assertFalse(e.finals);self.assertFalse(e.target_verified)
        e.pending.clear()
        self.assertFalse(coverage([e],[S],[S],target+1000,target)['rollover_passed'])
        new=c.refresh(Mock(return_value=history(target,5)),S,clock_ms=lambda:target+2000)
        e.verified_snapshot(S,'rollover',target+1000,new,target+2000,audit=True)
        e.pending.clear()
        self.assertEqual(e.preview_kind[S],'REST_closed')
        self.assertEqual(e.finals[S]['source'],'REST_only')
        self.assertTrue(coverage([e],[S],[S],target+2000,target)['rollover_passed'])
    def test_old_ws_tail_rejected(self):
        c=CandleCache([S]);old=c.refresh(Mock(return_value=history(T)),S,clock_ms=lambda:T+1000)
        with self.assertRaises(MarketDataError):
            provisional(old,(raw(T),T+1000),raw(T+STEP),T+STEP+1000)
    def test_disconnect_clears_temporary_state(self):
        e=RolloverEngine([S],T+STEP);e.ws_tail[S]=(raw(T),T+1);e.latest_previews[S]={'rsi':50}
        e.disconnected(T+2)
        self.assertFalse(e.ws_tail);self.assertFalse(e.latest_previews)
    def test_old_queue_work_not_starved(self):
        a=RolloverEngine([S],T+STEP);b=RolloverEngine(['ETH-USDT'],T+STEP)
        a.enqueue(S,'rollover',T);b.enqueue('ETH-USDT','candidate',T+120001)
        e,job=take_work([a,b],T+120002)
        self.assertIs(e,a);self.assertEqual(job[0],S)
