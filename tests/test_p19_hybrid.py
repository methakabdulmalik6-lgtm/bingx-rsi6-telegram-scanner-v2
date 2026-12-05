"""P19 deterministic tests, all market data synthetic, no network."""
import threading
import unittest
from unittest.mock import Mock
from tools.p19_hybrid import (Engine, direction, preliminary, final_observation,
                              rest_snapshot, receiver, STEP, LIMIT, MIN_RECHECK_MS)
from market_data import MarketDataError
from rsi_engine import calculate_rsi

T=1700000000000
S='BTC-USDT'
def raw(t,close='10',op='10'):
    return dict(time=t,open=op,high='20',low='1',close=close,volume='100')
def snapshot(status='Live'):
    rows=[dict(raw(T-i*STEP),close_decimal='10',status='Closed') for i in reversed(range(LIMIT))]
    rows[-1]['status']=status
    return dict(rows=rows,observed_ms=T+1,requested_ms=T,rsi=50,recovery=[])

class HybridV2Tests(unittest.TestCase):
    def test_ping_and_pong_are_atomic_for_gate_snapshots(self):
        engine=Engine([S])
        stop=threading.Event()
        pong_started=threading.Event()
        finish_pong=threading.Event()

        class Socket:
            def settimeout(self,value):
                pass
            def recv(self):
                return 'Ping'
            def send(self,value):
                if value=='Pong':
                    pong_started.set()
                    if not finish_pong.wait(5):
                        raise RuntimeError('Pong test timed out')
                    stop.set()
            def close(self,timeout):
                pass

        worker=threading.Thread(target=receiver,args=(engine,stop),
                                kwargs={'connect':lambda:Socket()})
        worker.start()
        try:
            self.assertTrue(pong_started.wait(3))
            acquired=engine.lock.acquire(blocking=False)
            if acquired:
                engine.lock.release()
            self.assertFalse(acquired, 'heartbeat counters exposed an intermediate state')
        finally:
            finish_pong.set()
            worker.join(5)
        self.assertFalse(worker.is_alive())
        self.assertEqual(engine.counts['ping'],1)
        self.assertEqual(engine.counts['pong'],1)

    def test_failed_pong_stays_visible_as_transport_error(self):
        engine=Engine([S])
        stop=threading.Event()

        class Socket:
            def settimeout(self,value):
                pass
            def recv(self):
                return 'Ping'
            def send(self,value):
                if value=='Pong':
                    stop.set()
                    raise OSError('Pong send failed')
            def close(self,timeout):
                pass

        receiver(engine,stop,connect=lambda:Socket())
        self.assertEqual(engine.counts['ping'],1)
        self.assertEqual(engine.counts['pong'],0)
        self.assertEqual(engine.errors['frame: Pong send failed'],1)

    def test_exact_thresholds(self):
        self.assertEqual([direction(x) for x in (5,5.0001,97.9999,98)],['long',None,None,'short'])
    def test_open_mismatch_not_final_source(self):
        e=Engine([S]);e.seed(S,snapshot())
        e.observe(S,raw(T,'15','11'),T+2)
        self.assertEqual(e.latest_previews[S]['rsi'],100)
        self.assertIn(S,e.mismatches)
        self.assertEqual(e.pending[S][0],'candidate')
        self.assertFalse(e.finals)
    def test_rest_only_final_neutral_despite_preview(self):
        e=Engine([S]);e.seed(S,snapshot());e.observe(S,raw(T,'15'),T+2)
        e.confirm(S,'candidate',T+2,snapshot(),T+3)
        self.assertEqual(e.finals[S]['source'],'REST_only')
        self.assertIsNone(e.finals[S]['direction'])
    def test_closed_history_and_rollover(self):
        self.assertEqual(preliminary(snapshot('Closed'),raw(T+STEP,'15'),T+STEP+1),100)
        with self.assertRaises(MarketDataError):preliminary(snapshot(),raw(T+STEP),T+STEP+1)
    def test_stale_final(self):
        with self.assertRaises(MarketDataError):final_observation(snapshot(),T+STEP)
        with self.assertRaises(MarketDataError):final_observation(snapshot('Closed'),T+2)
    def test_queue_bounded_and_priority(self):
        e=Engine([S,'ETH-USDT'])
        for _ in range(100):e.enqueue(S,'audit',T);e.enqueue(S,'candidate',T+1)
        e.enqueue('ETH-USDT','reconnect',T)
        self.assertEqual(len(e.pending),2)
        self.assertEqual(e.pop(T+2),(S,'candidate',T+1))
        with self.assertRaises(ValueError):e.enqueue('XAU-USDT','audit',T)
    def test_missing_seed_and_regression_isolated(self):
        e=Engine([S,'ETH-USDT']);e.observe(S,raw(T),T+1)
        self.assertEqual(e.pending[S][0],'no_seed')
        e.seed('ETH-USDT',snapshot())
        e.observe('ETH-USDT',raw(T),T+2)
        x=raw(T);x['volume']='99'
        e.observe('ETH-USDT',x,T+3)
        self.assertEqual(e.pending['ETH-USDT'][0],'regression')
        self.assertEqual(e.counts['ws_regressions'],1)
    def test_reconnect_invalidates_stream(self):
        e=Engine([S]);e.active=True;e.acks.add(S);e.observe(S,raw(T),T+1)
        e.disconnected(T+2)
        self.assertFalse(e.active);self.assertFalse(e.acks);self.assertFalse(e.last)
        self.assertEqual(e.pending[S][0],'reconnect')
    def test_rest_snapshot_exact_math(self):
        values=[raw(T-i*STEP) for i in reversed(range(LIMIT))]
        values[-1]=raw(T,'15')
        get=Mock(return_value=values)
        result=rest_snapshot(get,S,clock_ms=lambda:T+1)
        self.assertEqual(result['rsi'],calculate_rsi(['10']*99+['15']))
        get.assert_called_once()
    def test_short_history_no_fabrication(self):
        get=Mock(return_value=[raw(T)])
        with self.assertRaisesRegex(MarketDataError,'Not enough candles'):
            rest_snapshot(get,S,clock_ms=lambda:T+1)
    def test_recheck_throttle(self):
        e=Engine([S]);e.seed(S,snapshot());e.enqueue(S,'candidate',T+2)
        self.assertIsNone(e.pop(T+3))
        self.assertIsNotNone(e.pop(T+1+MIN_RECHECK_MS))

    def test_no_startup_rest_burst(self):
        e=Engine([S]);e.seed(S,snapshot())
        e.maintenance(T+100000)
        self.assertFalse(e.pending)
        e.subscribed_ms[S]=T
        e.maintenance(T+30000)
        self.assertFalse(e.pending)
    def test_failed_history_backoff(self):
        e=Engine([S]);e.fail_seed(S,MarketDataError('Not enough candles'),T)
        e.enqueue(S,'no_seed',T+1)
        self.assertIsNone(e.pop(T+60000))
        self.assertIsNotNone(e.pop(T+300000))
    def test_regression_cannot_refresh_stream(self):
        e=Engine([S]);e.seed(S,snapshot());e.observe(S,raw(T),T+1)
        row=raw(T);row['volume']='99';e.observe(S,row,T+2)
        self.assertEqual(e.last[S][1],T+1)
