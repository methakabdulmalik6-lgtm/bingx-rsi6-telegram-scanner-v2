"""P06 scheduling tests. Synthetic market, mocked transport and Telegram only."""
import threading
import time
import unittest
from collections import Counter
from unittest.mock import patch, Mock

from bingx_client import BingXRequestError
from market_data import MarketDataError
from scan_engine import scan_pairs, next_cycle_delay
from test_baseline import s, acknowledge_mock
from test_bingx_client import response
import test_bingx_client as transport_tests


def item(symbol, tf, rsi=50):
    return dict(symbol=symbol, timeframe=tf, rsi=rsi, candle_time=0, signal_price=10)


def transient():
    return BingXRequestError('network down', retryable=True, systemic=True)


class SchedulerTests(unittest.TestCase):
    def setUp(self):
        p = patch('requests.sessions.Session.request', side_effect=AssertionError('network disabled'))
        p.start(); self.addCleanup(p.stop)

    def test_928_contracts_full_coverage(self):
        symbols = [f'C{i}-USDT' for i in range(928)]
        report = scan_pairs(symbols, ('1h','1d'), item)
        self.assertEqual(len(report.results),1856)
        self.assertEqual(report.coverage,100)
        self.assertEqual(set(report.attempts.values()),{1})
        self.assertFalse(report.missing)
        self.assertEqual(report.first_pass_successes,1856)

    def test_unique_pairs(self):
        r=scan_pairs(['A','A','B'], ['1h','1h','1d'], item)
        self.assertEqual(len(r.results),4)

    def test_retry_only_failed_frame_and_after_first_pass(self):
        calls=[]
        def scan(symbol,tf):
            pair=(symbol,tf); calls.append(pair)
            if pair==('A','1h') and calls.count(pair)==1: raise MarketDataError('gap')
            return item(symbol,tf)
        r=scan_pairs(['A','B'], ['1h','1d'], scan,max_workers=1)
        self.assertEqual(calls,[('A','1h'),('A','1d'),('B','1h'),('B','1d'),('A','1h')])
        self.assertEqual((r.first_pass_successes,r.recovered,r.coverage),(3,1,100))
        self.assertFalse(r.failures)

    def test_retry_exhaustion_counts_pair_once(self):
        def scan(symbol,tf):
            if tf=='1h': raise MarketDataError('gap')
            return item(symbol,tf)
        r=scan_pairs(['A'],['1h','1d'],scan,max_workers=1)
        self.assertEqual(r.coverage,50); self.assertEqual(r.attempts[('A','1h')],2)
        self.assertEqual(r.missing,(('A','1h'),))
        self.assertEqual(r.failures[('A','1h')].reason,'gap')

    def test_short_history_no_rapid_retry(self):
        r=scan_pairs(['A'],['1h'],Mock(side_effect=MarketDataError('A 1h: Not enough candles: 2/7')))
        self.assertEqual(sum(r.attempts.values()),1); self.assertFalse(r.results)
        self.assertEqual(r.next_priority,(('A','1h'),))

    def test_permanent_api_not_retried(self):
        r=scan_pairs(['A'],['1h'],Mock(side_effect=BingXRequestError('HTTP 400')))
        self.assertEqual(sum(r.attempts.values()),1)

    def test_transient_recovery(self):
        scan=Mock(side_effect=[transient(),item('A','1h')])
        r=scan_pairs(['A'],['1h'],scan,max_workers=1)
        self.assertEqual(r.recovered,1); self.assertEqual(r.coverage,100)

    def test_wrong_identity_and_invalid_rsi(self):
        for result in [None,item('B','1h'),item('A','1d'),*[item('A','1h',v) for v in (None,True,float('nan'),float('inf'),-1,101)]]:
            with self.subTest(result=result):
                r=scan_pairs(['A'],['1h'],Mock(return_value=result))
                self.assertFalse(r.results); self.assertEqual(r.coverage,0)

    def test_worker_exception_sanitized_and_isolated(self):
        def scan(symbol,tf):
            if symbol=='A': raise RuntimeError('secret-token')
            return item(symbol,tf)
        r=scan_pairs(['A','B'],['1h'],scan)
        self.assertEqual(r.coverage,50); self.assertNotIn('secret-token',r.failures[('A','1h')].reason)

    def test_outage_circuit_stops_new_pairs(self):
        r=scan_pairs(list('ABCDEFGHIJ'),['1h'],Mock(side_effect=transient()),max_workers=1)
        self.assertEqual(r.stop_reason,'systemic_failures')
        self.assertEqual(len(r.attempts),4); self.assertEqual(len(r.unattempted),6)
        self.assertEqual(len(r.missing),10)
        self.assertEqual(r.next_priority[0],('E','1h'))

    def test_success_resets_systemic_streak(self):
        def scan(symbol,tf):
            if symbol in 'ABDE': raise transient()
            return item(symbol,tf)
        r=scan_pairs(list('ABCDEF'),['1h'],scan,max_workers=1,systemic_limit=3)
        # All six first-pass pairs attempted, circuit can trip in retry pass.
        self.assertEqual(len(r.attempts),6); self.assertEqual(r.first_pass_successes,2)

    def test_shared_cooldown_before_scheduling(self):
        scan=Mock(); r=scan_pairs(['A','B'],['1h','1d'],scan,cooldown_remaining=lambda:120)
        scan.assert_not_called(); self.assertEqual(r.stop_reason,'shared_cooldown')
        self.assertEqual(len(r.unattempted),4)

    def test_explicit_deferred_stops(self):
        scan=Mock(side_effect=BingXRequestError('cooldown',retryable=True,systemic=True,deferred=True))
        r=scan_pairs(list('ABCDE'),['1h'],scan,max_workers=1)
        self.assertEqual(scan.call_count,1); self.assertEqual(r.stop_reason,'shared_cooldown')

    def test_deadline_before_scheduling(self):
        scan=Mock(); r=scan_pairs(['A'],['1h'],scan,deadline=5,clock=lambda:5)
        scan.assert_not_called(); self.assertEqual(r.stop_reason,'deadline')

    def test_deadline_mid_cycle(self):
        now=[0]
        def scan(symbol,tf):
            now[0]=10; return item(symbol,tf)
        r=scan_pairs(['A','B'],['1h'],scan,max_workers=1,deadline=5,clock=lambda:now[0])
        self.assertEqual(r.stop_reason,'deadline'); self.assertEqual(r.unattempted,(('B','1h'),))
        self.assertEqual(r.elapsed_seconds,10)

    def test_priority_filters_delisted_and_deduplicates(self):
        calls=[]
        def scan(symbol,tf): calls.append((symbol,tf)); return item(symbol,tf)
        r=scan_pairs(['A','B','C'],['1h'],scan,max_workers=1,priority=[('B','1h'),('D','1h'),('B','1h')])
        self.assertEqual(calls,[('B','1h'),('A','1h'),('C','1h')]); self.assertEqual(r.coverage,100)

    def test_priority_rotates_during_persistent_outage(self):
        symbols=list('ABCDEFGH')
        r=scan_pairs(symbols,['1h'],Mock(side_effect=transient()),max_workers=1)
        r2=scan_pairs(symbols,['1h'],Mock(side_effect=transient()),max_workers=1,priority=r.next_priority)
        self.assertEqual(set(r.attempts)|set(r2.attempts),{(x,'1h') for x in symbols})

    def test_bounded_concurrency_and_outage_overshoot(self):
        lock=threading.Lock(); active=0; peak=0
        def scan(symbol,tf):
            nonlocal active,peak
            with lock: active+=1;peak=max(peak,active)
            time.sleep(.005)
            with lock: active-=1
            raise transient()
        r=scan_pairs([str(i) for i in range(100)],['1h'],scan,max_workers=4,systemic_limit=4)
        self.assertLessEqual(peak,4); self.assertLessEqual(len(r.attempts),7)
        self.assertEqual(r.stop_reason,'systemic_failures')

    def test_empty_universe_not_claimed_full(self):
        r=scan_pairs([],['1h'],item); self.assertEqual(r.coverage,0)

    def test_backoff(self):
        self.assertEqual([next_cycle_delay(1,i,0,999) for i in range(7)],[1,30,60,120,240,300,300])
        self.assertEqual(next_cycle_delay(1,1,120,999),120)
        self.assertEqual(next_cycle_delay(1,3,120,12),12)
        self.assertEqual(next_cycle_delay(1,1,0,-1),0)

    def test_integration_recovered_pair_alerted_once_and_missing_state_preserved(self):
        state={'zones':{'B|1d':'long'}}; calls=Counter()
        def scan(symbol,tf):
            calls[(symbol,tf)]+=1
            if (symbol,tf)==('A','1h') and calls[(symbol,tf)]==1: raise MarketDataError('gap')
            if (symbol,tf)==('B','1d'): raise MarketDataError('gap')
            return item(symbol,tf,4 if (symbol,tf)==('A','1h') else 50)
        with patch.object(s,'get_active_usdt_contracts',return_value=['A','B']),patch.object(s,'get_24h_ticker_map',return_value={}),patch.object(s,'scan_one_timeframe',side_effect=scan),patch.object(s,'get_latest_price',return_value=10),patch.object(s,'send_telegram_alert',side_effect=acknowledge_mock) as send,patch.object(s,'save_state'):
            r=s.scan_cycle(state)
        self.assertEqual(r.coverage,75); self.assertEqual(r.recovered,1)
        self.assertEqual(send.call_count,1); self.assertEqual(state['zones'],{'B|1d':'long','A|1h':'long'})

    def test_real_client_classifies_retry_exhaustion_and_denial(self):
        clock=transport_tests.FakeTime()
        c=transport_tests.BingXClient('https://example.invalid',clock=clock.clock,sleep=clock.sleep)
        session=Mock(); session.get.return_value=response(503)
        with self.assertRaises(BingXRequestError) as e: c.get(lambda:session,'/test')
        self.assertTrue(e.exception.retryable); self.assertTrue(e.exception.systemic)
        session.get.return_value=response(403)
        with self.assertRaises(BingXRequestError) as e: c.get(lambda:session,'/test')
        self.assertFalse(e.exception.retryable); self.assertTrue(e.exception.systemic)

if __name__=='__main__': unittest.main()
