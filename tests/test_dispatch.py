"""P07 offline integration tests: deterministic synchronization, no live requests."""
import threading
import time
import unittest
from datetime import datetime
from unittest.mock import patch, Mock
from contextlib import ExitStack

from test_baseline import s, acknowledge_mock
from scan_engine import scan_pairs
from market_data import MarketDataError


def row(symbol, tf, rsi=50, **kwargs):
    return dict(symbol=symbol, timeframe=tf, rsi=rsi, candle_time=0,
                signal_price=12.34, **kwargs)


class DispatchTests(unittest.TestCase):
    def setUp(self):
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        self.stack.enter_context(patch('requests.sessions.Session.request', side_effect=AssertionError('network disabled')))
        self.stack.enter_context(patch.object(s, 'get_active_usdt_contracts', return_value=['A','B']))
        self.stack.enter_context(patch.object(s, 'get_24h_ticker_map', return_value={'A': {'quoteVolume': 500, 'quoteVolume_close_ms': time.time_ns()//1_000_000}} ))
        self.stack.enter_context(patch.object(s, 'save_state'))
        self.latest = self.stack.enter_context(patch.object(s, 'get_latest_price', side_effect=AssertionError('No extra price request')))
        self.stack.enter_context(patch.object(s, 'MAX_WORKERS', 1))

    def cycle(self, state, scan, send):
        def transport(**kw):
            send(**kw)
            acknowledge_mock(**kw)
        with patch.object(s, 'scan_one_timeframe', side_effect=scan), patch.object(s, 'send_telegram_alert', side_effect=transport):
            return s.scan_cycle(state)

    def test_send_starts_before_scan_finishes(self):
        sent = threading.Event(); observed = []
        def scan(symbol, tf):
            if (symbol, tf) == ('A','1h'):
                return row(symbol, tf, 4)
            observed.append(sent.wait(2))
            return row(symbol, tf)
        r = self.cycle({'zones':{}}, scan, lambda **kw: sent.set())
        self.assertEqual(observed, [True]*3)
        self.assertEqual(r.coverage,100)
        self.assertEqual(r.dispatch_counts, {'sent':1,'neutral':3})

    def test_slow_telegram_does_not_block_remaining_scan(self):
        started = threading.Event(); scan_end = threading.Event(); observed=[]
        def scan(symbol, tf):
            if (symbol, tf) == ('A','1h'):
                return row(symbol, tf,4)
            if (symbol,tf)==('A','1d'):
                observed.append(started.wait(2))
            if (symbol,tf)==('B','1d'):
                scan_end.set()
            return row(symbol,tf)
        def send(**kw):
            started.set(); observed.append(scan_end.wait(2))
        state={'zones':{}}
        r=self.cycle(state,scan,send)
        self.assertEqual(observed,[True,True]); self.assertEqual(r.coverage,100)
        self.assertEqual(state['zones'],{'A|1h':'long'})

    def test_real_send_path_starts_before_last_pair(self):
        first_request=threading.Event(); observed=[]
        def api(method,payload):
            if method=='sendMessage': first_request.set()
            return {'message_id':1}
        def scan(symbol,tf):
            if (symbol,tf)==('A','1h'): return row(symbol,tf,4)
            observed.append(first_request.wait(2)); return row(symbol,tf)
        with patch.object(s,'telegram_api_request',side_effect=api) as mock,patch.object(s,'scan_one_timeframe',side_effect=scan):
            r=s.scan_cycle({'zones':{}})
        self.assertEqual(observed,[True]*3)
        self.assertEqual([c.args[0] for c in mock.call_args_list],['sendMessage','sendMessage','editMessageText','editMessageText'])
        self.assertEqual(r.dispatch_counts['sent'],1)

    def test_snapshot_price_and_detection_time(self):
        detected=datetime(2026,1,1,12,34,56,789000,tzinfo=s.LOCAL_TZ)
        send=Mock()
        def scan(symbol,tf):
            return row(symbol,tf,4 if (symbol,tf)==('A','1h') else 50,
                       detected_at=detected,detected_monotonic=time.monotonic())
        self.cycle({'zones':{}},scan,send)
        self.latest.assert_not_called()
        self.assertEqual(send.call_args.kwargs['price'],12.34)
        self.assertEqual(send.call_args.kwargs['detected_at'],detected)
        self.assertEqual(send.call_args.kwargs['volume_text'],'500 USDT')

    def test_production_scan_attaches_timestamp_and_price(self):
        candles=[{'close':i+1,'time':i,'status':'Live'} for i in range(7)]
        start=datetime.now(s.LOCAL_TZ); mono=time.monotonic()
        with patch.object(s,'get_klines',return_value=candles):
            item=s.scan_one_timeframe('A','1h')
        self.assertEqual(item['signal_price'],7)
        self.assertLessEqual(start,item['detected_at']); self.assertLessEqual(item['detected_at'],datetime.now(s.LOCAL_TZ))
        self.assertLessEqual(mono,item['detected_monotonic'])

    def test_send_failure_does_not_block_later_alert(self):
        state={'zones':{}}; calls=[]
        def send(**kw):
            calls.append(kw['symbol'])
            if kw['symbol']=='A': raise RuntimeError('mock failure')
        r=self.cycle(state,lambda symbol,tf:row(symbol,tf,4 if tf=='1h' else 50),send)
        self.assertEqual(calls,['A','B']); self.assertEqual(state['zones'],{'B|1h':'long'})
        self.assertEqual(r.dispatch_counts,{'send_failed':1,'sent':1,'neutral':2})

    def test_failed_send_retried_next_cycle(self):
        state={'zones':{}}; scan=lambda symbol,tf:row(symbol,tf,4 if (symbol,tf)==('A','1h') else 50)
        r=self.cycle(state,scan,Mock(side_effect=RuntimeError('mock')))
        self.assertEqual(r.dispatch_counts['send_failed'],1); self.assertFalse(state['zones'])
        send=Mock(); r=self.cycle(state,scan,send); send.assert_called_once()
        self.assertEqual(r.dispatch_counts['sent'],1)

    def test_invalid_snapshot_price_not_sent(self):
        state={'zones':{}}; send=Mock()
        def scan(symbol,tf):
            item=row(symbol,tf,4 if (symbol,tf)==('A','1h') else 50); item['signal_price']=None; return item
        r=self.cycle(state,scan,send)
        send.assert_not_called(); self.assertFalse(state['zones']); self.assertEqual(r.dispatch_counts['send_failed'],1)

    def test_callback_once_for_recovered_pair_and_never_for_failure(self):
        calls={}; callback=Mock()
        def scan(symbol,tf):
            calls[symbol]=calls.get(symbol,0)+1
            if symbol=='B' or calls[symbol]==1: raise MarketDataError('gap')
            return row(symbol,tf)
        r=scan_pairs(['A','B'],['1h'],scan,max_workers=1,on_result=callback)
        callback.assert_called_once_with(r.results[('A','1h')]); self.assertEqual(r.recovered,1)

    def test_duplicate_and_rearm_preserve_order_across_cycles(self):
        state={'zones':{}}; send=Mock(); value=[4]
        scan=lambda symbol,tf: row(symbol,tf,value[0] if (symbol,tf)==('A','1h') else 50)
        self.cycle(state,scan,send)
        r=self.cycle(state,scan,send); self.assertEqual(r.dispatch_counts['duplicate_suppressed'],1)
        value[0]=50; r=self.cycle(state,scan,send); self.assertEqual(r.dispatch_counts['rearmed'],1)
        value[0]=99; self.cycle(state,scan,send)
        self.assertEqual(send.call_count,2); self.assertEqual(state['zones'],{'A|1h':'short'})

    def test_state_save_error_reported_and_other_pairs_continue(self):
        state={'zones':{}}; send=Mock()
        # P09 prevents the real network call if persisting its intent fails.
        with patch.object(s,'save_state',side_effect=[OSError('disk')]+[None]*6), patch.object(s,'telegram_api_request',return_value={'message_id':1}) as api, patch.object(s,'scan_one_timeframe',side_effect=lambda symbol,tf:row(symbol,tf,4 if tf=='1h' else 50)):
            r=s.scan_cycle(state)
        self.assertEqual(sum(c.args[0]=='sendMessage' for c in api.call_args_list),2)
        self.assertEqual(r.dispatch_counts['send_failed'],1)
        self.assertEqual(r.dispatch_counts['sent'],1)
        self.assertEqual(state['zones'],{'B|1h':'long'})

if __name__=='__main__': unittest.main()
