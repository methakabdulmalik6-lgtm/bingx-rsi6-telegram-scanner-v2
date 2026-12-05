"""P15 cross-component tests; all network transport is simulated."""
import tempfile
import threading
import time
import unittest
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path
from unittest.mock import patch, Mock

import requests
from test_baseline import s
from test_dispatch import row
from test_manual_publisher import update
from bingx_client import BingXClient
from market_data import INTERVAL_MS
from monitoring import SessionMetrics
from manual_publisher import ManualPublisher
from session_state import initialize, seal, restore


def candles(tf, mode='flat'):
    step = INTERVAL_MS[tf]
    last = time.time_ns() // 1_000_000 // step * step
    values = list(range(100, 0, -1)) if mode == 'long' else list(range(1, 101)) if mode == 'short' else [10]*100
    return [dict(time=last-(99-i)*step, open=str(p), high=str(p), low=str(p), close=str(p), volume='1') for i,p in enumerate(values)]


class SystemTests(unittest.TestCase):
    def setUp(self):
        self.stack = ExitStack(); self.addCleanup(self.stack.close)
        self.stack.enter_context(patch('requests.sessions.Session.request', side_effect=AssertionError('Network forbidden')))
        self.stack.enter_context(patch.object(s, '_session_stop_event', threading.Event()))
        self.stack.enter_context(patch.object(s, '_telegram_stop_event', threading.Event()))
        self.stack.enter_context(patch.object(s, '_session_deadline', None))
        self.stack.enter_context(patch.object(s, '_metrics', SessionMetrics()))
        self.root = Path(self.stack.enter_context(tempfile.TemporaryDirectory()))
        self.stack.enter_context(patch.object(s, 'STATE_FILE', self.root/'alert_state.json'))
        self.stack.enter_context(patch.object(s, 'MANUAL_STATE_FILE', self.root/'manual_state.json'))
        initialize(self.root,123,'-100456')
        self.client = BingXClient('https://example.invalid'); self.client.BASE_INTERVAL = 0; self.client.interval = 0
        self.stack.enter_context(patch.object(s, '_bingx_client', self.client))
        self.counts = Counter(); self.mode = {}; self.symbols = ['A-USDT','B-USDT']; self.sent=[]; self.edits=[]; self.copy=[]; self.reject_vip=False
        self.stack.enter_context(patch.object(s, 'get_session', return_value=Mock(get=self.market)))
        self.stack.enter_context(patch.object(s, '_telegram_post', side_effect=self.telegram))

    def market(self,url,params,**kw):
        if url.endswith('/contracts'):
            data=[dict(symbol=x,currency='USDT',status=1) for x in self.symbols]
        elif url.endswith('/tradingSchedule'):
            data=[dict(symbol='NCSSTOCK-USDT',contractType='nonCryptoStock',marketStatus='open')]
        elif url.endswith('/ticker'):
            data=[dict(symbol=x,quoteVolume='500',closeTime=time.time_ns()//1_000_000) for x in self.symbols]
        else:
            pair=(params['symbol'],params['interval']); self.counts[pair]+=1
            mode=self.mode.get(pair,'flat')
            data=candles(pair[1],mode)
            if mode=='gap': del data[50]
        return Mock(status_code=200,headers={},json=Mock(return_value={'code':0,'data':data}))

    def telegram(self,url,payload,timeout):
        method=url.rsplit('/',1)[-1]
        if method=='sendMessage':
            if self.reject_vip and str(payload['chat_id'])=='-100456':
                return Mock(status_code=400,json=Mock(return_value={'ok':False,'error_code':400}))
            self.sent.append(payload.copy()); result={'message_id':len(self.sent)}
        elif method=='editMessageText': self.edits.append(payload.copy()); result={}
        elif method=='copyMessage': self.copy.append(payload.copy()); result={'message_id':1001}
        else: raise AssertionError(method)
        return Mock(status_code=200,json=Mock(return_value={'ok':True,'result':result}))

    def test_end_to_end_real_validation_rsi_delivery_restore_rearm(self):
        self.mode[('A-USDT','1h')]='long'; self.mode[('B-USDT','1h')]='short'
        r=s.scan_cycle(s.load_state()); self.assertEqual(r.coverage,100); self.assertEqual(r.dispatch_counts['sent'],2)
        self.assertEqual(len(self.sent),4); self.assertEqual(len(self.edits),4)
        self.assertTrue(any('LONG 🟢0.00' in x['text'] for x in self.sent)); self.assertTrue(any('SHORT 🔴100.00' in x['text'] for x in self.sent))
        r=s.scan_cycle(s.load_state()); self.assertEqual(r.dispatch_counts['duplicate_suppressed'],2); self.assertEqual(len(self.sent),4)
        self.mode.clear(); s.scan_cycle(s.load_state()); self.assertFalse(s.load_state()['zones'])
        self.mode[('A-USDT','1h')]='long'; s.scan_cycle(s.load_state()); self.assertEqual(len(self.sent),6)

    def test_partial_delivery_cross_session_and_manual_dedup(self):
        self.mode[('A-USDT','1h')]='long'; self.reject_vip=True
        s.scan_cycle(s.load_state()); self.assertEqual(len(self.sent),1)
        p=ManualPublisher(s.MANUAL_STATE_FILE,123,'-100456',s.telegram_api_request,s.TelegramRejected)
        p.ingest([update()]); p.run_one(); self.assertEqual(len(self.copy),1)
        key=bytes(range(32)); blob=seal(self.root,key,'test/repo',123)
        dst=self.root/'next';dst.mkdir();restore(dst,blob,key,'test/repo',123)
        self.reject_vip=False
        with patch.object(s,'STATE_FILE',dst/'alert_state.json'),patch.object(s,'MANUAL_STATE_FILE',dst/'manual_state.json'):
            r=s.scan_cycle(s.load_state()); self.assertEqual(r.dispatch_counts['sent'],1)
            p=ManualPublisher(s.MANUAL_STATE_FILE,123,'-100456',s.telegram_api_request,s.TelegramRejected)
            p.ingest([update(uid=2)]); self.assertFalse(p.run_one())
        alerts=[m for m in self.sent if 'Coin:' in m['text']]
        self.assertEqual([str(m['chat_id']) for m in alerts],['123','-100456']); self.assertEqual(len(self.copy),1)

    def test_bad_market_data_not_rearmed_and_retry_only_bad_pair(self):
        self.mode[('A-USDT','1h')]='long';s.scan_cycle(s.load_state()); self.counts.clear()
        self.mode[('A-USDT','1h')]='gap';r=s.scan_cycle(s.load_state())
        self.assertEqual(r.coverage,50);self.assertEqual(self.counts[('A-USDT','1h')],2)
        self.assertEqual(s.load_state()['zones']['A-USDT|1h'],'long');self.assertEqual(len(self.sent),2)
        self.assertEqual(r.next_priority,(('A-USDT','1h'),))

    def test_telegram_uncertain_not_repeated_after_reopen(self):
        self.mode[('A-USDT','1h')]='long'
        real=self.telegram
        def fault(url,payload,timeout):
            if url.endswith('/sendMessage') and str(payload['chat_id'])=='123': raise requests.ReadTimeout()
            return real(url,payload,timeout)
        with patch.object(s,'_telegram_post',side_effect=fault) as transport:
            s.scan_cycle(s.load_state());before=transport.call_count;s.scan_cycle(s.load_state());self.assertEqual(transport.call_count,before)
        self.assertEqual(s.load_state()['deliveries']['A-USDT|1h']['destinations']['123']['status'],'uncertain')

    def test_shutdown_after_first_ack_preserves_second_pending(self):
        self.mode[('A-USDT','1h')]='long'; real=self.telegram
        def stop(url,payload,timeout):
            reply=real(url,payload,timeout)
            if url.endswith('/sendMessage'): s._session_stop_event.set()
            return reply
        with patch.object(s,'_telegram_post',side_effect=stop): s.scan_cycle(s.load_state())
        self.assertEqual(len(self.sent),1);self.assertEqual(len(self.edits),0)
        record=s.load_state()['deliveries']['A-USDT|1h']['destinations']
        self.assertEqual(record['123']['status'],'acknowledged');self.assertEqual(record['-100456']['status'],'pending')
        s._session_stop_event.clear();s.scan_cycle(s.load_state());self.assertEqual(len(self.sent),2)

    def test_shutdown_queued_dispatch_deferred_and_prioritized(self):
        first=threading.Event(); last=threading.Event()
        def scan(sym,tf):
            if (sym,tf)==('A-USDT','1h'): return row(sym,tf,4)
            self.assertTrue(first.wait(3))
            if (sym,tf)==('B-USDT','1h'): last.set()
            return row(sym,tf,4)
        def dispatch(*args):
            first.set();self.assertTrue(last.wait(3));s._session_stop_event.set();return 'sent'
        with patch.object(s,'MAX_WORKERS',1),patch.object(s,'scan_one_timeframe',side_effect=scan),patch.object(s,'process_scan_result',side_effect=dispatch) as worker:
            r=s.scan_cycle(s.load_state())
        self.assertEqual(worker.call_count,1);self.assertEqual(r.dispatch_counts['shutdown_deferred'],1)
        self.assertEqual(len(r.next_priority),1); self.assertEqual(len(s.load_state()['scan_priority']),1)
        self.assertEqual(s._metrics.snapshot({},1)['counts']['dispatch_deferred_pairs'],1)

    def test_concurrent_manual_and_signal_delivery(self):
        self.mode[('A-USDT','1h')]='long'
        p=ManualPublisher(s.MANUAL_STATE_FILE,123,'-100456',s.telegram_api_request,s.TelegramRejected)
        p.ingest([update()]); barrier=threading.Barrier(2)
        def manual(): barrier.wait(3);return p.run_one()
        def automatic(): barrier.wait(3);return s.scan_cycle(s.load_state())
        with ThreadPoolExecutor(2) as pool:
            m=pool.submit(manual);a=pool.submit(automatic);self.assertTrue(m.result(5));self.assertEqual(a.result(5).dispatch_counts['sent'],1)
        self.assertEqual(len(self.copy),1);self.assertEqual(len(s.load_state()['zones']),1)

    def test_bingx_outage_then_resume_prioritized(self):
        self.symbols=[f'TEST{i:02d}-USDT' for i in range(10)]
        self.client.MAX_ATTEMPTS=1
        real=self.market
        def outage(url,params,**kw):
            if url.endswith('/klines'):
                return Mock(status_code=503,headers={})
            return real(url,params,**kw)
        with patch.object(s,'MAX_WORKERS',1),patch.object(s,'get_session',return_value=Mock(get=outage)):
            r=s.scan_cycle(s.load_state())
        self.assertEqual(r.stop_reason,'systemic_failures');self.assertEqual(len(r.attempts),4)
        self.assertEqual(len(r.unattempted),6);self.assertEqual(r.coverage,0)
        state=s.load_state();priority=tuple(map(tuple,state['scan_priority']))
        self.assertEqual(priority,r.next_priority);self.assertFalse(self.sent)
        with patch.object(s,'MAX_WORKERS',1):
            recovered=s.scan_cycle(state,priority=priority)
        self.assertEqual(recovered.coverage,100);self.assertEqual(next(iter(self.counts)),priority[0])

    def test_large_dispatch_backlog_does_not_send_after_shutdown(self):
        self.symbols=[f'TEST{i:03d}-USDT' for i in range(100)]
        started=threading.Event();last=threading.Event()
        def scan(sym,tf):
            if (sym,tf)!=('TEST000-USDT','1h'): self.assertTrue(started.wait(3))
            if (sym,tf)==('TEST099-USDT','1h'): last.set()
            return row(sym,tf,4)
        def dispatch(*args):
            started.set();self.assertTrue(last.wait(5));s._session_stop_event.set();return 'sent'
        with patch.object(s,'MAX_WORKERS',1),patch.object(s,'scan_one_timeframe',side_effect=scan),patch.object(s,'process_scan_result',side_effect=dispatch) as worker:
            r=s.scan_cycle(s.load_state())
        self.assertEqual(worker.call_count,1);self.assertEqual(r.dispatch_counts['shutdown_deferred'],99)
        self.assertEqual(len(r.next_priority),99);self.assertEqual(len(s.load_state()['scan_priority']),99)

    def test_repeated_cycles_no_duplicate_alerts(self):
        self.mode[('A-USDT','1h')]='long'
        for _ in range(12):
            r=s.scan_cycle(s.load_state());self.assertEqual(r.coverage,100)
        self.assertEqual(len(self.sent),2);self.assertEqual(s._metrics.snapshot({},1)['counts']['dispatch_duplicate_suppressed'],11)

    def test_stress_1200_contracts_1200_pairs(self):
        self.symbols=[f'TEST{i:04d}-USDT' for i in range(1200)]
        r=s.scan_cycle(s.load_state())
        self.assertEqual(len(r.expected),1200);self.assertEqual(r.coverage,100)
        self.assertEqual(r.dispatch_counts,{'neutral':1200});self.assertEqual(sum(self.counts.values()),1200)
        self.assertFalse(self.sent);self.assertEqual(self.client.snapshot()['attempts'],1203)

if __name__=='__main__': unittest.main()
