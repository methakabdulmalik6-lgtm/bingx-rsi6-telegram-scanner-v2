import json
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import Mock, patch
import requests
from monitoring import SessionMetrics, private_summary
from scan_engine import ScanReport
from manual_publisher import ManualPublisher
from test_baseline import s
from test_manual_publisher import update
from test_message_formatter import FIELDS
from test_bingx_client import response

class MonitoringTests(unittest.TestCase):
    def setUp(self):
        self.m = SessionMetrics()
        p = patch.object(s, '_metrics', self.m); p.start(); self.addCleanup(p.stop)
        p = patch('requests.sessions.Session.request', side_effect=AssertionError('network disabled')); p.start(); self.addCleanup(p.stop)

    def snapshot(self):
        return self.m.snapshot({}, 60)

    def test_no_data_not_full_coverage(self):
        r=self.snapshot(); self.assertIsNone(r['coverage_percent']); self.assertIn('N/A',private_summary(r))

    def test_weighted_coverage_not_average_percent(self):
        r=ScanReport((('A','1h'),('A','1d')),results={('A','1h'):{}}, attempts={('A','1h'):1,('A','1d'):2})
        self.m.cycle(r,1)
        self.m.cycle(ScanReport((('B','1h'),),results={('B','1h'):{}},attempts={('B','1h'):1}),1)
        snap=self.snapshot(); self.assertAlmostEqual(snap['coverage_percent'],200/3)
        self.assertEqual(snap['counts']['1d_expected'],1);self.assertEqual(snap['counts']['1d_validated'],0)
        self.assertEqual(snap['counts']['pair_attempts'],4)

    def test_unattempted_and_dispatch(self):
        r=ScanReport((('A','1h'),('A','1d')),results={('A','1h'):{}},attempts={('A','1h'):1},stop_reason='deadline',dispatch_counts={'sent':1})
        self.m.cycle(r,2); c=self.snapshot()['counts']; self.assertEqual(c['unattempted_pairs'],1); self.assertEqual(c['dispatch_sent'],1);self.assertEqual(c['cycles_incomplete'],1)

    def test_latency_independent_and_missing(self):
        for x in (.5,1.5,None): self.m.acknowledgement('private',x)
        self.m.acknowledgement('VIP',2)
        r=self.snapshot(); p=r['alert_ack_latency']['private'];self.assertEqual((p['samples'],p['mean_seconds'],p['max_seconds'],p['unavailable']),(2,1,1.5,1)); self.assertEqual(r['alert_ack_latency']['VIP']['mean_seconds'],2)
        self.assertEqual(r['counts']['alert_ack_private'],3)

    def test_bad_latency_excluded(self):
        for x in (-1,float('nan'),float('inf'),True):self.m.acknowledgement('VIP',x)
        self.assertEqual(self.snapshot()['alert_ack_latency']['VIP']['unavailable'],4);json.dumps(self.snapshot(),allow_nan=False)

    def test_thread_safe_counters(self):
        def work():
            for _ in range(500):self.m.add('manual_accepted');self.m.acknowledgement('private',1)
        threads=[threading.Thread(target=work) for _ in range(8)]
        for t in threads:t.start()
        for t in threads:t.join()
        r=self.snapshot();self.assertEqual(r['counts']['manual_accepted'],4000);self.assertEqual(r['alert_ack_latency']['private']['samples'],4000)

    def test_api_counters_whitelist(self):
        r=self.m.snapshot({'attempts':5,'retries':2,'code_100410':1,'http_429':1,'secret':'secret'},60)
        self.assertEqual(r['bingx']['attempts'],5);self.assertNotIn('secret',json.dumps(r))

    def test_alert_receipts_and_edit_failure(self):
        with patch.object(s,'telegram_api_request',side_effect=[{'message_id':1},{'message_id':2},RuntimeError('edit'),{}]),patch.object(s,'time') as clock:
            clock.monotonic.side_effect=[100.5,101.0]
            s.send_telegram_alert(**FIELDS,signal_label='unused',detected_monotonic=100)
        r=self.snapshot(); self.assertEqual(r['counts']['alert_edit_failed'],1);self.assertEqual(r['alert_ack_latency']['private']['mean_seconds'],.5);self.assertEqual(r['alert_ack_latency']['VIP']['mean_seconds'],1)

    def test_alert_uncertain_not_acknowledged(self):
        with patch.object(s,'telegram_api_request',side_effect=[requests.ReadTimeout(),{'message_id':2},{}]),self.assertRaises(RuntimeError):
            s.send_telegram_alert(**FIELDS,signal_label='unused',detected_monotonic=None)
        c=self.snapshot()['counts'];self.assertEqual(c['alert_uncertain_private'],1);self.assertEqual(c.get('alert_ack_private',0),0);self.assertEqual(c['alert_ack_VIP'],1)

    def test_private_report_only(self):
        with patch.dict('os.environ',{'PRIVATE_SESSION_REPORT':'1'}),patch.object(s,'telegram_api_request',return_value={'message_id':99}) as api:
            s.publish_session_report(60)
        api.assert_called_once(); self.assertEqual(api.call_args.args[1]['chat_id'],s.TELEGRAM_CHAT_ID);self.assertIn('administrative',api.call_args.args[1]['text'])

    def test_report_disabled(self):
        with patch.dict('os.environ',{'PRIVATE_SESSION_REPORT':'0'}),patch.object(s,'telegram_api_request') as api:s.publish_session_report(60)
        api.assert_not_called()

    def test_report_failure_not_retried(self):
        with patch.dict('os.environ',{'PRIVATE_SESSION_REPORT':'1'}),patch.object(s,'telegram_api_request',side_effect=requests.ReadTimeout()) as api:s.publish_session_report(60)
        api.assert_called_once()

    def test_manual_accepted_dedup_and_confirmed(self):
        with tempfile.TemporaryDirectory() as d:
            p=ManualPublisher(Path(d)/'manual.json',123,'-100456',Mock(return_value={'message_id':99}),s.TelegramRejected,metrics=self.m)
            p.ingest([update(text='private content'),update(uid=2)]);p.run_one();p.ingest([update(uid=3)])
        r=self.snapshot(); self.assertEqual(r['counts']['manual_accepted'],1);self.assertEqual(r['counts']['manual_acknowledged'],1);self.assertNotIn('private content',json.dumps(r));self.assertNotIn('-100456',json.dumps(r))

    def test_manual_uncertain_and_confirmation_failure(self):
        with tempfile.TemporaryDirectory() as d:
            p=ManualPublisher(Path(d)/'manual.json',123,'-100456',Mock(side_effect=[requests.ReadTimeout(),requests.ReadTimeout()]),s.TelegramRejected,metrics=self.m)
            p.ingest([update()]);p.run_one()
        c=self.snapshot()['counts'];self.assertEqual(c['manual_uncertain'],1);self.assertEqual(c['manual_confirmation_failed'],1)

    def test_manual_unauthorized_not_counted(self):
        with tempfile.TemporaryDirectory() as d:
            p=ManualPublisher(Path(d)/'manual.json',123,'-100456',Mock(),s.TelegramRejected,metrics=self.m)
            p.ingest([update(sender=999)]);self.assertFalse(p.run_one())
        self.assertEqual(self.snapshot()['counts'].get('manual_accepted',0),0)

    def test_real_cycle_integration(self):
        from test_dispatch import row
        import time
        with patch.object(s,'get_active_usdt_contracts',return_value=['A']),patch.object(s,'get_24h_ticker_map',return_value={}),patch.object(s,'save_state'),patch.object(s,'scan_one_timeframe',side_effect=lambda symbol,tf:row(symbol,tf,4 if tf=='1h' else 50)),patch.object(s,'telegram_api_request',side_effect=[{'message_id':1},{'message_id':2},{},{}]):
            s.scan_cycle({'zones':{}})
        r=self.snapshot();c=r['counts'];self.assertEqual(r['coverage_percent'],100);self.assertEqual(c['signal_matches'],1);self.assertEqual(c['new_alert_episodes'],1);self.assertEqual(c['dispatch_sent'],1);self.assertEqual(c['alert_ack_private'],1);self.assertEqual(c['alert_ack_VIP'],1)

    def test_receiver_unexpected_exit(self):
        with patch.object(s,'_telegram_stop_event',threading.Event()),patch.object(s,'telegram_receiver',return_value=None):
            t=s.start_telegram_receiver();t.join(2)
        self.assertEqual(self.snapshot()['counts']['receiver_unexpected_exit'],1)

    def test_failed_cycle_separate_from_coverage(self):
        self.m.add('cycle_errors');self.m.add('cycles_started')
        r=self.snapshot();self.assertIsNone(r['coverage_percent']);self.assertEqual(r['counts']['cycle_errors'],1)

    def test_rate_limit_categories(self):
        from bingx_client import BingXClient
        c=BingXClient('https://example.invalid'); sess=Mock();sess.get.return_value=response(429)
        c._attempt(lambda:sess,'/x',{},1);sess.get.return_value=response(code=100410);c._attempt(lambda:sess,'/x',{},1)
        snap=c.snapshot();self.assertEqual((snap['http_429'],snap['code_100410'],snap['rate_limited']),(1,1,2))

if __name__=='__main__':unittest.main()
