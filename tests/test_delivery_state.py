"""P09 offline delivery and state-transition tests using real dispatch logic."""
import json
import tempfile
import time
import unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import Mock, patch
import requests
from test_baseline import s

PRIVATE = '123'
CHANNEL = '-100456'
KEY = 'BTC-USDT|1h'


def item(rsi=4.82, tf='1h', symbol='BTC-USDT', price=123.45):
    return dict(symbol=symbol, timeframe=tf, rsi=rsi, signal_price=price,
                candle_time=1796392800000, candle_status='Live',
                detected_at=datetime.now(s.LOCAL_TZ), detected_monotonic=time.monotonic())


class DeliveryStateTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(); self.addCleanup(tmp.cleanup)
        for p in (patch.object(s, 'STATE_FILE', Path(tmp.name)/'alert_state.json'),
                  patch('requests.sessions.Session.request', side_effect=AssertionError('network disabled'))):
            p.start(); self.addCleanup(p.stop)
        self.state = {'zones': {}}

    def dispatch(self, row=None, *, responses=()):
        responses = iter(responses)
        def api(method, payload):
            if method == 'sendMessage':
                v = next(responses)
                if isinstance(v, Exception): raise v
                return {'message_id':v}
            if method == 'editMessageText': return {}
            raise AssertionError(method)
        with patch.object(s, 'telegram_api_request', side_effect=api) as mock:
            outcome = s.process_scan_result(self.state, row or item(), {})
        sends = [c.args[1] for c in mock.call_args_list if c.args[0]=='sendMessage']
        return outcome, sends, mock

    def test_private_success_channel_rejected_retry_only_channel(self):
        out, sends, _ = self.dispatch(responses=[101,s.TelegramRejected(403)])
        self.assertEqual(out,'partial_delivery')
        self.assertEqual([p['chat_id'] for p in sends],[PRIVATE,CHANNEL])
        self.assertEqual(self.state['deliveries'][KEY]['destinations'][PRIVATE],{'status':'acknowledged','message_id':101})
        out, sends, _ = self.dispatch(item(price=999),responses=[102])
        self.assertEqual(out,'sent'); self.assertEqual([p['chat_id'] for p in sends],[CHANNEL])
        self.assertIn('123.45 USDT',sends[0]['text']); self.assertNotIn('999.00',sends[0]['text'])
        self.assertEqual(self.state['zones'],{KEY:'long'}); self.assertFalse(self.state['deliveries'])

    def test_channel_success_private_rejected_retry_only_private(self):
        self.dispatch(responses=[s.TelegramRejected(400),2])
        out,sends,_ = self.dispatch(responses=[3]); self.assertEqual(out,'sent')
        self.assertEqual([p['chat_id'] for p in sends],[PRIVATE])

    def test_both_rejected_retry_both(self):
        out,_,_ = self.dispatch(responses=[s.TelegramRejected(403),s.TelegramRejected(403)])
        self.assertEqual(out,'send_failed'); self.assertFalse(self.state['zones'])
        out,sends,_ = self.dispatch(responses=[1,2]); self.assertEqual(out,'sent'); self.assertEqual(len(sends),2)

    def test_both_acknowledged_suppressed(self):
        self.dispatch(responses=[1,2]); out,sends,_ = self.dispatch(item(rsi=2))
        self.assertEqual((out,sends),('duplicate_suppressed',[]))

    def test_read_timeout_is_uncertain_not_retried(self):
        self.dispatch(responses=[requests.ReadTimeout('lost response'),2])
        out,sends,_ = self.dispatch(); self.assertEqual((out,sends),('delivery_uncertain',[]))
        self.assertEqual(self.state['deliveries'][KEY]['destinations'][PRIVATE]['status'],'uncertain')

    def test_uncertain_does_not_prevent_confirmed_failure_retry(self):
        self.dispatch(responses=[requests.ReadTimeout(),s.TelegramRejected(403)])
        out,sends,_ = self.dispatch(responses=[3]); self.assertEqual(out,'partial_delivery')
        self.assertEqual([p['chat_id'] for p in sends],[CHANNEL])
        self.assertEqual(self.dispatch()[0],'delivery_uncertain')

    def test_connect_timeout_can_retry(self):
        self.dispatch(responses=[requests.ConnectTimeout(),2]); out,sends,_ = self.dispatch(responses=[3])
        self.assertEqual(out,'sent'); self.assertEqual([p['chat_id'] for p in sends],[PRIVATE])

    def test_neutral_rearms_partial_without_stale_send(self):
        self.dispatch(responses=[1,s.TelegramRejected(403)])
        self.assertEqual(self.dispatch(item(50))[0],'rearmed'); self.assertFalse(self.state['deliveries'])
        out,sends,_ = self.dispatch(responses=[2,3]); self.assertEqual(out,'sent'); self.assertEqual(len(sends),2)

    def test_opposite_zone_is_new_episode(self):
        self.dispatch(responses=[1,s.TelegramRejected(403)])
        out,sends,_ = self.dispatch(item(99),responses=[2,3]); self.assertEqual(out,'sent')
        self.assertEqual(len(sends),2); self.assertTrue(all('SHORT 🔴99.00' in p['text'] for p in sends))

    def test_opposite_failed_then_return_does_not_suppress_new_episode(self):
        self.dispatch(responses=[1,2]); self.dispatch(item(99),responses=[s.TelegramRejected(403),s.TelegramRejected(403)])
        out,sends,_ = self.dispatch(responses=[3,4]); self.assertEqual(out,'sent'); self.assertEqual(len(sends),2)

    def test_hourly_symbols_independent_and_daily_disabled(self):
        self.dispatch(responses=[1,s.TelegramRejected(403)])
        self.state['zones']['BTC-USDT|1d']='long'
        out,sends,mock = self.dispatch(item(tf='1d'))
        self.assertEqual((out,sends),('out_of_scope',[])); mock.assert_not_called()
        out,sends,_ = self.dispatch(item(symbol='ETH-USDT'),responses=[2,3])
        self.assertEqual(out,'sent'); self.assertEqual(len(sends),2)
        self.assertIn(KEY,self.state['deliveries'])
        self.assertEqual(self.state['zones'],{'BTC-USDT|1d':'long','ETH-USDT|1h':'long'})

    def test_restart_keeps_receipt_and_original_snapshot(self):
        self.dispatch(responses=[1,s.TelegramRejected(403)])
        self.state=s.load_state(); self.state['deliveries'][KEY]['session']='previous-runner'
        out,sends,mock=self.dispatch(responses=[2]); self.assertEqual(out,'sent')
        self.assertEqual([p['chat_id'] for p in sends],[CHANNEL]); self.assertEqual(mock.call_count,2) # confirmed timestamp, delay N/A
        self.assertIn('Total Delay: N/A',mock.call_args_list[-1].args[1]['text'])

    def test_restored_in_flight_blocked(self):
        self.dispatch(responses=[1,s.TelegramRejected(403)])
        self.state['deliveries'][KEY]['destinations'][CHANNEL]={'status':'in_flight'}
        s.save_state(self.state); self.state=s.load_state()
        self.assertEqual(self.dispatch()[0],'delivery_uncertain')

    def test_persist_intent_before_network_and_ack_before_next_send(self):
        def api(method,payload):
            saved=json.loads(s.STATE_FILE.read_text())['deliveries'][KEY]['destinations']
            if method=='sendMessage':
                self.assertEqual(saved[payload['chat_id']]['status'],'in_flight')
                if payload['chat_id']==CHANNEL: self.assertEqual(saved[PRIVATE]['message_id'],1)
                return {'message_id':1 if payload['chat_id']==PRIVATE else 2}
            self.assertEqual(saved[payload['chat_id']]['status'],'acknowledged'); return {}
        with patch.object(s,'telegram_api_request',side_effect=api):
            self.assertEqual(s.process_scan_result(self.state,item(),{}),'sent')

    def test_disk_failure_before_intent_no_send(self):
        with patch.object(s,'save_state',side_effect=OSError('disk')),patch.object(s,'telegram_api_request') as api:
            self.assertEqual(s.process_scan_result(self.state,item(),{}),'send_failed'); api.assert_not_called()
        self.assertEqual(self.dispatch(responses=[1,2])[0],'sent')

    def test_disk_failure_after_ack_does_not_duplicate_in_memory(self):
        real_save=s.save_state; count=0
        def save(st):
            nonlocal count
            count+=1
            if count==2: raise OSError('disk')
            real_save(st)
        with patch.object(s,'save_state',side_effect=save):
            out,sends,_=self.dispatch(responses=[1]); self.assertEqual(out,'partial_delivery'); self.assertEqual(len(sends),1)
        out,sends,_=self.dispatch(responses=[2]); self.assertEqual(out,'sent'); self.assertEqual([p['chat_id'] for p in sends],[CHANNEL])

    def test_rate_limit_defers_only_that_destination(self):
        self.dispatch(responses=[1,s.TelegramRejected(429,60)])
        self.assertEqual(self.dispatch()[0],'retry_deferred')
        self.state['deliveries'][KEY]['destinations'][CHANNEL]['retry_not_before']=time.time()-1
        self.assertEqual(self.dispatch(responses=[2])[0],'sent')

    def test_legacy_zones_compatible(self):
        s.save_state({'zones':{KEY:'long'}}); self.state=s.load_state()
        self.assertEqual(self.dispatch()[0],'duplicate_suppressed')

    def test_corrupted_state_fails_closed(self):
        for raw in ('{',json.dumps({'zones':{},'deliveries':{'bad':{}}})):
            s.STATE_FILE.write_text(raw)
            with self.assertRaises((ValueError, KeyError)): s.load_state()

    def test_duplicate_chat_id_sends_once(self):
        with patch.object(s,'TELEGRAM_CHANNEL_ID',PRIVATE):
            out,sends,_=self.dispatch(responses=[1]); self.assertEqual(out,'sent'); self.assertEqual(len(sends),1)

    def test_malformed_ack_not_retried(self):
        out,_,_=self.dispatch(responses=[0,2]); self.assertEqual(out,'partial_delivery')
        self.assertEqual(self.dispatch()[0],'delivery_uncertain')

    def test_api_rejection_from_structured_429(self):
        response=Mock(status_code=429); response.json.return_value={'ok':False,'error_code':429,'parameters':{'retry_after':17}}
        with patch.object(s,'_telegram_post',return_value=response), self.assertRaises(s.TelegramRejected) as exc:
            s.telegram_api_request('sendMessage',{})
        self.assertEqual((exc.exception.code,exc.exception.retry_after),(429,17))

    def test_gateway_failure_is_not_confirmed_rejection(self):
        response=Mock(status_code=502); response.json.return_value={'ok':False,'error_code':400}; response.raise_for_status.side_effect=requests.HTTPError('gateway')
        with patch.object(s,'_telegram_post',return_value=response), self.assertRaises(requests.HTTPError):
            s.telegram_api_request('sendMessage',{})

    def test_edit_failure_does_not_resend_confirmed_destination(self):
        def api(method,payload):
            if method=='editMessageText': raise requests.ReadTimeout()
            return {'message_id':1}
        with patch.object(s,'telegram_api_request',side_effect=api):
            self.assertEqual(s.process_scan_result(self.state,item(),{}),'sent')
        self.assertEqual(self.dispatch()[0],'duplicate_suppressed')

if __name__=='__main__': unittest.main()
