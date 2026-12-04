import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch
import requests
from manual_publisher import ManualPublisher
from state_store import load_checkpoint, save_checkpoint

with patch.dict(os.environ, {'TELEGRAM_BOT_TOKEN':'TEST_ONLY','TELEGRAM_CHAT_ID':'123',
    'TELEGRAM_CHANNEL_ID':'-100456','TELEGRAM_ALLOWED_USER_ID':'123'}):
    import scanner as s


def update(mid=9, uid=1, album=None, sender=123, chat_id=123, chat_type='private', **fields):
    m = {'message_id':mid, 'from':{'id':sender}, 'chat':{'id':chat_id,'type':chat_type}, **fields}
    if album is not None:
        m['media_group_id'] = album
    return {'update_id':uid,'message':m}


class ManualTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory(); self.addCleanup(self.tmp.cleanup)
        self.path=Path(self.tmp.name)/'manual.json'; self.now=1000
        self.api=Mock(side_effect=self.reply)
        self.p=self.open()
        s._telegram_stop_event.clear(); s._telegram_update_offset=None
        guard=patch('requests.sessions.Session.request',side_effect=AssertionError('Network disabled'))
        guard.start(); self.addCleanup(guard.stop)
    def open(self, channel='-100456'):
        return ManualPublisher(self.path,123,channel,self.api,s.TelegramRejected,clock=lambda:self.now)
    def reply(self, method, payload):
        if method=='copyMessages': return [{'message_id':x+100} for x in payload['message_ids']]
        return {'message_id':payload.get('message_id',1)+100}
    def copies(self):
        return [c.args for c in self.api.call_args_list if c.args[0] in ('copyMessage','copyMessages')]
    def test_text_and_confirmation(self):
        self.p.ingest([update(text='private text')]); self.assertTrue(self.p.run_one())
        self.assertEqual(self.p.records['9']['destination_id'],109)
        self.assertEqual(self.copies(), [('copyMessage',{'chat_id':'-100456','from_chat_id':123,'message_id':9})])
        self.assertEqual(self.api.call_args.args[1]['chat_id'],123)
        self.assertIn('Published to VIP',self.api.call_args.args[1]['text'])
        self.assertNotIn('private text',self.path.read_text())
    def test_supported_media_uses_copy(self):
        for i,kind in enumerate(['photo','video','document','audio','voice','sticker'],10):
            self.p.ingest([update(i,i,**{kind:{'file_id':'private'}})]); self.p.run_one()
        self.assertEqual(len(self.copies()),6)
        self.assertNotIn('file_id',self.path.read_text())
    def test_repeated_updates_and_restart(self):
        self.p.ingest([update()]); self.p.run_one(); self.p=self.open()
        self.p.ingest([update(uid=99)]); self.assertFalse(self.p.run_one()); self.assertEqual(len(self.copies()),1)
    def test_pending_restored(self):
        self.p.ingest([update()]); self.p=self.open(); self.p.run_one()
        self.assertEqual(len(self.copies()),1)
    def test_unauthorized_and_spoofed_chat(self):
        self.p.ingest([update(1,1,sender=999),update(2,2,chat_id=999),update(3,3,chat_type='group'),update(4,4,sender=True)])
        self.assertFalse(self.p.run_one()); self.assertEqual(self.p.records,{})
    def test_album_across_polls(self):
        self.p.ingest([update(12,1,'a')]); self.now+=1
        self.p.ingest([update(10,2,'a'),update(11,3,'a')]); self.now+=1
        self.assertFalse(self.p.run_one()); self.now+=1
        self.p.run_one(); self.assertEqual(self.copies()[0],('copyMessages',{'chat_id':'-100456','from_chat_id':123,'message_ids':[10,11,12]}))
        self.assertTrue(all(r['status']=='acknowledged' for r in self.p.records.values()))
    def test_album_restored_before_copy(self):
        self.p.ingest([update(11,1,'a'),update(10,2,'a')]); self.p=self.open(); self.now+=2; self.p.run_one()
        self.assertEqual(self.copies()[0][1]['message_ids'],[10,11])
    def test_partial_album_uncertain_not_retried(self):
        self.api.side_effect=lambda m,p: [{'message_id':111}] if m=='copyMessages' else {'message_id':1}
        self.p.ingest([update(11,1,'a'),update(10,2,'a')]); self.now+=2; self.p.run_one()
        self.assertEqual({r['status'] for r in self.p.records.values()},{'uncertain'})
        self.p=self.open(); self.assertFalse(self.p.run_one()); self.assertEqual(len(self.copies()),1)
    def test_late_album_member_not_recopied(self):
        self.p.ingest([update(10,1,'a'),update(11,2,'a')]); self.now+=2; self.p.run_one()
        self.p.ingest([update(12,3,'a')]); self.now+=2; self.p.run_one()
        self.assertEqual(self.copies()[-1][1]['message_id'],12)
    def test_confirmed_400_does_not_block_next(self):
        self.api.side_effect=[s.TelegramRejected(400),{'message_id':1},{'message_id':110},{'message_id':2}]
        self.p.ingest([update(9,1),update(10,2)]); self.p.run_one(); self.p.run_one()
        self.assertEqual(self.p.records['9']['status'],'failed'); self.assertEqual(self.p.records['10']['status'],'acknowledged')
    def test_429_wait_persisted(self):
        self.api.side_effect=[s.TelegramRejected(429,30),{'message_id':109},{'message_id':1}]
        self.p.ingest([update()]); self.p.run_one(); self.p=self.open(); self.now+=29
        self.assertFalse(self.p.run_one()); self.now+=1; self.p.run_one()
        self.assertEqual(self.p.records['9']['status'],'acknowledged')
    def test_429_blocks_other_pending_until_cooldown(self):
        self.api.side_effect=[s.TelegramRejected(429,5)]
        self.p.ingest([update(),update(10,2)]); self.p.run_one(); self.assertFalse(self.p.run_one())
        self.assertEqual(len(self.copies()),1)
    def test_retry_limit(self):
        self.api.side_effect=lambda m,p: (_ for _ in ()).throw(s.TelegramRejected(429,1)) if m=='copyMessage' else {'message_id':1}
        self.p.ingest([update()]);
        for _ in range(4): self.p.run_one(); self.now+=1
        self.assertEqual(self.p.records['9']['status'],'failed'); self.assertFalse(self.p.run_one()); self.assertEqual(len(self.copies()),4)
    def test_connect_timeout_retry(self):
        self.api.side_effect=[requests.ConnectTimeout(),{'message_id':109},{'message_id':1}]
        self.p.ingest([update()]); self.p.run_one(); self.now+=2; self.p.run_one()
        self.assertEqual(self.p.records['9']['status'],'acknowledged')
    def test_read_timeout_uncertain(self):
        self.api.side_effect=[requests.ReadTimeout(),{'message_id':1}]
        self.p.ingest([update()]); self.p.run_one(); self.p=self.open()
        self.assertEqual(self.p.records['9']['status'],'uncertain'); self.assertFalse(self.p.run_one())
    def test_missing_receipt_uncertain(self):
        self.api.return_value={}; self.api.side_effect=None
        self.p.ingest([update()]); self.p.run_one(); self.assertEqual(self.p.records['9']['status'],'uncertain')
    def test_confirmation_failure_not_recopied(self):
        self.api.side_effect=[{'message_id':109},requests.ReadTimeout()]
        self.p.ingest([update()]); self.p.run_one(); self.p=self.open(); self.assertFalse(self.p.run_one())
        self.assertEqual(self.p.records['9']['status'],'acknowledged')
    def test_intent_save_failure_no_copy(self):
        self.p.ingest([update()]);
        with patch('manual_publisher.save_checkpoint',side_effect=OSError('disk')):
            with self.assertRaises(OSError): self.p.run_one()
        self.api.assert_not_called()
    def test_receipt_save_failure_recovers_uncertain(self):
        self.p.ingest([update()]);
        with patch('manual_publisher.save_checkpoint',side_effect=[None,OSError('disk')]) as fake:
            def save_then_fail(path,state):
                if fake.call_count==1: save_checkpoint(path,state)
                else: raise OSError('disk')
            fake.side_effect=save_then_fail
            with self.assertRaises(OSError): self.p.run_one()
        self.p=self.open(); self.assertEqual(self.p.records['9']['status'],'uncertain'); self.assertFalse(self.p.run_one())
    def test_offset_only_after_durable_ingest(self):
        with patch('manual_publisher.save_checkpoint',side_effect=OSError('disk')):
            with self.assertRaises(OSError): s.process_telegram_updates([update(uid=50)],self.p)
        self.assertIsNone(s._telegram_update_offset)
        s.process_telegram_updates([update(uid=50)],self.p)
        self.assertEqual(s._telegram_update_offset,51); self.assertIn('9',self.open().records)
    def test_corrupt_checkpoint_stops(self):
        self.p.ingest([update()]); Path(str(self.path)+'.bak').write_text('broken')
        with self.assertRaises(ValueError): self.open()
    def test_channel_config_mismatch_stops(self):
        self.p.ingest([update()]);
        with self.assertRaises(ValueError): self.open('-100999')
    def test_copy_methods_structured_rejection(self):
        for method in ('copyMessage','copyMessages'):
            r=Mock(status_code=429); r.json.return_value={'ok':False,'error_code':429,'parameters':{'retry_after':9}}
            with patch.object(s,'_telegram_post',return_value=r),self.assertRaises(s.TelegramRejected) as cm:
                s.telegram_api_request(method,{})
            self.assertEqual(cm.exception.retry_after,9)
    def test_webhook_active_stops_receiver(self):
        with patch.object(s,'MANUAL_STATE_FILE',self.path),patch.object(s,'check_telegram_webhook',return_value=False),patch.object(s,'telegram_api_request') as api:
            s.telegram_receiver(); api.assert_not_called()
    def test_receiver_polls_publishes_and_advances_offset(self):
        calls=[]
        def api(method,payload=None,**kw):
            calls.append((method,payload))
            if method=='getUpdates':
                if len([x for x in calls if x[0]=='getUpdates'])==1: return [update(uid=50)]
                s._telegram_stop_event.set(); return []
            return self.reply(method,payload)
        with patch.object(s,'MANUAL_STATE_FILE',self.path),patch.object(s,'check_telegram_webhook',return_value=True),patch.object(s,'telegram_api_request',side_effect=api):
            s.telegram_receiver()
        self.assertEqual([c[0] for c in calls],['getUpdates','copyMessage','sendMessage','getUpdates'])
        self.assertEqual(calls[-1][1]['offset'],51)
        self.assertEqual(self.open().records['9']['status'],'acknowledged')
    def test_receiver_independent_of_scan_thread(self):
        import threading
        blocked=threading.Event(); release=threading.Event()
        def api(method,payload=None,**kwargs):
            if method=='getUpdates':
                blocked.set(); release.wait(2); s._telegram_stop_event.set(); return []
            raise AssertionError(method)
        with patch.object(s,'MANUAL_STATE_FILE',self.path),patch.object(s,'check_telegram_webhook',return_value=True),patch.object(s,'telegram_api_request',side_effect=api):
            thread=s.start_telegram_receiver()
            try:
                self.assertTrue(blocked.wait(1))
                self.assertNotEqual(thread.ident,threading.get_ident())
                self.assertEqual(s.calculate_rsi(list(range(1,101))),100)
                self.assertTrue(thread.is_alive())
            finally:
                release.set(); thread.join(3)
            self.assertFalse(thread.is_alive())
    def test_final_429_does_not_send_confirmation_during_cooldown(self):
        self.api.side_effect=s.TelegramRejected(429,1)
        self.p.ingest([update()])
        for _ in range(4): self.p.run_one(); self.now+=1
        self.assertEqual(self.api.call_count,4)
        self.assertEqual(self.p.records['9']['status'],'failed')
