import io
import os
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest.mock import Mock, patch
from cryptography.exceptions import InvalidTag
import session_state as h
from state_store import load_checkpoint, save_checkpoint
from scan_engine import scan_pairs
from bingx_client import BingXClient, BingXRequestError
from test_baseline import s

KEY = bytes(range(32))
REPO = 'example/scanner'

class SessionStateTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(); self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.a = self.root/'a'; self.a.mkdir()
        self.b = self.root/'b'; self.b.mkdir()
        h.initialize(self.a, 123, '-100456')
        save_checkpoint(self.a/'alert_state.json', {'zones': {'BTC-USDT|1h':'long'}, 'scan_priority': [['ETH-USDT','1d']]})
        manual = load_checkpoint(self.a/'manual_state.json'); manual['manual']['records']['1'] = {'message_id':1,'status':'acknowledged','album':None,'ready_at':0,'attempts':1,'destination_id':20}
        save_checkpoint(self.a/'manual_state.json', manual)
    def blob(self): return h.seal(self.a, KEY, REPO, 101)
    def test_roundtrip_both_checkpoint_pairs(self):
        h.restore(self.b,self.blob(),KEY,REPO,101)
        for name in h.NAMES: self.assertEqual((self.a/name).read_bytes(),(self.b/name).read_bytes())
        self.assertEqual(load_checkpoint(self.b/'manual_state.json')['manual']['records']['1']['destination_id'],20)
    def test_encrypted_not_plaintext_random_nonce(self):
        a,b=self.blob(),self.blob(); self.assertNotEqual(a,b); self.assertNotIn(b'BTC-USDT',a); self.assertNotIn(b'alert_state.json',a)
    def test_wrong_key(self):
        with self.assertRaises(InvalidTag): h.restore(self.b,self.blob(),bytes(32),REPO,101)
        self.assertEqual(list(self.b.iterdir()),[])
    def test_wrong_repo_or_run(self):
        for repo,rid in [('other/repo',101),(REPO,102)]:
            with self.subTest(repo=repo,rid=rid), self.assertRaises(InvalidTag): h.restore(self.b,self.blob(),KEY,repo,rid)
    def test_tampering(self):
        data=bytearray(self.blob()); data[-1]^=1
        with self.assertRaises(InvalidTag): h.restore(self.b,bytes(data),KEY,REPO,101)
    def test_no_overwrite(self):
        with self.assertRaises(ValueError): h.restore(self.a,self.blob(),KEY,REPO,101)
    def test_no_reset_existing(self):
        with self.assertRaises(ValueError): h.initialize(self.a,123,'-100456')
    def test_missing_backup_refused(self):
        (self.a/'manual_state.json.bak').unlink()
        with self.assertRaises(ValueError): self.blob()
    def test_corrupt_primary_refused(self):
        (self.a/'alert_state.json').write_text('broken')
        with self.assertRaises(ValueError): self.blob()
    def test_key_validation(self):
        self.assertEqual(h.key_from_env(KEY.hex()),KEY)
        for bad in ('','0'*63,'z'*64,None):
            with self.assertRaises(ValueError): h.key_from_env(bad)
    def test_archive_exact_content(self):
        data=io.BytesIO()
        with zipfile.ZipFile(data,'w') as z: z.writestr('state.enc',self.blob())
        self.assertTrue(h.extract_artifact(data.getvalue()).startswith(h.MAGIC))
    def test_archive_path_traversal(self):
        data=io.BytesIO()
        with zipfile.ZipFile(data,'w') as z: z.writestr('../state.enc',self.blob())
        with self.assertRaises(ValueError): h.extract_artifact(data.getvalue())
    def test_restore_exact_previous(self):
        api=Mock(); api.get.side_effect=[{'workflow_runs':runs()}, {'artifacts':[{'name':h.ARTIFACT,'expired':False,'id':2}]}]; api.download.return_value=self.blob()
        h.restore_previous(self.b,api,KEY,REPO,102,12,'main')
        api.download.assert_called_once_with(2)
        self.assertTrue((self.b/'alert_state.json').exists())
    def test_no_fallback_missing_artifact(self):
        api=Mock(); api.get.side_effect=[{'workflow_runs':runs()}, {'artifacts':[]}]
        with self.assertRaises(ValueError): h.restore_previous(self.b,api,KEY,REPO,102,12,'main')
        self.assertEqual(list(self.b.iterdir()),[]); api.download.assert_not_called()
    def test_expired_artifact(self):
        api=Mock(); api.get.side_effect=[{'workflow_runs':runs()}, {'artifacts':[{'name':h.ARTIFACT,'expired':True,'id':2}]}]
        with self.assertRaises(ValueError): h.restore_previous(self.b,api,KEY,REPO,102,12,'main')
    def test_restore_rejects_rerun(self):
        with patch.dict(os.environ,{'STATE_ENCRYPTION_KEY':KEY.hex(),'GITHUB_REPOSITORY':REPO,'GITHUB_RUN_ID':'102','GITHUB_RUN_ATTEMPT':'2'}):
            with self.assertRaises(ValueError): h.main()


def runs():
    return [dict(id=102,run_number=12,head_branch='main',status='in_progress',conclusion=None,run_attempt=1),dict(id=101,run_number=11,head_branch='main',status='completed',conclusion='success',run_attempt=1)]

class RunOrderTests(unittest.TestCase):
    def test_previous(self): self.assertEqual(h.previous_run(runs(),102,12,'main'),101)
    def test_missing_current(self):
        with self.assertRaises(ValueError): h.previous_run(runs()[1:],102,12,'main')
    def test_missing_previous(self):
        with self.assertRaises(ValueError): h.previous_run(runs()[:1],102,12,'main')
    def test_previous_failure_cancel_timeout(self):
        for status in ('failure','cancelled','timed_out'):
            r=runs(); r[1]['conclusion']=status
            with self.assertRaises(ValueError): h.previous_run(r,102,12,'main')
    def test_previous_rerun(self):
        r=runs(); r[1]['run_attempt']=2
        with self.assertRaises(ValueError): h.previous_run(r,102,12,'main')
    def test_wrong_branch(self):
        r=runs(); r[1]['head_branch']='test'
        with self.assertRaises(ValueError): h.previous_run(r,102,12,'main')
    def test_newer_completed(self):
        r=runs()+[dict(id=103,run_number=13,head_branch='main',conclusion='success')]
        with self.assertRaises(ValueError): h.previous_run(r,102,12,'main')
    def test_pending_newer_allowed(self):
        r=runs()+[dict(id=103,run_number=13,head_branch='main',conclusion=None)]
        self.assertEqual(h.previous_run(r,102,12,'main'),101)

class ShutdownTests(unittest.TestCase):
    def test_stop_before_submission(self):
        scan=Mock(); r=scan_pairs(['A'],['1h'],scan,stop_requested=lambda:True)
        scan.assert_not_called(); self.assertEqual(r.stop_reason,'shutdown'); self.assertEqual(r.next_priority,(('A','1h'),))
    def test_stop_after_one_pair(self):
        done=[]
        def scan(sym,tf): return {'symbol':sym,'timeframe':tf,'rsi':50}
        r=scan_pairs(['A','B'],['1h'],scan,max_workers=1,on_result=done.append,stop_requested=lambda:bool(done))
        self.assertEqual(len(r.results),1); self.assertEqual(r.next_priority,(('B','1h'),))
    def test_client_stop_before_network(self):
        factory=Mock(); client=BingXClient('https://example.invalid')
        with self.assertRaises(BingXRequestError): client.get(factory,'/test',stop_requested=lambda:True)
        factory.assert_not_called()
    def test_client_stop_during_pacing(self):
        now=[0.0]; factory=Mock(); client=BingXClient('https://example.invalid',clock=lambda:now[0],sleep=lambda x:now.__setitem__(0,now[0]+x)); client.last_finish=0
        with self.assertRaises(BingXRequestError): client.get(factory,'/test',stop_requested=lambda:now[0]>=1)
        factory.assert_not_called()
    def test_signal_stops_both(self):
        try:
            s.request_session_stop(); self.assertTrue(s._session_stop_event.is_set()); self.assertTrue(s._telegram_stop_event.is_set())
        finally:
            s._session_stop_event.clear(); s._telegram_stop_event.clear()
    def test_workflow_pins_and_no_plaintext_upload(self):
        import re
        text=(Path(__file__).resolve().parents[1]/'.github/workflows/scan.yml').read_text()
        pins=re.findall(r'uses: [^@\s]+@([^\s]+)',text)
        self.assertEqual(len(pins),3); self.assertTrue(all(re.fullmatch('[0-9a-f]{40}',v) for v in pins))
        self.assertIn('path: state.enc',text); self.assertNotIn('actions/cache@',text); self.assertIn('actions: read',text)
        self.assertIn('RUN_MINUTES: "330"',text); self.assertIn('cancel-in-progress: false',text)

if __name__=='__main__': unittest.main()
