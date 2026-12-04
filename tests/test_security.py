import io
import logging
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch
import requests
from security import SafeFormatter, validate_config
from state_store import load_checkpoint, save_checkpoint, StateRecoveryError
from test_baseline import s

TOKEN = '123456789:' + 'A' * 35  # synthetic

class SecurityTests(unittest.TestCase):
    def config(self, **changes):
        args = dict(token=TOKEN, private='123', channel='-100456', owner=123, run_minutes=345, pause=1)
        args.update(changes)
        validate_config(**args)

    def test_valid_config(self):
        self.config(); self.config(channel='@examplechannel')
    def test_bad_tokens(self):
        for bad in ('', 'test', TOKEN+'/', TOKEN+'\n'):
            with self.subTest(bad=bad), self.assertRaises(ValueError): self.config(token=bad)
    def test_private_owner_mismatch(self):
        with self.assertRaises(ValueError): self.config(owner=456)
    def test_invalid_private_id(self):
        with self.assertRaises(ValueError): self.config(private='@test')
    def test_invalid_channel_id(self):
        with self.assertRaises(ValueError): self.config(channel='123')
    def test_invalid_run_duration(self):
        for v in (0, 346, -1):
            with self.assertRaises(ValueError): self.config(run_minutes=v)
    def test_invalid_pause(self):
        for v in (-1, float('nan'), float('inf')):
            with self.assertRaises(ValueError): self.config(pause=v)
    def test_startup_fails_before_io(self):
        with patch.object(s,'TELEGRAM_BOT_TOKEN','invalid'), patch.object(s,'load_state') as state, patch.object(s,'start_telegram_receiver') as receiver:
            with self.assertRaises(ValueError): s.main()
            state.assert_not_called(); receiver.assert_not_called()
    def test_formatter_redacts_token_and_traceback(self):
        try: raise RuntimeError(TOKEN)
        except RuntimeError:
            import sys
            rec=logging.LogRecord('test',40,'',1,'URL %s',(TOKEN,),sys.exc_info())
        text=SafeFormatter(TOKEN).format(rec)
        self.assertNotIn(TOKEN,text); self.assertIn('[REDACTED_TOKEN]',text)
    def test_formatter_blocks_newline_injection(self):
        rec=logging.LogRecord('test',20,'',1,'value\n::warning::fake\r\x1b',(),None)
        text=SafeFormatter(TOKEN).format(rec)
        self.assertNotIn('\n',text); self.assertNotIn('\r',text); self.assertNotIn('\x1b',text)
    def test_unknown_method_blocked(self):
        with patch.object(s,'_telegram_post') as post, self.assertRaises(ValueError):
            s.telegram_api_request('deleteWebhook')
        post.assert_not_called()
    def test_redirect_not_followed(self):
        r=Mock(status_code=302); r.json.return_value={'ok':True,'result':{}}
        with patch.object(s,'_telegram_post',return_value=r), self.assertRaises(requests.HTTPError): s.telegram_api_request('getWebhookInfo')
    def test_transport_no_proxy_no_redirect_tls(self):
        with patch.object(s.requests,'Session') as factory:
            session=factory.return_value.__enter__.return_value
            s._telegram_post('https://api.telegram.org/test',{},25)
            self.assertFalse(session.trust_env)
            session.post.assert_called_once_with('https://api.telegram.org/test',json={},timeout=25,allow_redirects=False,verify=True)
    def test_network_error_does_not_expose_token_or_chain(self):
        with patch.object(s,'_telegram_post',side_effect=requests.ConnectionError(TOKEN)):
            with self.assertRaises(requests.RequestException) as cm: s.telegram_api_request('getWebhookInfo')
        self.assertNotIn(TOKEN,str(cm.exception)); self.assertIsNone(cm.exception.__context__)
    def test_connect_timeout_stays_confirmed_failure(self):
        with patch.object(s,'_telegram_post',side_effect=requests.ConnectTimeout(TOKEN)):
            with self.assertRaises(requests.ConnectTimeout) as cm: s.telegram_api_request('sendMessage')
        self.assertNotIn(TOKEN,str(cm.exception))
    def test_server_description_hidden(self):
        r=Mock(status_code=200); r.json.return_value={'ok':False,'description':TOKEN}
        with patch.object(s,'_telegram_post',return_value=r), self.assertRaises(RuntimeError) as cm: s.telegram_api_request('getWebhookInfo')
        self.assertNotIn(TOKEN,str(cm.exception))
    def test_malformed_success_not_acknowledged(self):
        r=Mock(status_code=200); r.json.return_value={'ok':1,'result':{}}
        with patch.object(s,'_telegram_post',return_value=r), self.assertRaises(RuntimeError): s.telegram_api_request('sendMessage')
    @unittest.skipUnless(os.name=='posix','POSIX permissions')
    def test_checkpoint_permissions(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/'state.json'; save_checkpoint(p,{'zones':{}})
            for f in (p,Path(str(p)+'.bak')):
                self.assertEqual(f.stat().st_mode & 0o777,0o600)
                f.chmod(0o644)
            load_checkpoint(p)
            for f in (p,Path(str(p)+'.bak')): self.assertEqual(f.stat().st_mode & 0o777,0o600)
    @unittest.skipUnless(os.name=='posix','POSIX symlink')
    def test_checkpoint_symlink_rejected(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/'state.json'; target=Path(d)/'target'; target.write_text('private')
            p.symlink_to(target)
            with self.assertRaises(StateRecoveryError): load_checkpoint(p)
            with self.assertRaises(StateRecoveryError): save_checkpoint(p,{'zones':{}})
            self.assertEqual(target.read_text(),'private')
    @unittest.skipUnless(os.name=='posix','POSIX hardlink')
    def test_checkpoint_hardlink_rejected(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/'state.json'; target=Path(d)/'target'; target.write_text('{"zones":{}}')
            os.link(target,p)
            with self.assertRaises(StateRecoveryError): load_checkpoint(p)
    def test_workflow_least_privilege(self):
        content=(Path(__file__).resolve().parents[1]/'.github/workflows/scan.yml').read_text()
        self.assertIn('contents: read',content); self.assertIn('persist-credentials: false',content)
        self.assertNotIn('pull_request_target',content)

if __name__=='__main__': unittest.main()
