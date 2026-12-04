"""P10 checkpoint integrity, crash and restart tests (no network)."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
from state_store import (atomic_write, backup_path, encoded, load_checkpoint,
                         save_checkpoint, StateRecoveryError)
from test_delivery_state import item, KEY, PRIVATE, CHANNEL
from test_baseline import s
from delivery_state import new_record
from market_data import MarketDataError


class CheckpointTests(unittest.TestCase):
    def setUp(self):
        d = tempfile.TemporaryDirectory(); self.addCleanup(d.cleanup)
        self.path = Path(d.name)/'alert_state.json'
        self.backup = backup_path(self.path)
        self.old = {'zones':{KEY:'long'}}
        self.new = {'zones':{KEY:'short'},'scan_priority':[['X-USDT','1h']]}

    def test_empty_first_start(self):
        self.assertEqual(load_checkpoint(self.path),{'zones':{}})
        self.assertFalse(self.path.exists())

    def test_legacy_migration(self):
        self.path.write_text(json.dumps(self.old)); self.assertEqual(load_checkpoint(self.path),self.old)
        save_checkpoint(self.path,self.old)
        self.assertEqual(json.loads(self.path.read_text())['_checkpoint']['generation'],1)
        self.assertEqual(self.path.read_bytes(),self.backup.read_bytes())

    def test_generations(self):
        save_checkpoint(self.path,self.old); save_checkpoint(self.path,self.new)
        self.assertEqual(json.loads(self.path.read_text())['_checkpoint']['generation'],2)
        self.assertEqual(load_checkpoint(self.path),self.new)
        self.assertEqual(self.path.read_bytes(),self.backup.read_bytes())

    def test_corrupt_primary_restored(self):
        save_checkpoint(self.path,self.new); self.path.write_text('{')
        self.assertEqual(load_checkpoint(self.path),self.new)
        self.assertEqual(self.path.read_bytes(),self.backup.read_bytes())

    def test_missing_primary_restored(self):
        save_checkpoint(self.path,self.new); self.path.unlink()
        self.assertEqual(load_checkpoint(self.path),self.new); self.assertTrue(self.path.exists())

    def test_primary_only_cache_restore_recreates_mirror(self):
        save_checkpoint(self.path,self.new); self.backup.unlink()
        self.assertEqual(load_checkpoint(self.path),self.new)
        self.assertEqual(self.path.read_bytes(),self.backup.read_bytes())

    def test_corrupt_backup_fail_closed(self):
        save_checkpoint(self.path,self.old); self.backup.write_text('{')
        with self.assertRaises(StateRecoveryError): load_checkpoint(self.path)
        with self.assertRaises(StateRecoveryError): save_checkpoint(self.path,self.new)

    def test_both_corrupt_fail_closed(self):
        save_checkpoint(self.path,self.old); self.backup.write_text('{'); self.path.write_text('{')
        with self.assertRaises(StateRecoveryError): load_checkpoint(self.path)

    def test_checksum_detects_valid_json_edit(self):
        save_checkpoint(self.path,self.old); altered=json.loads(self.path.read_text())
        altered['zones'][KEY]='short'; self.path.write_text(json.dumps(altered))
        self.assertEqual(load_checkpoint(self.path),self.old)

    def test_newer_primary_is_inconsistent(self):
        save_checkpoint(self.path,self.old); self.path.write_bytes(encoded(2,self.new))
        with self.assertRaises(StateRecoveryError): load_checkpoint(self.path)

    def test_equal_generation_conflict(self):
        save_checkpoint(self.path,self.old); self.path.write_bytes(encoded(1,self.new))
        with self.assertRaises(StateRecoveryError): load_checkpoint(self.path)

    def test_invalid_legacy_zone(self):
        self.path.write_text(json.dumps({'zones':{KEY:'maybe'}}))
        with self.assertRaises(StateRecoveryError): load_checkpoint(self.path)

    def test_invalid_priority_rejected(self):
        with self.assertRaises(StateRecoveryError): save_checkpoint(self.path,{'zones':{},'scan_priority':[['X','5m']]})
        self.assertFalse(self.path.exists())

    def test_fsync_failure_before_replace_leaves_previous_state(self):
        save_checkpoint(self.path,self.old)
        with patch('state_store.os.fsync',side_effect=OSError('disk failure')):
            with self.assertRaises(OSError): save_checkpoint(self.path,self.new)
        self.assertEqual(load_checkpoint(self.path),self.old)
        self.assertEqual(list(self.path.parent.glob('*.tmp')),[])

    def test_second_write_failure_recovers_newest(self):
        save_checkpoint(self.path,self.old)
        def write(path,data):
            if path==self.path: raise OSError('primary unavailable')
            atomic_write(path,data)
        with patch('state_store.atomic_write',side_effect=write), self.assertRaises(OSError):
            save_checkpoint(self.path,self.new)
        self.assertEqual(load_checkpoint(self.path),self.new)

    def test_actual_process_exit_between_copies(self):
        save_checkpoint(self.path,self.old)
        script='''import os,sys,json,state_store as st\nfrom pathlib import Path\np=Path(sys.argv[1]); real=st.atomic_write\ndef crash(path,data):\n    if path==p: os._exit(91)\n    real(path,data)\nst.atomic_write=crash\nst.save_checkpoint(p,json.loads(sys.argv[2]))\n'''
        result=subprocess.run([sys.executable,'-c',script,str(self.path),json.dumps(self.new)],timeout=10)
        self.assertEqual(result.returncode,91)
        self.assertEqual(load_checkpoint(self.path),self.new)

    def test_inflight_normalized_only_on_load(self):
        row=item(); fields=dict(symbol=row['symbol'],timeframe=row['timeframe'],direction='LONG',rsi=row['rsi'],price=row['signal_price'],detected_at=row['detected_at'],detected_monotonic=row['detected_monotonic'],candle_time=row['candle_time'],candle_status='Live',signal_label='LONG',volume_text='N/A')
        rec=new_record('long',fields,[PRIVATE,CHANNEL]); rec['destinations'][PRIVATE]={'status':'in_flight'}
        state={'zones':{},'deliveries':{KEY:rec}}
        save_checkpoint(self.path,state)
        self.assertEqual(json.loads(self.path.read_text())['deliveries'][KEY]['destinations'][PRIVATE]['status'],'in_flight')
        self.assertEqual(load_checkpoint(self.path)['deliveries'][KEY]['destinations'][PRIVATE]['status'],'uncertain')
        self.assertEqual(rec['destinations'][PRIVATE]['status'],'in_flight')

    def test_recovered_receipt_prevents_duplicate(self):
        with patch.object(s,'STATE_FILE',self.path),patch.object(s,'telegram_api_request') as api:
            api.side_effect=[{'message_id':7},s.TelegramRejected(403),{}]
            self.assertEqual(s.process_scan_result({'zones':{}},item(),{}),'partial_delivery')
            self.path.write_text('{'); restored=s.load_state()
            api.reset_mock(); api.side_effect=[{'message_id':8},{}]
            self.assertEqual(s.process_scan_result(restored,item(),{}),'sent')
            sends=[c.args[1]['chat_id'] for c in api.call_args_list if c.args[0]=='sendMessage']
            self.assertEqual(sends,[CHANNEL])

    def test_scan_priority_saved_after_cycle(self):
        def scan(symbol,tf):
            if tf=='1h': raise MarketDataError('Not enough candles')
            return item(50,tf,symbol)
        with patch.object(s,'STATE_FILE',self.path),patch.object(s,'get_active_usdt_contracts',return_value=['BTC-USDT']),patch.object(s,'get_24h_ticker_map',return_value={}),patch.object(s,'scan_one_timeframe',side_effect=scan):
            report=s.scan_cycle({'zones':{}})
            self.assertEqual(report.next_priority,(('BTC-USDT','1h'),))
            self.assertEqual(s.load_state()['scan_priority'],[['BTC-USDT','1h']])

if __name__=='__main__': unittest.main()
