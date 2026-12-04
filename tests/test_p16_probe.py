import json
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import Mock, MagicMock
from tools import p16_probe as p

SYMS = ['BTC-USDT','ETH-USDT','SOL-USDT']
TOKEN = '123:' + 'A'*35

def row(s,t):
    return dict(symbol=s,timeframe=t,rsi=50.,signal_price_decimal='1',candle_time=100,candle_status='Live',candle_count=100,detected_at=datetime.now(timezone.utc),requested_ms=101,observed_ms=102,raw_candles=[])

def tickers():
    return {s:{'quoteVolume_decimal':'1','quoteVolume_close_ms':100} for s in SYMS}

class ProbeTests(unittest.TestCase):
    def setUp(self):
        d=tempfile.TemporaryDirectory(); self.addCleanup(d.cleanup); self.path=Path(d.name)/'report'
    def probe(self, **kwargs):
        args=dict(contracts=lambda:SYMS,tickers=tickers,scan=row); args.update(kwargs)
        result=p.market_probe(self.path,**args)
        return result,json.loads(self.path.read_text())
    def test_sample(self):
        ok,r=self.probe(); self.assertTrue(ok); self.assertEqual(len(r['pairs']),6)
        self.assertIn('pending',r['chart_parity']); self.assertIn('raw_candles',r['pairs'][0])
    def test_missing_contract(self):
        ok,r=self.probe(contracts=lambda:SYMS[:2]); self.assertFalse(ok); self.assertEqual(len(r['pairs']),4)
    def test_ticker_failure(self):
        ok,r=self.probe(tickers=lambda:{}); self.assertFalse(ok); self.assertEqual(len(r['pairs']),6)
    def test_contract_failure(self):
        scan=Mock(); ok,r=self.probe(contracts=Mock(side_effect=RuntimeError('secret')),scan=scan); self.assertFalse(ok); scan.assert_not_called(); self.assertNotIn('secret',str(r))
    def test_pair_failure(self):
        scan=Mock(side_effect=[row(SYMS[0],'1h')]+[RuntimeError('bad')]*5); ok,r=self.probe(scan=scan); self.assertFalse(ok); self.assertEqual(len(r['pairs']),1)
    def test_fixture(self):
        p.fixture_create(self.path); p.fixture_verify(self.path)
    def test_fixture_corrupt(self):
        p.fixture_create(self.path); b=bytearray(self.path.read_bytes()); b[-1]^=1; self.path.write_bytes(b)
        with self.assertRaises(Exception): p.fixture_verify(self.path)
    def test_private_reject_channel(self):
        factory=Mock()
        with self.assertRaises(ValueError): p.telegram_probe(TOKEN,'-100123',session_factory=factory)
        factory.assert_not_called()
    def test_private_reject_nonprivate(self):
        f=MagicMock(); s=f.return_value.__enter__.return_value
        s.post.return_value=Mock(status_code=200); s.post.return_value.json.return_value={'ok':True,'result':{'type':'channel','id':123}}
        with self.assertRaises(ValueError): p.telegram_probe(TOKEN,'123',session_factory=f)
        self.assertEqual(s.post.call_count,1)
    def test_private_success(self):
        f=MagicMock(); s=f.return_value.__enter__.return_value
        s.post.side_effect=[Mock(status_code=200,**{'json.return_value':{'ok':True,'result':x}}) for x in [{'type':'private','id':123},{'chat':{'id':123},'message_id':9},{'message_id':9}]]
        p.telegram_probe(TOKEN,'123',session_factory=f); self.assertEqual(s.post.call_count,3)
        self.assertTrue(all(not x.kwargs['allow_redirects'] for x in s.post.call_args_list))
    def test_private_uncertain_no_retry(self):
        f=MagicMock(); s=f.return_value.__enter__.return_value
        s.post.side_effect=[Mock(status_code=200,**{'json.return_value':{'ok':True,'result':{'type':'private','id':123}}}),RuntimeError(TOKEN)]
        with self.assertRaises(RuntimeError) as ctx: p.telegram_probe(TOKEN,'123',session_factory=f)
        self.assertNotIn(TOKEN,str(ctx.exception)); self.assertEqual(s.post.call_count,2)
