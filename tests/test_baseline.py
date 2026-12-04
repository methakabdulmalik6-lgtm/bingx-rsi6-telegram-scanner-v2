"""Offline regression checks for the original scanner. No real network calls."""
import os
import tempfile
import time
import unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import patch, Mock

with patch.dict(os.environ, {
    'TELEGRAM_BOT_TOKEN': 'TEST_ONLY', 'TELEGRAM_CHAT_ID': '123',
    'TELEGRAM_CHANNEL_ID': '-100456', 'TELEGRAM_ALLOWED_USER_ID': '123',
}):
    import scanner as s

def acknowledge_mock(**kw):
    """Test double for a successful delivery, including the P09 receipt callback."""
    for i, dest in enumerate(kw['destinations'], 1):
        kw['on_delivery'](dest, 'in_flight')
        kw['on_delivery'](dest, 'acknowledged', message_id=i)

class Baseline(unittest.TestCase):
    def setUp(self):
        for name in ('requests.sessions.Session.request',):
            p = patch(name, side_effect=AssertionError('Real network disabled'))
            p.start(); self.addCleanup(p.stop)
        s._telegram_stop_event.clear()
        s._telegram_update_offset = None

    def test_strategy(self):
        self.assertEqual(s.RSI_LENGTH, 6)
        self.assertEqual([(s.TIMEFRAMES[k]['long'], s.TIMEFRAMES[k]['short']) for k in ('1h','1d')], [(5,98),(8,96)])
    def test_rsi_rising(self): self.assertEqual(s.calculate_rsi(list(range(1,101))),100)
    def test_rsi_falling(self): self.assertEqual(s.calculate_rsi(list(range(100,0,-1))),0)
    def test_rsi_flat(self): self.assertEqual(s.calculate_rsi([10]*100),50)
    def test_rsi_short_history(self): self.assertIsNone(s.calculate_rsi([1]*6))
    def test_rsi_wilder_seed(self): self.assertAlmostEqual(s.calculate_rsi([10,12,11,13,12,14,13]), 100*6/9, places=10)
    def test_rsi_wilder_update(self): self.assertAlmostEqual(s.calculate_rsi([10,12,11,13,12,14,13,15]), 100*14/19, places=10)
    def test_boundaries(self):
        for tf, lo, hi in [('1h',5,98),('1d',8,96)]:
            with self.subTest(tf=tf):
                for v, expected in [(lo,'long'),(lo+0.0001,None),(hi-0.0001,None),(hi,'short')]:
                    self.assertEqual(s.get_signal(tf,v)[0], expected)
    def test_contract_filter(self):
        data = [{'symbol':x,'currency':c,'status':v} for x,c,v in [('BTC-USDT','USDT',1),('BTC-USDT','USDT',1),('ETH-USDT','USDT',0),('ABC-USDC','USDC',1),('SOL-USDT','USDT','1')]]
        with patch.object(s,'bingx_get',return_value=data):
            self.assertEqual(s.get_active_usdt_contracts(),['BTC-USDT','SOL-USDT'])
    def test_candles_sorted(self):
        last = (time.time_ns() // 1_000_000 // 3_600_000) * 3_600_000
        times = [last - i * 3_600_000 for i in reversed(range(7))]
        data = [{'time':str(t),'open':'1','high':'2','low':'1','close':'2','volume':'0'} for t in reversed(times)]
        with patch.object(s,'bingx_get',return_value=data):
            self.assertEqual([x['time'] for x in s.get_klines('X-USDT','1h')],times)
    def test_insufficient_candles(self):
        with patch.object(s,'bingx_get',return_value=[{'time':1,'close':1}]):
            with self.assertRaisesRegex(RuntimeError,'Not enough candles'): s.get_klines('X-USDT','1h')
    def test_state_roundtrip(self):
        with tempfile.TemporaryDirectory() as d, patch.object(s,'STATE_FILE',Path(d)/'state.json'):
            self.assertEqual(s.load_state(),{'zones':{}})
            state={'zones':{'X-USDT|1h':'long'}}
            s.save_state(state); self.assertEqual(s.load_state(),state)
            self.assertFalse(s.STATE_FILE.with_suffix('.tmp').exists())
    def manual_publisher(self, api):
        d = tempfile.TemporaryDirectory(); self.addCleanup(d.cleanup)
        return s.ManualPublisher(Path(d.name)/'manual.json', 123, '-100456', api, s.TelegramRejected)
    def test_manual_allowed(self):
        m={'from':{'id':123},'chat':{'type':'private','id':123},'message_id':9}
        api=Mock(return_value={'message_id':91}); p=self.manual_publisher(api)
        s.process_telegram_updates([{'update_id':5,'message':m}],p)
        self.assertTrue(p.run_one())
        self.assertEqual(api.call_args_list[0].args, ('copyMessage',{'chat_id':'-100456','from_chat_id':123,'message_id':9}))
    def test_manual_unauthorized(self):
        api=Mock(); p=self.manual_publisher(api)
        p.ingest([{'update_id':5,'message':{'from':{'id':999},'chat':{'type':'private','id':999},'message_id':9}}]); p.run_one()
        api.assert_not_called()
    def test_manual_group_ignored(self):
        api=Mock(); p=self.manual_publisher(api)
        p.ingest([{'update_id':5,'message':{'from':{'id':123},'chat':{'type':'group','id':123},'message_id':9}}]); p.run_one()
        api.assert_not_called()
    def test_manual_failed_update_offset(self):
        p=Mock(); p.ingest.side_effect=OSError('mock failure')
        with self.assertRaises(OSError): s.process_telegram_updates([{'update_id':5,'message':{}}],p)
        self.assertIsNone(s._telegram_update_offset)
    def test_manual_success_offset(self):
        p=self.manual_publisher(Mock())
        s.process_telegram_updates([{'update_id':5,'message':{}}],p)
        self.assertEqual(s._telegram_update_offset,6)
    def test_alert_both_destinations(self):
        with patch.object(s,'telegram_api_request',return_value={'message_id':1}) as api:
            s.send_telegram_alert('X-USDT','1h','LONG','LONG',10,datetime.now(s.LOCAL_TZ),'100 USDT',0,rsi=4,candle_status='Live',detected_monotonic=time.monotonic())
            calls=api.call_args_list
            self.assertEqual([c.args[0] for c in calls],['sendMessage','sendMessage','editMessageText','editMessageText'])
            self.assertEqual([c.args[1]['chat_id'] for c in calls[:2]],['123','-100456'])
            self.assertIn('Developer: AlHakimi',calls[0].args[1]['text'])
    def test_scan_duplicate_and_rearm(self):
        state={'zones':{}}
        item={'symbol':'X-USDT','timeframe':'1h','rsi':4,'candle_time':0,'signal_price':10}
        with patch.object(s,'get_active_usdt_contracts',return_value=['X-USDT']), patch.object(s,'get_24h_ticker_map',return_value={}), patch.object(s,'scan_one_timeframe',side_effect=lambda symbol,tf: dict(item) if tf == '1h' else dict(symbol=symbol,timeframe=tf,rsi=50,candle_time=0)), patch.object(s,'get_latest_price',return_value=10), patch.object(s,'send_telegram_alert',side_effect=acknowledge_mock) as send, patch.object(s,'save_state'):
            s.scan_cycle(state); s.scan_cycle(state)
            self.assertEqual(send.call_count,1)
            item['rsi']=50; s.scan_cycle(state)
            self.assertEqual(state['zones'],{})
            item['rsi']=4; s.scan_cycle(state)
            self.assertEqual(send.call_count,2)

if __name__=='__main__': unittest.main()
