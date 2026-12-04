"""P08 regression tests, all Telegram traffic mocked."""
import html
import re
import time
import unittest
from datetime import datetime, timezone
from unittest.mock import patch, Mock
from test_baseline import s, acknowledge_mock
from message_formatter import build_message, price_text, volume_text, VOLUME_MAX_AGE_SECONDS


def plain(text):
    return html.unescape(re.sub(r'</?b>', '', text))


DETECTED = datetime(2026, 12, 4, 16, 42, 10, 120000, tzinfo=s.LOCAL_TZ)
FIELDS = dict(symbol='BTC-USDT', timeframe='1h', direction='LONG', rsi=4.82,
              price='95320.50', detected_at=DETECTED, volume_text='1,250,000,000 USDT',
              candle_time=int(DETECTED.replace(minute=0, second=0, microsecond=0).timestamp()*1000),
              candle_status='Live')


class FormatterTests(unittest.TestCase):
    def test_exact_approved_long(self):
        final = build_message(**FIELDS, sent_at=DETECTED.replace(microsecond=850000), delay_seconds=.730)
        self.assertEqual(plain(final), 'Coin: BTC-USDT\nTimeframe: 1H\nSignal: LONG 🟢4.82\n\nPrice: 95,320.50 USDT\nSignal detected: 16:42:10.120\nTelegram sent: 16:42:10.850\nTotal Delay: 0.730 sec\nVolume: 24h Volume 1,250,000,000 USDT\nCandle time: 04:00 PM\nCandle status: Live\nDeveloper: AlHakimi')

    def test_short_daily_closed(self):
        text=plain(build_message(**dict(FIELDS, direction='SHORT', rsi=98.64, timeframe='1d', candle_status='Closed')))
        self.assertIn('Timeframe: 1D\nSignal: SHORT 🔴98.64\n\n',text)
        self.assertIn('Candle status: Closed',text)

    def test_pending_not_fabricated(self):
        text=plain(build_message(**FIELDS))
        self.assertIn('Telegram sent: Pending\nTotal Delay: Pending',text)
        self.assertNotIn('0.000 sec',text)

    def test_unknown_candle_status(self):
        for status in ('Unknown',None,'invalid'):
            self.assertIn('Candle status: Unknown',plain(build_message(**dict(FIELDS,candle_status=status))))

    def test_small_price_preserves_nonzero(self):
        for price, expected in [('0.000000000000123','0.000000000000123'),('95320.5','95,320.50'),('1e-12','0.000000000001'),('12','12.00')]:
            self.assertEqual(price_text(price),expected)

    def test_bad_price_rejected(self):
        for price in (0,-1,True,'NaN','Infinity',None):
            with self.subTest(price=price), self.assertRaises(ValueError): price_text(price)

    def test_rsi_bounds_and_precision(self):
        for value in (-1,101,'NaN',True):
            with self.assertRaises(ValueError): build_message(**dict(FIELDS,rsi=value))
        self.assertIn('🟢5.00',plain(build_message(**dict(FIELDS,rsi=4.999))))
        self.assertEqual(s.get_signal('1h',5.001),(None,None))

    def test_volume_freshness_boundary_and_zero(self):
        self.assertEqual(volume_text('1250000000',VOLUME_MAX_AGE_SECONDS),'1,250,000,000 USDT')
        self.assertEqual(volume_text(0,0),'0 USDT')
        for age in (None,-1,float('nan'),VOLUME_MAX_AGE_SECONDS+.001):
            self.assertEqual(volume_text(100,age),'N/A')

    def test_invalid_volume_not_zero_or_estimate(self):
        for v in (None,True,-1,'NaN','Infinity','bad'):
            self.assertEqual(volume_text(v,1),'N/A')

    def test_escape_html(self):
        text=build_message(**dict(FIELDS,symbol='A&B<USDT>'))
        self.assertIn('A&amp;B&lt;USDT&gt;',text)

    def test_timezone_and_incomplete_ack(self):
        self.assertIn('16:42:10.120',plain(build_message(**dict(FIELDS,detected_at=DETECTED.astimezone(timezone.utc)))))
        with self.assertRaises(ValueError): build_message(**dict(FIELDS,detected_at=DETECTED.replace(tzinfo=None)))
        with self.assertRaises(ValueError): build_message(**FIELDS,delay_seconds=.5)
        with self.assertRaises(ValueError): build_message(**FIELDS,sent_at=DETECTED,delay_seconds=-1)


class DeliveryTests(unittest.TestCase):
    def setUp(self):
        no_net=patch('requests.sessions.Session.request',side_effect=AssertionError('network disabled'))
        no_net.start(); self.addCleanup(no_net.stop)

    def send(self):
        s.send_telegram_alert(**FIELDS, signal_label='unused', detected_monotonic=100.0)

    def test_separate_ack_times_send_both_before_edits(self):
        first=DETECTED.replace(microsecond=850000)
        second=DETECTED.replace(second=11,microsecond=20000)
        with patch.object(s,'telegram_api_request',side_effect=[{'message_id':1},{'message_id':2},{},{}]) as api, patch.object(s,'time') as clock, patch.object(s,'datetime') as dt:
            clock.monotonic.side_effect=[100.730,100.900]
            dt.now.side_effect=[first,second]
            self.send()
        calls=api.call_args_list
        self.assertEqual([c.args[0] for c in calls],['sendMessage','sendMessage','editMessageText','editMessageText'])
        self.assertIn('Telegram sent: Pending',plain(calls[0].args[1]['text']))
        self.assertEqual(calls[0].args[1]['text'],calls[1].args[1]['text'])
        for c, message, stamp, elapsed in zip(calls[2:],[1,2],['16:42:10.850','16:42:11.020'],['0.730','0.900']):
            payload=c.args[1]; self.assertEqual(payload['message_id'],message)
            self.assertIn('Telegram sent: '+stamp,plain(payload['text']))
            self.assertIn('Total Delay: '+elapsed+' sec',plain(payload['text']))

    def test_edit_failure_never_resends(self):
        with patch.object(s,'telegram_api_request',side_effect=[{'message_id':1},{'message_id':2},RuntimeError('edit'),{}]) as api,patch.object(s,'time') as clock:
            clock.monotonic.side_effect=[100.5,101.0]; self.send()
        self.assertEqual([c.args[0] for c in api.call_args_list],['sendMessage','sendMessage','editMessageText','editMessageText'])

    def test_partial_send_updates_successful_only_and_raises(self):
        with patch.object(s,'telegram_api_request',side_effect=[{'message_id':1},RuntimeError('send'),{}]) as api,patch.object(s,'time') as clock:
            clock.monotonic.return_value=100.5
            with self.assertRaisesRegex(RuntimeError,'not acknowledged'): self.send()
        self.assertEqual([c.args[0] for c in api.call_args_list],['sendMessage','sendMessage','editMessageText'])
        self.assertEqual(api.call_args_list[-1].args[1]['message_id'],1)

    def test_negative_monotonic_records_ack_with_unknown_delay(self):
        with patch.object(s,'telegram_api_request',side_effect=[{'message_id':1},{'message_id':2},{},{}]) as api,patch.object(s,'time') as clock:
            clock.monotonic.return_value=99; self.send()
        self.assertEqual(api.call_count,4)
        self.assertIn('Total Delay: N/A',plain(api.call_args_list[-1].args[1]['text']))

    def test_same_destination_only_once(self):
        with patch.object(s,'TELEGRAM_CHANNEL_ID',s.TELEGRAM_CHAT_ID),patch.object(s,'telegram_api_request',side_effect=[{'message_id':1},{}]) as api,patch.object(s,'time') as clock:
            clock.monotonic.return_value=101; self.send()
        self.assertEqual([c.args[0] for c in api.call_args_list],['sendMessage','editMessageText'])

    def test_stale_volume_still_sends_signal_and_exact_price(self):
        item=dict(symbol='BTC-USDT',timeframe='1h',rsi=4.82,signal_price=.000000000000123,signal_price_decimal='0.000000000000123',detected_at=DETECTED,detected_monotonic=time.monotonic(),candle_time=FIELDS['candle_time'],candle_status='Live')
        with patch.object(s,'send_telegram_alert',side_effect=acknowledge_mock) as send,patch.object(s,'save_state'):
            state={'zones':{}}; outcome=s.process_scan_result(state,item,{'BTC-USDT':{'quoteVolume':100,'quoteVolume_close_ms':time.time_ns()//1_000_000}},time.monotonic()-301)
        self.assertEqual(outcome,'sent'); self.assertEqual(send.call_args.kwargs['volume_text'],'N/A')
        self.assertEqual(send.call_args.kwargs['price'],'0.000000000000123')
        self.assertEqual(send.call_args.kwargs['rsi'],4.82)
        self.assertEqual(send.call_args.kwargs['candle_status'],'Live')

    def test_ticker_source_time_and_decimal(self):
        now=time.time_ns()//1_000_000
        rows=[dict(symbol='BTC-USDT',quoteVolume='123456789.123456789',closeTime=now),dict(symbol='ETH-USDT',quoteVolume='99',closeTime=now//1000)]
        with patch.object(s,'bingx_get',return_value=rows): ticker=s.get_24h_ticker_map()
        self.assertEqual(ticker['BTC-USDT']['quoteVolume_decimal'],'123456789.123456789')
        self.assertEqual(ticker['BTC-USDT']['quoteVolume_close_ms'],now)
        self.assertIsNone(ticker['ETH-USDT']['quoteVolume_close_ms'])

    def test_source_time_missing_stale_future_and_fresh(self):
        now=time.time_ns()//1_000_000
        item=dict(symbol='BTC-USDT',timeframe='1h',rsi=4.82,signal_price=10,detected_at=DETECTED,detected_monotonic=time.monotonic(),candle_time=FIELDS['candle_time'],candle_status='Live')
        for close, expected in [(None,'N/A'),(now-301000,'N/A'),(now+100000,'N/A'),(now,'100 USDT')]:
            with self.subTest(close=close),patch.object(s,'send_telegram_alert',side_effect=acknowledge_mock) as send,patch.object(s,'save_state'):
                outcome=s.process_scan_result({'zones':{}},item,{'BTC-USDT':{'quoteVolume':100,'quoteVolume_close_ms':close}},time.monotonic())
                self.assertEqual(outcome,'sent')
                self.assertEqual(send.call_args.kwargs['volume_text'],expected)

if __name__=='__main__': unittest.main()
