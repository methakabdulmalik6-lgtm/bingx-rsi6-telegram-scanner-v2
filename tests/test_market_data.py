"""P03 deterministic tests: all transport calls mocked, no Telegram traffic."""
import unittest
from unittest.mock import patch, Mock
from test_baseline import s
from bingx_client import BingXClient

def make_test_client():
    now = [0.0]
    def sleep(seconds): now[0] += seconds
    return BingXClient(s.BASE_URL, clock=lambda: now[0], sleep=sleep)
from market_data import active_contracts, validate_klines, MarketDataError, number, INTERVAL_MS

NOW = 1796385600000  # fixed synthetic clock

def fixture(interval='1h', count=100):
    step = INTERVAL_MS[interval]
    last = NOW // step * step
    return [dict(time=last-i*step, open='10', high='12', low='9', close='11', volume='0') for i in reversed(range(count))]

def validate(data, interval='1h', requested=NOW+500, observed=NOW+1000):
    return validate_klines(data, interval, min_count=7, limit=100, requested_ms=requested, observed_ms=observed)

class MarketDataTests(unittest.TestCase):
    def test_full_history_both_intervals(self):
        for interval in INTERVAL_MS:
            rows=validate(fixture(interval)[::-1],interval)
            self.assertEqual(len(rows),100)
            self.assertEqual(rows[-1]['status'],'Live')
            self.assertEqual(rows[-2]['status'],'Closed')
            self.assertTrue(all(a['time']<b['time'] for a,b in zip(rows,rows[1:])))
    def test_short_history(self): self.assertEqual(len(validate(fixture(count=7))),7)
    def test_too_short(self):
        with self.assertRaisesRegex(MarketDataError,'Not enough'): validate(fixture(count=6))
    def test_too_long(self):
        with self.assertRaisesRegex(MarketDataError,'exceeds'): validate(fixture(count=101))
    def test_duplicate(self):
        rows=fixture(); rows[5]=dict(rows[4])
        with self.assertRaisesRegex(MarketDataError,'Duplicate'): validate(rows)
    def test_gap(self):
        rows=fixture(); del rows[5]
        with self.assertRaisesRegex(MarketDataError,'gap'): validate(rows)
    def test_bad_numeric(self):
        for value in ('NaN','inf',0,-1,True,None,'abc'):
            with self.subTest(value=value):
                rows=fixture(); rows[2]['close']=value
                with self.assertRaises(MarketDataError): validate(rows)
    def test_inconsistent_ohlc(self):
        rows=fixture(); rows[2]['high']='10'
        with self.assertRaisesRegex(MarketDataError,'OHLC'): validate(rows)
    def test_missing_fields(self):
        for field in ('time','open','high','low','close','volume'):
            rows=fixture(); del rows[3][field]
            with self.assertRaises(MarketDataError): validate(rows)
    def test_bad_volume(self):
        for volume in (-1,'nan',True):
            rows=fixture(); rows[0]['volume']=volume
            with self.assertRaises(MarketDataError): validate(rows)
    def test_epoch_seconds_and_fraction_and_future(self):
        for value in (NOW//1000, NOW+100000000, 123.5, True):
            rows=fixture(); rows[-1]['time']=value
            with self.assertRaises(MarketDataError): validate(rows)
    def test_stale_history(self):
        rows=fixture()[:-2]
        with self.assertRaisesRegex(MarketDataError,'Stale'): validate(rows)
    def test_previous_closed_allowed(self): self.assertEqual(validate(fixture()[:-1])[-1]['status'],'Closed')
    def test_boundary_unknown(self):
        rows=fixture(); end=rows[-1]['time']+INTERVAL_MS['1h']
        self.assertEqual(validate(rows,requested=end-1,observed=end+1)[-1]['status'],'Unknown')
    def test_clock_reversal(self):
        with self.assertRaisesRegex(MarketDataError,'backwards'): validate(fixture(),requested=NOW+1000,observed=NOW)
    def test_contract_conflict(self):
        rows=[dict(symbol='BTC-USDT',currency='USDT',status=1),dict(symbol='BTC-USDT',currency='USDT',status=0)]
        with self.assertRaisesRegex(MarketDataError,'Conflicting'): active_contracts(rows)
    def test_contract_bad_snapshot(self):
        for rows in ([],None,[None],[dict(symbol='BTC-USDT',currency='USDC',status=1)],[dict(symbol='BTC-USDT',currency='USDT',status=True)]):
            with self.assertRaises(MarketDataError): active_contracts(rows)
    def test_api_response_validation(self):
        for payload in ([],{},dict(code=None,data=[]),dict(code=100410,data=[]),dict(code=0,data=None),dict(code=False,data=[])):
            response=Mock(status_code=200, headers={}); response.json.return_value=payload
            with patch.object(s,'_bingx_client',make_test_client()),patch.object(s,'get_session') as session:
                session.return_value.get.return_value=response
                with self.assertRaises(RuntimeError): s.bingx_get('/test')
        response=Mock(status_code=200, headers={}); response.json.return_value={'code':0,'data':[]}
        with patch.object(s,'_bingx_client',make_test_client()),patch.object(s,'get_session') as session:
            session.return_value.get.return_value=response
            self.assertEqual(s.bingx_get('/test'),[])
    def test_ticker_invalid_and_duplicate(self):
        rows=[{'symbol':'A-USDT','quoteVolume':'NaN'},{'symbol':'B-USDT','quoteVolume':'12'},{'symbol':'B-USDT','quoteVolume':'13'},{'symbol':'C-USDT','quoteVolume':'0'},None]
        with patch.object(s,'bingx_get',return_value=rows):
            data=s.get_24h_ticker_map()
        self.assertIsNone(data['A-USDT']['quoteVolume']);self.assertNotIn('B-USDT',data);self.assertEqual(data['C-USDT']['quoteVolume'],0)
    def test_price_validation(self):
        for payload in ({'symbol':'BAD-USDT','price':'1'},{'symbol':'X-USDT','price':'NaN'},[{'symbol':'X-USDT','price':'1'}]*2):
            with patch.object(s,'bingx_get',return_value=payload):
                with self.assertRaises(MarketDataError): s.get_latest_price('X-USDT')
    def test_bad_candles_never_reach_rsi(self):
        with patch.object(s,'get_klines',side_effect=MarketDataError('gap')),patch.object(s,'calculate_rsi') as rsi:
            self.assertEqual(s.scan_one_symbol('X-USDT'),[]);rsi.assert_not_called()
    def test_coverage_and_preserved_state(self):
        state={'zones':{'X-USDT|1h':'long'}}
        with patch.object(s,'get_crypto_usdt_contracts',return_value=['X-USDT']),patch.object(s,'get_24h_ticker_map',side_effect=RuntimeError('unavailable')),patch.object(s,'scan_one_timeframe',side_effect=MarketDataError('gap')),patch.object(s,'send_telegram_alert') as send,patch.object(s,'save_state'),self.assertLogs(level='INFO') as logs:
            s.scan_cycle(state)
        self.assertIn('validated 0/1',' '.join(logs.output));self.assertEqual(state['zones'],{'X-USDT|1h':'long'});send.assert_not_called()
    def test_yemen_clock(self):
        self.assertEqual(s.format_clock(0),'03:00 AM')

if __name__=='__main__': unittest.main()
