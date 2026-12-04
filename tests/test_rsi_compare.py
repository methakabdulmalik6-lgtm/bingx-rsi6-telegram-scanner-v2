import unittest
from tools.compare_rsi import compare
from test_market_data import fixture, NOW


class ComparisonTests(unittest.TestCase):
    def capture(self):
        rows=fixture()
        return dict(symbol='TEST-USDT',interval='1h',price_source='close',rsi_length=6,
                    observed_ms=NOW+1000,chart_candle_time=rows[-1]['time'],chart_status='Live',
                    chart_close='11',chart_rsi=50,candles=rows)
    def test_numeric_match(self):
        self.assertTrue(compare(self.capture())['within_0_01'])
    def test_numeric_mismatch(self):
        data=self.capture();data['chart_rsi']=49
        self.assertFalse(compare(data)['within_0_01'])
    def test_wrong_close(self):
        data=self.capture();data['chart_close']=10
        with self.assertRaises(ValueError):compare(data)
    def test_wrong_status(self):
        data=self.capture();data['chart_status']='Closed'
        with self.assertRaises(ValueError):compare(data)
    def test_closed_chart_excludes_live(self):
        data=self.capture();data['chart_candle_time']=data['candles'][-2]['time'];data['chart_status']='Closed'
        self.assertEqual(compare(data)['scanner_history_count'],99)
    def test_wrong_length(self):
        data=self.capture();data['rsi_length']=14
        with self.assertRaises(ValueError):compare(data)
