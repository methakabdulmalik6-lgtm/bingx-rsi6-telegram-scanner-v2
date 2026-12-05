"""Recovery must preserve strict 100-candle validation and the latest candle."""
import unittest

from market_data import MarketDataError, validate_klines
from tools.p182_history import recover_history


def fixture(interval):
    step = {'1h': 3_600_000}[interval]
    return [{'time': 1_700_000_000_000 + i * step, 'open': '1', 'high': '1',
             'low': '1', 'close': '1', 'volume': '1'} for i in range(100)]


class RecoveryTests(unittest.TestCase):
    def test_short_history_fetches_only_the_missing_window(self):
        candles = fixture('1h')
        short = candles[1:]
        calls = []

        def get(path, params):
            calls.append((path, params))
            return [candles[0]]

        params = {'symbol': 'BTC-USDT', 'interval': '1h', 'limit': 100}
        merged, report = recover_history(get, '/klines', params, short)
        self.assertEqual(merged, candles)
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0][1]['startTime'], candles[0]['time'])
        self.assertEqual(calls[0][1]['endTime'], candles[0]['time'])
        self.assertTrue(report['attempted'])

    def test_missing_internal_candle_is_fetched_and_oldest_dropped(self):
        candles = fixture('1h')
        missing = candles[50]
        short = candles[:50] + candles[51:]
        merged, report = recover_history(lambda path, params: [missing], '/klines',
                                         {'symbol': 'BTC-USDT', 'interval': '1h', 'limit': 100}, short)
        self.assertEqual(merged, candles)
        self.assertEqual(report['requested_start'], missing['time'])
        self.assertEqual(report['requested_end'], missing['time'])

    def test_empty_recovery_does_not_satisfy_strict_count(self):
        candles = fixture('1h')[:40]
        merged, report = recover_history(lambda path, params: [], '/klines',
                                         {'symbol': 'BTC-USDT', 'interval': '1h', 'limit': 100}, candles)
        self.assertTrue(report['attempted'])
        with self.assertRaisesRegex(MarketDataError, 'Not enough candles'):
            validate_klines(merged, '1h', min_count=100, limit=100,
                            requested_ms=2_000_000_000_000, observed_ms=2_000_000_000_000)

    def test_valid_history_does_not_trigger_an_extra_request(self):
        calls = []
        candles = fixture('1h')
        merged, report = recover_history(lambda *args: calls.append(args), '/klines',
                                         {'symbol': 'BTC-USDT', 'interval': '1h', 'limit': 100}, candles)
        self.assertEqual(merged, candles)
        self.assertFalse(report['attempted'])
        self.assertEqual(calls, [])

    def test_duplicate_original_timestamps_are_not_hidden(self):
        candles = fixture('1h')
        candles[1] = candles[0]
        merged, report = recover_history(lambda *args: self.fail('must not query'), '/klines',
                                         {'symbol': 'BTC-USDT', 'interval': '1h', 'limit': 100}, candles)
        self.assertFalse(report['attempted'])
        self.assertEqual(merged, candles)


if __name__ == '__main__':
    unittest.main()
