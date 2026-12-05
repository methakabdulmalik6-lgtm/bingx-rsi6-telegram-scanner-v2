import unittest
from unittest.mock import patch
from test_baseline import s
from tools.p183_scope import classify_crypto_scope
from market_data import MarketDataError

class ScopeTests(unittest.TestCase):
    def test_crypto_and_tradfi(self):
        schedule=[dict(symbol='NCCOGOLD2USD-USDT',contractType='nonCryptoCommodity',marketStatus='open'),
                  dict(symbol='NCSABC-USDT',contractType='nonCryptoStock',marketStatus='open')]
        symbols=['BTC-USDT','NCCOGOLD2USD-USDT','NCSABC-USDT','NCCUNKNOWN-USDT','XAG-USDT']
        m=classify_crypto_scope(symbols,schedule)
        self.assertEqual([k for k,v in m.items() if v['scope_class']=='crypto_candidate'],['BTC-USDT'])
        with patch.object(s,'get_active_usdt_contracts',return_value=symbols),patch.object(s,'bingx_get',return_value=schedule):
            self.assertEqual(s.get_crypto_usdt_contracts(),['BTC-USDT'])
    def test_empty_schedule_fails_closed(self):
        with self.assertRaises(MarketDataError):
            classify_crypto_scope(['BTC-USDT'],[])
    def test_daily_dispatch_disabled(self):
        state={'zones':{}}
        with patch.object(s,'send_telegram_alert') as send:
            self.assertEqual(s.process_scan_result(state,{'symbol':'BTC-USDT','timeframe':'1d'},{}),'out_of_scope')
            send.assert_not_called()

    def test_hourly_strategy_only(self):
        self.assertEqual(tuple(s.TIMEFRAMES), ('1h',))
        self.assertEqual(s.RSI_LENGTH, 6)
        self.assertEqual(s.get_signal('1h', 5)[0], 'long')
        self.assertEqual(s.get_signal('1h', 98)[0], 'short')
        self.assertIsNone(s.get_signal('1h', 5.0001)[0])
        self.assertIsNone(s.get_signal('1h', 97.9999)[0])

    def test_status_25_not_automatically_admitted(self):
        contracts=[dict(symbol='BTC-USDT',currency='USDT',status=1),
                   dict(symbol='ETH-USDT',currency='USDT',status=25),
                   dict(symbol='NCCOGOLD2USD-USDT',currency='USDT',status=1)]
        schedule=[dict(symbol='NCCOGOLD2USD-USDT',contractType='nonCryptoCommodity',marketStatus='open')]
        with patch.object(s,'bingx_get',side_effect=[contracts,schedule]):
            self.assertEqual(s.get_crypto_usdt_contracts(),['BTC-USDT'])

    def test_explicit_user_exclusions_even_if_active(self):
        from tools.p183_scope import USER_EXCLUDED
        self.assertEqual(USER_EXCLUDED, {
            'NCSKDECK2USD-USDT', 'ICEBERG-USDT', 'NAIWA-USDT',
            'ANSEM-USDT',
        })
        symbols=sorted(USER_EXCLUDED|{'BTC-USDT','TA-USDT'})
        schedule=[dict(symbol='NCSKDECK2USD-USDT',contractType='nonCryptoStock',marketStatus='open')]
        mapping=classify_crypto_scope(symbols,schedule)
        self.assertEqual({s for s,v in mapping.items() if v['scope_class']=='excluded_user'},USER_EXCLUDED)
        self.assertEqual(mapping['TA-USDT']['scope_class'],'crypto_candidate')
        with patch.object(s,'get_active_usdt_contracts',return_value=symbols),patch.object(s,'bingx_get',return_value=schedule):
            self.assertEqual(s.get_crypto_usdt_contracts(),['BTC-USDT','TA-USDT'])
