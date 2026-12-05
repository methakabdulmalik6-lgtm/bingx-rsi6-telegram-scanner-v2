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
