import contextlib
import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from tools import p171_scope_probe as p
from market_data import MarketDataError, INTERVAL_MS
from test_market_data import fixture, NOW

G='NCCOGOLD2USD-USDT'; S='NCCOXAG2USD-USDT'; O='NCCO1OILWTI2USD-USDT'; B='BTC-USDT'; A='NCSKMSFT2USD-USDT'

def row(s, kind='nonCryptoCommodity', status='open', sessions=None):
    return {'symbol':s,'contractType':kind,'marketStatus':status,'timeZone':'UTC+08:00',
            'sessions':sessions if sessions is not None else [{'startTime':NOW-1000000000,'endTime':NOW+1000000000,'type':'REGULAR'}]}

def contract(s, status=1, currency='USDT'):
    return {'symbol':s,'currency':currency,'status':status}

class ScopeTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory(); self.addCleanup(self.tmp.cleanup)
        self.path=Path(self.tmp.name)/'report.json'
        network=patch('requests.sessions.Session.request',side_effect=AssertionError('no network'))
        network.start();self.addCleanup(network.stop)
    def test_classification(self):
        m=p.classify_scope([G,S,O,B,A],[row(G),row(S),row(O),row(A,'nonCryptoStock')])
        self.assertEqual([m[s]['scope_class'] for s in [G,S,O,B,A]],['gold','silver','excluded_other_commodity','crypto_candidate','excluded_other_tradfi'])
    def test_all_registry(self):
        symbols=[s+'-USDT' for s in p.METALS|p.OTHER]
        m=p.classify_scope(symbols,[row(s) for s in symbols])
        self.assertEqual(sum(r['scope_class'] in p.IN_SCOPE for r in m.values()),23)
        self.assertEqual(sum(r['scope_class']=='other_metal' for r in m.values()),8)
        self.assertEqual(sum(r['scope_class']=='excluded_other_commodity' for r in m.values()),4)
    def test_other_metal_requires_commodity_schedule(self):
        symbol = 'NCCO724COPPER2USD-USDT'
        self.assertEqual(p.classify_scope([symbol], [row(symbol)])[symbol]['scope_class'], 'other_metal')
        self.assertEqual(p.classify_scope([symbol], [row(symbol, 'nonCryptoStock')])[symbol]['scope_class'], 'unresolved')
    def test_unknown_commodity_not_excluded(self):
        s='NCCONEWGOLD-USDT'; self.assertEqual(p.classify_scope([s],[row(s)])[s]['scope_class'],'unresolved')
    def test_missing_metal_schedule(self):
        self.assertEqual(p.classify_scope([G],[row(O)])[G]['scope_class'],'unresolved')
    def test_false_prefix(self):
        s='NCFXAUD2USD-USDT';self.assertEqual(p.classify_scope([s],[row(s,'nonCryptoForex')])[s]['scope_class'],'excluded_other_tradfi')
    def test_conflicting_type(self):
        self.assertEqual(p.classify_scope([G],[row(G,'nonCryptoStock')])[G]['scope_class'],'unresolved')
    def test_unlisted_alias(self):
        self.assertEqual(p.classify_scope(['XAU-USDT'],[row(O)])['XAU-USDT']['scope_class'],'unresolved')
    def test_tokenized_crypto_candidate(self):
        self.assertEqual(p.classify_scope(['XAUT-USDT'],[row(O)])['XAUT-USDT']['scope_class'],'crypto_candidate')
    def test_bad_schedule(self):
        for r in ([],None,[row(G,status='new')]):
            with self.assertRaises(MarketDataError):p.classify_scope([G],r)
    def test_closed_coverage(self):
        self.assertTrue(p.closed_interval(10,30,[(0,20,'NO_TRADING'),(20,40,'NO_TRADING')]))
        for sessions in ([(0,19,'NO_TRADING'),(20,40,'NO_TRADING')],[(0,20,'REGULAR'),(20,40,'NO_TRADING')],[(20,40,'NO_TRADING')]):
            self.assertFalse(p.closed_interval(10,30,sessions))
    def test_market_state(self):
        for status in ('close','pause'):
            self.assertEqual(p.metal_ready({'market_status':status},[(0,100,'REGULAR')],10),'market_closed_or_paused')
        self.assertEqual(p.metal_ready({'market_status':'open'},[(0,100,'NO_TRADING')],10),'calendar_not_regular_or_unknown')
    def test_calendar_schema(self):
        for sessions in ([],[{'startTime':2,'endTime':1,'type':'REGULAR'}],[{'startTime':0,'endTime':10,'type':'REGULAR'},{'startTime':9,'endTime':20,'type':'NO_TRADING'}]):
            with self.assertRaises(MarketDataError):p.sessions_for(G,[row(G,sessions=sessions)])
    def test_metal_strict_both_frames(self):
        for f in p.FRAMES:
            r=p.checked_metal_scan(G,f,[(NOW-1,NOW+10000,'REGULAR')],get=lambda *a:fixture(f),clock_ms=lambda:NOW+1000)
            self.assertEqual(r['candle_count'],100)
    def test_metal_short(self):
        with self.assertRaisesRegex(MarketDataError,'Not enough candles'):
            p.checked_metal_scan(G,'1h',[(NOW-1,NOW+10000,'REGULAR')],get=lambda *a:fixture(count=99),clock_ms=lambda:NOW+1000)
    def test_metal_gap_unknown(self):
        rows=fixture();rows[0]['time']-=INTERVAL_MS['1h']
        with self.assertRaisesRegex(MarketDataError,'unverified historical gap'):
            p.checked_metal_scan(G,'1h',[(NOW-1,NOW+10000,'REGULAR')],get=lambda *a:rows,clock_ms=lambda:NOW+1000)
    def test_metal_gap_documented_not_pass(self):
        rows=fixture();step=INTERVAL_MS['1h'];rows[0]['time']-=step
        with self.assertRaisesRegex(MarketDataError,'documented closure gap'):
            p.checked_metal_scan(G,'1h',[(rows[0]['time']+step,rows[1]['time'],'NO_TRADING'),(NOW-1,NOW+10000,'REGULAR')],get=lambda *a:rows,clock_ms=lambda:NOW+1000)
    def test_market_changes_during_request(self):
        with self.assertRaisesRegex(MarketDataError,'no longer regular'):
            p.checked_metal_scan(G,'1h',[(NOW-1,NOW+2000,'REGULAR')],get=lambda *a:fixture(),clock_ms=iter((NOW+1000,NOW+3000)).__next__)
    def run_case(self,mode='sample',rows=None,sched=None,scan=None):
        rows=rows if rows is not None else [contract(s) for s in (G,S,O,B,A)]
        sched=sched if sched is not None else [row(G),row(S),row(O),row(A,'nonCryptoStock')]
        with contextlib.redirect_stdout(io.StringIO()),patch.object(p.scanner,'send_telegram_alert') as send,patch.object(p.scanner,'save_state') as save:
            ok=p.run(self.path,mode,1,contracts=lambda:rows,schedule=lambda:sched,tickers=lambda:{r['symbol']:{'quoteVolume_decimal':'1','quoteVolume_close_ms':NOW} for r in rows},scan=scan or (lambda s,f:{'symbol':s,'timeframe':f,'rsi':50}),now_ms=NOW)
            send.assert_not_called();save.assert_not_called()
        return ok,json.loads(self.path.read_text())
    def test_sample_denominator(self):
        ok,r=self.run_case();self.assertTrue(ok);self.assertEqual((r['expected_pairs'],r['scope_expected_pairs'],r['validated_pairs'],r['metal_validated_pairs']),(10,6,6,4));self.assertFalse(r['full_scope_validated'])
    def test_closed_not_success(self):
        ok,r=self.run_case(sched=[row(G,status='close'),row(S),row(O),row(A,'nonCryptoStock')]);self.assertTrue(ok);self.assertEqual(r['scope_expected_pairs'],6);self.assertEqual(r['validated_pairs'],4);self.assertFalse(r['provisional_full_scope_scan'])
    def test_unknown_in_full(self):
        ok,r=self.run_case('full',rows=[contract(G),contract(B),contract('NCCONEW-USDT')],sched=[row(G),row('NCCONEW-USDT')]);self.assertFalse(ok);self.assertEqual(r['unresolved_pairs'],2)
    def test_status_and_currency(self):
        ok,r=self.run_case('classify',rows=[contract(G),contract(B),contract('A-USDT',25),contract('I-USDT',0),contract('X-USDC',currency='USDC')],sched=[row(G)]);self.assertTrue(ok);self.assertEqual(r['contracts'],2);self.assertEqual(r['non_active_or_undocumented_usdt'],[['A-USDT',25],['I-USDT',0]])
    def test_schedule_failure_retains_denominator(self):
        ok,r=self.run_case(sched=[]);self.assertFalse(ok);self.assertEqual(r['outcome_counts'],{'classification_unavailable':10})
    def test_classify_no_requests_for_candles(self):
        ok,r=self.run_case('classify',scan=lambda *a:self.fail('no scans'));self.assertTrue(ok);self.assertEqual(r['selected_pairs'],0)
    def test_unattempted_scope_not_false_green(self):
        ok,r=self.run_case('full',scan=lambda *a: (_ for _ in ()).throw(MarketDataError('Not enough candles: 40/100')));self.assertFalse(ok);self.assertEqual(r['validated_pairs'],0)
