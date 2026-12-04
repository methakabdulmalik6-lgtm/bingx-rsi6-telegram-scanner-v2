import contextlib
import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from tools import p17_market_probe as p
from market_data import MarketDataError, INTERVAL_MS
from test_market_data import fixture, NOW


def schedule(symbol='NCSKMSFT2USD-USDT', kind='nonCryptoStock', status='open'):
    return [{'symbol': symbol, 'contractType': kind, 'marketStatus': status}]

class P17Tests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(); self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / 'r.json'
        self.network = patch('requests.sessions.Session.request', side_effect=AssertionError('network forbidden'))
        self.network.start(); self.addCleanup(self.network.stop)
    def test_positive_schedule_beats_prefix(self):
        m=p.classify(['A-USDT','NCSX-USDT','BTC-USDT'],schedule('A-USDT'))
        self.assertEqual([m[s]['cohort'] for s in m],['confirmed_tradfi','unresolved_candidate','strict_unlisted'])
    def test_four_types_and_statuses(self):
        for k in p.TYPES:
            for s in p.STATUSES:
                self.assertEqual(p.classify(['A-USDT'],schedule('A-USDT',k,s))['A-USDT']['market_status'],s)
    def test_bad_schedule(self):
        for rows in (None,[],{},[None],schedule(kind='new'),schedule(status='new'),schedule(kind=[]),schedule()+schedule(status='pause')):
            with self.subTest(rows=rows), self.assertRaises(MarketDataError): p.classify(['BTC-USDT'],rows)
    def test_identical_duplicate(self):
        self.assertEqual(len(p.classify(['A-USDT'],schedule('A-USDT')*2)),1)
    def strict(self, rows, interval='1h', clock=None):
        return p.strict_scan('BTC-USDT',interval,get=lambda *a: rows,clock_ms=clock or (lambda:NOW+1000))
    def test_both_frames(self):
        for f in p.FRAMES:
            r=self.strict(fixture(f)[::-1],f)
            self.assertEqual((r['rsi'],r['candle_count'],r['candle_status']),(50,100,'Live'))
    def test_short_before_rsi(self):
        for n in (0,6,7,40,99):
            with patch.object(p.scanner,'calculate_rsi') as rsi:
                with self.assertRaisesRegex(MarketDataError,'Not enough candles'):
                    self.strict(fixture(count=n))
                rsi.assert_not_called()
    def test_gap_not_repaired(self):
        rows=fixture(); rows[0]['time']-=INTERVAL_MS['1h']
        with self.assertRaisesRegex(MarketDataError,'gap'): self.strict(rows)
    def test_duplicate(self):
        rows=fixture(); rows[0]=rows[1]
        with self.assertRaisesRegex(MarketDataError,'Duplicate'): self.strict(rows)
    def test_corrupt_price(self):
        rows=fixture(); rows[0]['close']='NaN'
        with self.assertRaises(MarketDataError): self.strict(rows)
    def test_stale(self):
        rows=fixture(); delta=2*INTERVAL_MS['1h']
        for row in rows: row['time']-=delta
        with self.assertRaisesRegex(MarketDataError,'Stale'): self.strict(rows)
    def test_boundary(self):
        rows=fixture(); end=rows[-1]['time']+INTERVAL_MS['1h']; clock=iter((end-1,end+1)).__next__
        with self.assertRaisesRegex(MarketDataError,'finality'): self.strict(rows,clock=clock)
    def run_case(self, mode='sample', sched=None, scan=None, symbols=None, tickers=None):
        symbols=symbols or ['BTC-USDT','NCSKMSFT2USD-USDT','NCFUNKNOWN-USDT']
        with contextlib.redirect_stdout(io.StringIO()), patch.object(p.scanner,'send_telegram_alert') as send, patch.object(p.scanner,'save_state') as save:
            ok=p.run_probe(self.path,mode,1,contracts=lambda:symbols,schedule=sched or schedule,
                tickers=tickers or (lambda:{s:{'quoteVolume_decimal':'0','quoteVolume_close_ms':1} for s in symbols}),
                scan=scan or (lambda s,f:{'symbol':s,'timeframe':f,'rsi':50,'candle_count':100}))
            send.assert_not_called();save.assert_not_called()
        return ok,json.loads(self.path.read_text())
    def test_sample_denominators(self):
        ok,r=self.run_case(); self.assertTrue(ok);self.assertEqual(r['expected_pairs'],6);self.assertEqual(r['validated_pairs'],2)
        self.assertEqual(r['selected_coverage_percent'],100);self.assertAlmostEqual(r['overall_coverage_percent'],100/3);self.assertFalse(r['full_market_validated'])
        self.assertEqual(sum(r['outcome_counts'].values()),6)
    def test_full_not_false_green(self):
        ok,r=self.run_case('full');self.assertFalse(ok);self.assertEqual(r['validated_pairs'],2)
    def test_classify_no_scan(self):
        ok,r=self.run_case('classify',scan=lambda *a:self.fail('no scan'));self.assertTrue(ok);self.assertEqual(r['validated_pairs'],0)
    def test_schedule_failure_accounted(self):
        ok,r=self.run_case(sched=lambda:[]);self.assertFalse(ok);self.assertEqual(r['outcome_counts'],{'classification_unavailable':6})
    def test_short_no_retry(self):
        def scan(*a): raise MarketDataError('Not enough candles: 40/100')
        ok,r=self.run_case(scan=scan);self.assertFalse(ok);self.assertEqual(r['pair_attempts'],2);self.assertEqual(r['outcome_counts']['insufficient_history'],2)
    def test_ticker_missing(self):
        ok,r=self.run_case(tickers=lambda:{});self.assertFalse(ok);self.assertEqual(r['ticker_missing_volume_or_timestamp'],['BTC-USDT'])
    def test_all_strict_full(self):
        ok,r=self.run_case('full',symbols=['BTC-USDT']);self.assertTrue(ok);self.assertTrue(r['full_market_validated'])
    def test_deadline_restored(self):
        before=p.scanner._session_deadline;self.run_case(sched=lambda:[]);self.assertEqual(p.scanner._session_deadline,before)
