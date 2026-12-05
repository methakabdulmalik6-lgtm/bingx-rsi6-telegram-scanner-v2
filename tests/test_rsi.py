"""Independent exact-rational, expanded Wilder weighting reference; no network."""
import math
import random
import unittest
from fractions import Fraction
from unittest.mock import patch
from test_baseline import s
from rsi_engine import calculate_rsi


def reference(closes, length=6):
    p = [Fraction(str(x)) for x in closes]
    if len(p) <= length:
        return None
    delta = [b-a for a,b in zip(p,p[1:])]
    q = Fraction(length-1, length)
    k = len(delta)-length
    weights = [q**k / length]*length + [q**i / length for i in range(k-1,-1,-1)]
    up = sum(w*max(d,0) for w,d in zip(weights,delta))
    down = sum(w*max(-d,0) for w,d in zip(weights,delta))
    return float(100*up/(up+down)) if up+down else 50.0


def random_closes(seed, count):
    rng = random.Random(seed)
    p = 10000
    result = []
    for _ in range(count):
        p = max(1,p+rng.randint(-120,120))
        result.append(f'{p/100:.2f}')
    return result


class RsiTests(unittest.TestCase):
    def test_independent_reference_many_series(self):
        for seed in range(30):
            for count in (7, 20, 100, 200, 500):
                with self.subTest(seed=seed,count=count):
                    closes=random_closes(seed,count)
                    self.assertAlmostEqual(calculate_rsi(closes),reference(closes),delta=1e-11)
    def test_seed(self):
        self.assertAlmostEqual(calculate_rsi([10,12,11,13,12,14,13]), 100*6/9,delta=1e-12)
    def test_exact_seed_thresholds(self):
        for tf, threshold, up, down, expected in [('1h',5,1,19,'long'),('1h',98,49,1,'short')]:
            closes=[100,100+up,100+up-down]+[100+up-down]*4
            value=calculate_rsi(closes)
            self.assertEqual(value,threshold)
            self.assertEqual(s.get_signal(tf,value)[0],expected)
    def test_no_display_rounding_in_signal(self):
        for tf, low, high in [('1h',5,98)]:
            self.assertEqual(s.get_signal(tf,low+0.001)[0],None)
            self.assertEqual(s.get_signal(tf,high-0.001)[0],None)
            self.assertEqual(s.get_signal(tf,low-0.001)[0],'long')
            self.assertEqual(s.get_signal(tf,high+0.001)[0],'short')
    def test_bad_inputs(self):
        for bad in (0,-1,'NaN','Infinity',float('nan'),True,None,'bad'):
            with self.subTest(bad=bad),self.assertRaises(ValueError):
                calculate_rsi([1]*6+[bad])
    def test_invalid_length(self):
        for length in (0,-1,6.0,True):
            with self.assertRaises(ValueError): calculate_rsi([1]*10,length)
    def test_short_and_minimum(self):
        self.assertIsNone(calculate_rsi([1]*6))
        self.assertEqual(calculate_rsi([1]*7),50)
    def test_flat_policy(self): self.assertEqual(calculate_rsi(['0.00000001']*100),50)
    def test_extreme_valid_prices(self):
        for closes in ([1e308,1e-300]*50, [1e-300,2e-300]*50):
            value=calculate_rsi(closes)
            self.assertTrue(math.isfinite(value) and 0<=value<=100)
            self.assertAlmostEqual(value,reference(closes),delta=1e-11)
    def test_original_decimal_precision(self):
        closes=['1.0000000000000000001','1.0000000000000000002']*50
        self.assertAlmostEqual(calculate_rsi(closes),reference(closes),delta=1e-11)
        self.assertNotEqual(calculate_rsi(closes),50)
    def test_live_and_closed_same_snapshot_math(self):
        closes=random_closes(4,100)
        candles=[{'close':float(v),'close_decimal':v,'time':i,'status':'Closed'} for i,v in enumerate(closes)]
        for status in ('Live','Closed','Unknown'):
            candles[-1]['status']=status
            with patch.object(s,'get_klines',return_value=candles):
                rows=s.scan_one_symbol('X-USDT')
            self.assertEqual([row['timeframe'] for row in rows],['1h'])
            for row in rows:
                self.assertEqual(row['candle_status'],status)
                self.assertEqual(row['rsi'],reference(closes))
                self.assertEqual(row['rsi_history_status'],'requested_history')
    def test_short_history_marked_not_silently_excluded(self):
        candles=[{'close':i+1,'time':i,'status':'Live'} for i in range(7)]
        with patch.object(s,'get_klines',return_value=candles):
            rows=s.scan_one_symbol('X-USDT')
        self.assertEqual([row['timeframe'] for row in rows],['1h'])
        self.assertTrue(all(r['rsi']==100 and r['rsi_history_status']=='short_history' for r in rows))
    def test_live_last_price_changes_rsi(self):
        closes=random_closes(4,100)
        up=closes[:-1]+['200'];down=closes[:-1]+['1']
        self.assertGreater(calculate_rsi(up),calculate_rsi(down))
    def test_window_length_counterexample(self):
        closes=['100']*399+['110']*101
        self.assertEqual(calculate_rsi(closes[-100:]),50)
        self.assertEqual(calculate_rsi(closes[-200:]),100)
        self.assertEqual(calculate_rsi(closes),100)

if __name__=='__main__': unittest.main()
