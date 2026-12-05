"""P18 offline tests: transport timing, bounded failure and scope accounting."""
import contextlib
import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from bingx_client import BingXClient, BingXRequestError
from tools import p18_speed_probe as p
from test_bingx_client import FakeTime, response
from test_p171_scope_probe import row, contract, G, S, O, B, A, NOW
from test_market_data import fixture
from market_data import MarketDataError


class PacingTests(unittest.TestCase):
    def setup_client(self, cls=p.P18Client, latency=.30, responses=()):
        t=FakeTime(); c=cls('https://example.invalid',clock=t.clock,sleep=t.sleep)
        times=[]; session=Mock(); replies=iter(responses)
        def request(*a,**k):
            times.append(t.now); t.sleep(latency); return next(replies)
        session.get.side_effect=request
        return t,c,times,lambda:session

    def test_same_floor_less_idle(self):
        elapsed=[]
        for cls in (BingXClient,p.P18Client):
            t,c,starts,fac=self.setup_client(cls,responses=[response() for _ in range(20)])
            for _ in range(20): c.get(fac,'/test')
            self.assertTrue(all(b-a>=1.05-1e-8 for a,b in zip(starts,starts[1:])))
            elapsed.append(t.now)
        self.assertLess(elapsed[1],elapsed[0]); self.assertAlmostEqual(elapsed[0]-elapsed[1],19*.3)

    def test_slow_transport_never_overlaps(self):
        t,c,starts,fac=self.setup_client(latency=2,responses=[response(),response()])
        c.get(fac,'/a');c.get(fac,'/b');self.assertEqual(starts,[0,2])

    def test_rate_limit_and_retry(self):
        t,c,starts,fac=self.setup_client(responses=[response(code=100410),response()])
        c.get(fac,'/a');self.assertGreaterEqual(starts[1]-starts[0],5.3-1e-8)
        self.assertEqual(c.snapshot()['retries'],1);self.assertEqual(c.interval,1.30)

    def test_retry_after_long(self):
        t,c,starts,fac=self.setup_client(responses=[response(429,headers={'Retry-After':'120'})])
        with self.assertRaises(BingXRequestError):c.get(fac,'/a')
        with self.assertRaises(BingXRequestError):c.get(fac,'/b')
        self.assertEqual(len(starts),1)

    def test_gradual_recovery(self):
        t, client, _, factory = self.setup_client(latency=0, responses=[response()] * 40)
        client.interval = 1.30
        for _ in range(client.RECOVERY_SUCCESSES - 1):
            client.get(factory, '/test')
        self.assertAlmostEqual(client.interval, 1.30)
        client.get(factory, '/test')
        self.assertAlmostEqual(client.interval, client.BASE_INTERVAL)
        for _ in range(client.RECOVERY_SUCCESSES):
            client.get(factory, '/test')
        self.assertEqual(client.interval, client.BASE_INTERVAL)

    def test_repeated_limits_respect_retry_after_and_spacing_cap(self):
        replies = [response(429, headers={'Retry-After': '12'}), response()] * 10
        _, client, starts, factory = self.setup_client(responses=replies)
        for _ in range(10):
            client.get(factory, '/test')
        self.assertEqual(client.interval, 2.5)
        self.assertEqual(client.snapshot()['retries'], 10)
        for limited, retried in zip(starts[::2], starts[1::2]):
            self.assertGreaterEqual(retried - limited, 12.3 - 1e-8)

    def test_historical_request_count_with_intermittent_throttling(self):
        # P18 originally had three discovery reads, 1,102 pairs and 23 limits.
        replies = [response()] * 1105
        for index in reversed(range(25, 25 * 24, 25)):
            replies.insert(index, response(code=100410))
        elapsed, client, starts, factory = self.setup_client(responses=replies)
        for _ in range(1105):
            client.get(factory, '/test')
        self.assertEqual(client.snapshot()['code_100410'], 23)
        self.assertLess(elapsed.now, 3600)
        self.assertGreaterEqual(min(b - a for a, b in zip(starts, starts[1:])), 1.05 - 1e-8)

    def test_deadline_no_second_transport(self):
        t,c,starts,fac=self.setup_client(responses=[response(),response()])
        c.get(fac,'/a')
        with self.assertRaises(BingXRequestError):c.get(fac,'/b',stop_requested=lambda:t.now>=.8)
        self.assertEqual(len(starts),1)

    def test_permanent_error_not_retried(self):
        t,c,starts,fac=self.setup_client(responses=[response(code=109415)])
        with self.assertRaises(BingXRequestError):c.get(fac,'/a')
        self.assertEqual(len(starts),1)

    def test_four_attempt_limit(self):
        t,c,starts,fac=self.setup_client(responses=[response(500) for _ in range(4)])
        with self.assertRaises(BingXRequestError):c.get(fac,'/a')
        self.assertEqual(len(starts),4)


class ScopeBenchmarkTests(unittest.TestCase):
    def setUp(self):
        tmp=tempfile.TemporaryDirectory();self.addCleanup(tmp.cleanup);self.path=Path(tmp.name)/'report.json'
        net=patch('requests.sessions.Session.request',side_effect=AssertionError('offline only'));net.start();self.addCleanup(net.stop)
    def run_case(self, *, rows=None,sched=None,mode='full',kline=None,tickers=None, advance=0, crypto_hourly=False):
        rows=rows if rows is not None else [contract(s) for s in (B,G,S,O,A)]
        sched=sched if sched is not None else [row(G),row(S),row(O),row(A,'nonCryptoStock')]
        t=FakeTime();client=p.P18Client('https://example.invalid',clock=t.clock,sleep=t.sleep);calls=[]
        def get(path,params=None):
            calls.append((path,params))
            if path==p.p.CONTRACTS:return rows
            if path==p.p.p17.SCHEDULE:return sched
            if path.endswith('/ticker'):return tickers if tickers is not None else [{'symbol':r['symbol'],'quoteVolume':'1','closeTime':NOW} for r in rows]
            t.sleep(advance)
            return kline(params) if kline else fixture(params['interval'])
        with contextlib.redirect_stdout(io.StringIO()),patch.object(p.p.scanner,'send_telegram_alert') as send,patch.object(p.p.scanner,'save_state') as save:
            ok=p.run(self.path,mode=mode,minutes=1,client=client,get=get,clock=t.clock,now_ms=lambda:NOW+1000,crypto_hourly=crypto_hourly)
            send.assert_not_called();save.assert_not_called()
        return ok,json.loads(self.path.read_text()),calls
    def test_scope_and_full(self):
        ok,r,c=self.run_case();self.assertTrue(ok);self.assertEqual(r['scope_expected_pairs'],6);self.assertEqual(r['validated_pairs'],6);self.assertEqual(len(c),9)
        self.assertFalse(r['production_ready']);self.assertFalse(r['classification_certified']);self.assertFalse(r['chart_parity_certified'])
    def test_short_no_retry(self):
        ok,r,c=self.run_case(kline=lambda q:fixture(q['interval'],count=40));self.assertFalse(ok);self.assertEqual(len(c),9);self.assertEqual(r['outcome_counts']['insufficient_history'],6);self.assertTrue(r['selected_history_complete']);self.assertEqual(r['selected_history_coverage_percent'],100);self.assertEqual(r['scope_coverage_percent'],0)
    def test_gap_not_retried(self):
        def bad(q):
            f=fixture(q['interval']);f[0]['time']-=2*86400000;return f
        ok,r,c=self.run_case(kline=bad);self.assertFalse(ok);self.assertEqual(len(c),9);self.assertEqual(r['validated_pairs'],0)
    def test_closed_not_counted(self):
        ok,r,c=self.run_case(sched=[row(G,status='close'),row(S),row(O),row(A,'nonCryptoStock')]);self.assertFalse(ok);self.assertEqual(r['scope_expected_pairs'],6);self.assertEqual(r['validated_pairs'],4);self.assertEqual(r['outcome_counts']['market_closed_or_paused'],2)
    def test_status_25_audit(self):
        missing='NCCOXAGEUR2USD-USDT';rs=[contract(B),contract(G),contract(missing,25)];rs[-1]['apiStateOpen']='false'
        ok,r,c=self.run_case(rows=rs,sched=[row(G)]);self.assertTrue(ok);self.assertEqual(r['status_evidence'][0]['status'],25);self.assertTrue(r['status_evidence'][0]['known_metal_registry']);self.assertEqual(r['status_evidence'][0]['apiStateOpen'],'false')
        self.assertNotIn(missing,[q['symbol'] for _,q in c if q])
    def test_unknown_commodity(self):
        u='NCCONEW-USDT';ok,r,c=self.run_case(rows=[contract(B),contract(u)],sched=[row(u)]);self.assertFalse(ok);self.assertEqual(r['unresolved_pairs'],2)
    def test_deadline(self):
        ok,r,c=self.run_case(advance=31);self.assertFalse(ok);self.assertEqual(r['stop_reason'],'deadline');self.assertEqual(r['attempted_pairs'],2);self.assertEqual(r['outcome_counts']['not_attempted'],4);self.assertEqual(r['history_received_pairs'],2);self.assertFalse(r['selected_history_complete'])
    def test_ticker_missing(self):
        ok,r,c=self.run_case(tickers=[]);self.assertFalse(ok);self.assertEqual(len(r['ticker_missing']),3)
    def test_schedule_failure(self):
        ok,r,c=self.run_case(sched=[]);self.assertFalse(ok);self.assertEqual(r['outcome_counts']['classification_unavailable'],10)
    def test_sample_not_full(self):
        rs=[contract(B),contract(G)]+[contract(f'COIN{i}-USDT') for i in range(12)]
        ok,r,c=self.run_case(rows=rs,sched=[row(G)],mode='sample');self.assertTrue(ok);self.assertEqual(r['selected_pairs'],22);self.assertEqual(r['scope_expected_pairs'],28);self.assertFalse(r['provisional_full_scope_scan'])
    def test_duplicate_ticker_rejected(self):
        r={'symbol':B,'quoteVolume':'1','closeTime':NOW};self.assertEqual(p.ticker_valid([r,r]),set())
    def test_systemic_circuit(self):
        def fail(q):raise BingXRequestError('BingX test',systemic=True)
        ok,r,c=self.run_case(kline=fail);self.assertFalse(ok);self.assertEqual(r['stop_reason'],'systemic_failures');self.assertEqual(r['attempted_pairs'],4)

    def test_p183_crypto_only_hourly(self):
        ok,r,c=self.run_case(crypto_hourly=True)
        self.assertTrue(ok)
        self.assertEqual(r['scope_expected_pairs'],1)
        self.assertEqual(r['validated_pairs'],1)
        self.assertEqual(set(r['timeframes']),{'1h'})
        self.assertEqual([(q['symbol'],q['interval']) for path,q in c if path.endswith('/klines')],[(B,'1h')])
        self.assertFalse(r['classification_certified'])

if __name__=='__main__':unittest.main()
