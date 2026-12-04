"""P05 transport tests with fake responses, no live network or Telegram."""
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import Mock, patch
from datetime import datetime, timezone
from email.utils import format_datetime

import requests
from bingx_client import BingXClient, BingXRequestError, retry_after_seconds
from market_data import MarketDataError
from test_baseline import s

KLINES = '/openApi/swap/v3/quote/klines'
PRICE = '/openApi/swap/v1/ticker/price'


def response(status=200, code=0, data=None, headers=None):
    r = Mock(status_code=status, headers=headers or {})
    r.json.return_value = {'code': code, 'data': [] if data is None else data}
    return r


class FakeTime:
    def __init__(self): self.now = 0.0
    def clock(self): return self.now
    def sleep(self, seconds):
        assert seconds >= 0
        self.now += seconds


class ClientTests(unittest.TestCase):
    def setUp(self):
        self.t = FakeTime()
        self.client = BingXClient('https://example.invalid', clock=self.t.clock, sleep=self.t.sleep)
        self.session = Mock()
        self.times = []
        self.calls = []
        self.outcomes = []
        def get(*args, **kwargs):
            self.times.append(self.t.now); self.calls.append((args, kwargs))
            item = self.outcomes.pop(0)
            if isinstance(item, Exception): raise item
            return item
        self.session.get.side_effect = get
        self.factory = lambda: self.session

    def run_get(self, path=KLINES): return self.client.get(self.factory, path, {'symbol':'X-USDT'})
    def test_success_and_no_hidden_redirect(self):
        self.outcomes = [response(data=[1])]
        self.assertEqual(self.run_get(), [1])
        self.assertEqual(self.calls[0][1], {'params':{'symbol':'X-USDT'},'timeout':(5,25),'allow_redirects':False})
    def test_spacing_across_endpoints(self):
        self.outcomes = [response(), response(), response()]
        self.run_get(); self.run_get(PRICE); self.run_get()
        self.assertEqual(self.times, [0,1.05,2.1])
    def test_rate_code_integer(self):
        self.outcomes = [response(code=100410),response()]
        self.run_get(); self.assertGreaterEqual(self.times[1],5)
        self.assertEqual(self.client.interval,2.1)
    def test_rate_code_string(self):
        self.outcomes = [response(code='100410'),response()]
        self.run_get(); self.assertEqual(self.client.snapshot()['rate_limited'],1)
    def test_429_retry_after(self):
        self.outcomes = [response(429,headers={'Retry-After':'12'}),response()]
        self.run_get(); self.assertGreaterEqual(self.times[1],12)
    def test_long_retry_after_deferred_across_paths(self):
        self.outcomes = [response(429,headers={'Retry-After':'120'}), response()]
        with self.assertRaisesRegex(BingXRequestError,'cooldown'): self.run_get()
        with self.assertRaisesRegex(BingXRequestError,'cooldown'): self.run_get(PRICE)
        self.assertEqual(len(self.times),1)
        self.t.sleep(120); self.run_get(PRICE)
        self.assertEqual(len(self.times),2)
        self.assertEqual(self.client.snapshot()['cooldown_skips'],2)
    def test_http_date_retry_after(self):
        stamp = format_datetime(datetime.fromtimestamp(1020, timezone.utc),usegmt=True)
        self.assertEqual(retry_after_seconds(stamp, lambda:1000),20)
    def test_invalid_retry_after(self):
        for value in [None,'invalid','nan','inf','-2']:
            self.assertEqual(retry_after_seconds(value),0)
    def test_timeout_and_connection_recovered(self):
        self.outcomes = [requests.exceptions.Timeout('secret'),requests.exceptions.ConnectionError('secret'),response()]
        self.run_get(); self.assertEqual(self.client.snapshot()['transient_errors'],2)
        self.assertGreaterEqual(self.times[1]-self.times[0],1.05)
        self.assertGreaterEqual(self.times[2]-self.times[1],2-1e-9)
    def test_http_transient_recovered(self):
        for code in (408,500,502,503,504):
            with self.subTest(code=code):
                self.outcomes=[response(code),response()]; self.run_get()
        self.assertEqual(self.client.snapshot()['retries'],5)
    def test_503_header_shared(self):
        self.outcomes=[response(503,headers={'Retry-After':'8'}),response()]
        self.run_get(); self.assertGreaterEqual(self.times[1],8)
    def test_permanent_http_no_retry(self):
        for code in (301,400,401,403,404):
            self.outcomes=[response(code)]
            with self.assertRaisesRegex(BingXRequestError,str(code)): self.run_get()
        self.assertEqual(len(self.times),5)
    def test_permanent_api_no_retry(self):
        self.outcomes=[response(code=100400)]
        with self.assertRaisesRegex(BingXRequestError,'100400'): self.run_get()
        self.assertEqual(len(self.times),1)
    def test_tls_no_retry_no_secret(self):
        self.outcomes=[requests.exceptions.SSLError('https://secret-token')]
        with self.assertRaises(BingXRequestError) as err: self.run_get()
        self.assertNotIn('secret-token',str(err.exception)); self.assertEqual(len(self.times),1)
    def test_bad_json_recovery(self):
        r=response();r.json.side_effect=ValueError('bad json')
        self.outcomes=[r,response()]; self.run_get()
        self.assertEqual(len(self.times),2)
    def test_missing_data_no_retry(self):
        r=response();r.json.return_value={'code':0,'data':None};self.outcomes=[r]
        with self.assertRaises(MarketDataError): self.run_get()
        self.assertEqual(len(self.times),1)
    def test_bounded_exhaustion(self):
        self.outcomes=[response(500) for _ in range(4)]
        with self.assertRaisesRegex(BingXRequestError,'500'): self.run_get()
        self.assertEqual(len(self.times),4); self.assertEqual(self.client.snapshot()['retries'],3)
        self.assertEqual(self.client.snapshot()['failed_requests'],1)
    def test_final_rate_error_still_protects_other_requests(self):
        self.outcomes=[response(code=100410) for _ in range(4)]+[response()]
        with self.assertRaises(BingXRequestError): self.run_get()
        last=self.times[-1];self.run_get(PRICE)
        self.assertGreaterEqual(self.times[-1]-last,40)
        self.assertEqual(self.client.interval,8.4)
    def test_gradual_recovery(self):
        self.outcomes=[response(code=100410),response()]+[response() for _ in range(19)]
        self.run_get()
        for _ in range(19): self.run_get()
        self.assertEqual(self.client.interval,1.05)
    def test_metrics(self):
        self.outcomes=[response(500),response(),response(404)]
        self.run_get()
        with self.assertRaises(BingXRequestError): self.run_get()
        stats=self.client.snapshot()
        self.assertEqual((stats['attempts'],stats['retries'],stats['successful_requests'],stats['failed_requests']),(3,1,1,1))
    def test_scanner_session_retries_disabled(self):
        with patch.object(s,'_thread_local',threading.local()):
            session=s.get_session()
            self.assertEqual(session.get_adapter('https://').max_retries.total,0)
            self.assertIs(s.get_session(),session)
            session.close()
    def test_scanner_routes_all_four_endpoints(self):
        with patch.object(s,'_bingx_client') as c:
            c.get.side_effect=[[],[],[],{'symbol':'X-USDT','price':'1'}]
            with self.assertRaises(MarketDataError): s.get_active_usdt_contracts()
            s.get_24h_ticker_map()
            with self.assertRaises(MarketDataError): s.get_klines('X-USDT','1h')
            s.get_latest_price('X-USDT')
            self.assertEqual([x.args[1] for x in c.get.call_args_list],['/openApi/swap/v2/quote/contracts','/openApi/swap/v2/quote/ticker',KLINES,PRICE])
    def test_concurrent_calls_serialized_and_paced(self):
        client=BingXClient('https://example.invalid');client.interval=.01
        starts=[];active=0;max_active=0;lock=threading.Lock()
        def get(*args,**kwargs):
            nonlocal active,max_active
            with lock:
                starts.append(time.monotonic());active+=1;max_active=max(active,max_active)
            time.sleep(.003)
            with lock: active-=1
            return response()
        session=Mock();session.get.side_effect=get
        with ThreadPoolExecutor(max_workers=20) as pool:
            results=list(pool.map(lambda i:client.get(lambda:session,KLINES if i%2 else PRICE),range(20)))
        self.assertEqual(results,[[]]*20);self.assertEqual(max_active,1)
        self.assertTrue(all(b-a>=.0095 for a,b in zip(starts,starts[1:])))
    def test_concurrent_cooldown_protects_waiting_workers(self):
        client=BingXClient('https://example.invalid');client.interval=.01
        # Test long cooldown without real wait; all waiting workers must fail closed.
        session=Mock();session.get.return_value=response(429,headers={'Retry-After':'120'})
        def worker(i):
            with self.assertRaises(BingXRequestError): client.get(lambda:session,KLINES if i%2 else PRICE)
        with ThreadPoolExecutor(max_workers=20) as pool: list(pool.map(worker,range(20)))
        self.assertEqual(session.get.call_count,1)
        self.assertEqual(client.snapshot()['cooldown_skips'],20)

if __name__ == '__main__': unittest.main()
