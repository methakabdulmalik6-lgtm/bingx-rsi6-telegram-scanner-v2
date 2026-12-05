"""Offline WebSocket protocol and merge regression tests."""
import gzip
import json
import unittest
from unittest.mock import patch
from tools.p184_hybrid_probe import decode_frame, parse_kline, merge_live, STEP, ws_stage, retry_open_mismatches
from market_data import MarketDataError
from rsi_engine import calculate_rsi

START=1700000000000
SYMBOL='BTC-USDT'

def candle(t,p='10'):
    return dict(time=t,open='10',high='20',low='5',close=p,volume='100')

def seed(status='Live'):
    return ([candle(START-i*STEP) for i in reversed(range(100))],status,{})

def message(t=START, symbol=SYMBOL, interval='1h'):
    return {'dataType':symbol+'@kline_'+interval,'data':{'s':symbol,'K':
        {'t':t,'T':t+STEP-1,'o':'10','h':'20','l':'5','c':'15','v':'101'}}}

def linear_message(t=START, symbol=SYMBOL, interval='1h'):
    return {'code':0,'s':symbol,'dataType':symbol+'@kline_'+interval,
            'data':[{'T':t,'o':'10','h':'20','l':'5','c':'15','v':'101'}]}

class HybridTests(unittest.TestCase):
    def test_gzip_ping(self):
        self.assertEqual(decode_frame(gzip.compress(b'Ping')),'Ping')
        self.assertEqual(decode_frame(gzip.compress(json.dumps(message()).encode())),message())
    def test_parse_and_merge_same_candle(self):
        symbol,raw=parse_kline(message(),{SYMBOL},START+500)
        self.assertEqual(symbol,SYMBOL)
        self.assertEqual(merge_live(seed(),raw,START+500),calculate_rsi(['10']*99+['15']))
    def test_wrong_symbol_and_frame(self):
        for msg in (message(symbol='ETH-USDT'),message(interval='1d')):
            with self.assertRaises(MarketDataError):parse_kline(msg,{SYMBOL},START+500)
    def test_stale_and_future(self):
        for t in (START-STEP,START+STEP):
            with self.assertRaises(MarketDataError):parse_kline(message(t),{SYMBOL},START+500)
    def test_rollover_requires_reconciliation(self):
        with self.assertRaisesRegex(MarketDataError,'reconciliation'):
            merge_live(seed(),candle(START+STEP),START+STEP+1)
        self.assertEqual(merge_live(seed('Closed'),candle(START+STEP),START+STEP+1),50)
    def test_wrong_ohlc(self):
        msg=message();msg['data']['K']['c']='30'
        with self.assertRaises(MarketDataError):parse_kline(msg,{SYMBOL},START+500)
    def test_invalid_close_time(self):
        msg=message();msg['data']['K']['T']=START+1
        with self.assertRaises(MarketDataError):parse_kline(msg,{SYMBOL},START+500)
    def test_no_synthetic_gap_fill(self):
        h, status, meta=seed();del h[50]
        with self.assertRaises(MarketDataError):merge_live((h,status,meta),candle(START),START+1)
    def test_mock_stream(self):
        import websocket
        class Clock:
            t=0
            def __call__(self):return self.t
        clock=Clock()
        class Socket:
            def __init__(self):self.frames=[];self.sent=[]
            def settimeout(self,x):pass
            def send(self,s):
                self.sent.append(s)
                if s!='Pong':
                    ident=json.loads(s)['id']
                    self.frames.extend([gzip.compress(b'Ping'),json.dumps({'id':ident,'code':0,'data':None}),json.dumps(linear_message())])
            def recv(self):
                clock.t+=0.1
                if self.frames:return self.frames.pop(0)
                raise websocket.WebSocketTimeoutException()
            def close(self,timeout=2):pass
        sock=Socket()
        result=ws_stage([SYMBOL],{SYMBOL:seed()},seconds=1,connect=lambda:sock,clock=clock,clock_ms=lambda:START+500)
        self.assertTrue(result['passed'],result)
        self.assertEqual(result['acks'],[SYMBOL])
        self.assertEqual(result['hybrid_validated'],[SYMBOL])
        self.assertIn('Pong',sock.sent)

    def test_linear_swap_list_and_open_timestamp(self):
        symbol, raw = parse_kline(linear_message(), {SYMBOL}, START+500)
        self.assertEqual((symbol,raw['time'],raw['close']),(SYMBOL,START,'15'))
        self.assertEqual(merge_live(seed(),raw,START+500),calculate_rsi(['10']*99+['15']))

    def test_linear_batch_selects_current_without_synthetic_history(self):
        msg=linear_message()
        msg['data'].insert(0,linear_message(START-STEP)['data'][0])
        self.assertEqual(parse_kline(msg,{SYMBOL},START+500)[1]['time'],START)

    def test_linear_rejects_wrong_frame_symbol_stale_and_duplicate(self):
        bad=[linear_message(symbol='ETH-USDT'),linear_message(interval='1d'),
             linear_message(START-STEP),linear_message(START+STEP)]
        dup=linear_message();dup['data']*=2;bad.append(dup)
        for msg in bad:
            with self.assertRaises(MarketDataError):
                parse_kline(msg,{SYMBOL},START+500)

    def test_linear_rejects_bad_row_and_mismatched_envelope(self):
        msg=linear_message();msg['data'][0]['c']='30'
        with self.assertRaises(MarketDataError):parse_kline(msg,{SYMBOL},START+500)
        msg=linear_message();msg['s']='ETH-USDT'
        with self.assertRaises(MarketDataError):parse_kline(msg,{SYMBOL,'ETH-USDT'},START+500)

    def test_open_mismatch_never_ignored(self):
        raw=candle(START,'15');raw['open']='11'
        with self.assertRaisesRegex(MarketDataError,'REST/WS open mismatch'):
            merge_live(seed(),raw,START+1)

    def test_targeted_reseed_then_full_cohort_retry(self):
        raw=candle(START,'15');raw['open']='11'
        selected=[SYMBOL,'ETH-USDT']
        seeds={s:seed() for s in selected}
        stage={'passed':False,'acks':selected,'updates':selected,'ping_count':1,'pong_count':1,
               'errors':{'MarketDataError: REST/WS open mismatch':1},
               'open_mismatches':{SYMBOL:{'last':{'rest':candle(START),'ws':raw,'observed_ms':START+1}}}}
        with patch('tools.p184_hybrid_probe.seed_history') as unused:
            from unittest.mock import Mock
            fresh=seed();fresh[0][-1]=raw
            reseed=Mock(return_value=fresh)
            rerun=Mock(return_value={'passed':True})
            rec=retry_open_mismatches(stage,selected,seeds,None,60,seed_fn=reseed,stage_fn=rerun,clock_ms=lambda:START+2)
            reseed.assert_called_once_with(None,SYMBOL)
            rerun.assert_called_once_with(selected,seeds,60)
            self.assertTrue(rec['comparison'][SYMBOL]['open_matches_previous_ws'])
            self.assertTrue(rec['retry']['passed'])

    def test_persistent_mismatch_not_certified(self):
        from unittest.mock import Mock
        raw=candle(START);raw['open']='11'
        stage={'passed':False,'acks':[SYMBOL],'updates':[SYMBOL],'ping_count':1,'pong_count':1,
               'errors':{'MarketDataError: REST/WS open mismatch':2},
               'open_mismatches':{SYMBOL:{'last':{'rest':candle(START),'ws':raw,'observed_ms':START+1}}}}
        rec=retry_open_mismatches(stage,[SYMBOL],{SYMBOL:seed()},None,60,
            seed_fn=Mock(return_value=seed()),stage_fn=Mock(return_value={'passed':False}),clock_ms=lambda:START+2)
        self.assertFalse(rec['comparison'][SYMBOL]['open_matches_previous_ws'])
        self.assertFalse(rec['retry']['passed'])
        stage['errors']['other']=1
        self.assertIsNone(retry_open_mismatches(stage,[SYMBOL],{},None,60))
