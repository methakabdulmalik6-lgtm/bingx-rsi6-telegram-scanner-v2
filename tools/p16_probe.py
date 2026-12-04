"""Isolated operational smoke tests. Never starts scanner.main or accesses production state.
Public market GETs only by default. Telegram test is explicitly opt-in and private-chat only.
"""
import argparse
import json
import os
import re
import sys
import tempfile
import time
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import requests
from scanner import get_active_usdt_contracts, get_24h_ticker_map, bingx_get, calculate_rsi, KLINE_LIMIT, RSI_LENGTH, LOCAL_TZ, _bingx_client
from market_data import validate_klines
from datetime import datetime
from session_state import initialize, seal, restore, NAMES
from state_store import latest, save_checkpoint, load_checkpoint


def capture_pair(symbol, tf):
    requested = time.time_ns() // 1_000_000
    raw = bingx_get('/openApi/swap/v3/quote/klines', {'symbol': symbol, 'interval': tf, 'limit': KLINE_LIMIT})
    observed = time.time_ns() // 1_000_000
    candles = validate_klines(raw, tf, min_count=RSI_LENGTH+1, limit=KLINE_LIMIT,
                             requested_ms=requested, observed_ms=observed)
    latest_candle = candles[-1]
    return {'symbol': symbol, 'timeframe': tf, 'rsi': calculate_rsi([c['close_decimal'] for c in candles]),
            'signal_price_decimal': latest_candle['close_decimal'], 'candle_time': latest_candle['time'],
            'candle_status': latest_candle['status'], 'candle_count': len(candles),
            'detected_at': datetime.now(LOCAL_TZ), 'requested_ms': requested, 'observed_ms': observed,
            'raw_candles': raw}


def market_probe(output, *, contracts=get_active_usdt_contracts, tickers=get_24h_ticker_map,
                 scan=capture_pair):
    start = time.monotonic()
    report = {'scope': 'public read-only sample, not full market coverage or chart parity',
              'contracts': None, 'pairs': [], 'errors': [], 'chart_parity': 'pending independent chart evidence'}
    try:
        active = contracts()
        report['contracts'] = len(active)
        chosen = [s for s in ('BTC-USDT', 'ETH-USDT', 'SOL-USDT') if s in active]
        if len(chosen) != 3:
            report['errors'].append('Expected reference contract missing')
        try:
            snapshot = tickers()
            report['ticker_rows'] = len(snapshot)
            report['ticker_sample'] = {s: bool(snapshot.get(s, {}).get('quoteVolume_decimal') is not None and snapshot.get(s, {}).get('quoteVolume_close_ms') is not None) for s in chosen}
            if not all(report['ticker_sample'].values()):
                report['errors'].append('Missing sample ticker volume/timestamp')
        except Exception as exc:
            report['errors'].append('Ticker: ' + type(exc).__name__)
        for symbol in chosen:
            for tf in ('1h', '1d'):
                t = time.monotonic()
                try:
                    row = scan(symbol, tf)
                    report['pairs'].append({k: row[k] for k in ('symbol','timeframe','rsi','signal_price_decimal','candle_time','candle_status','candle_count','requested_ms','observed_ms','raw_candles') } | {'seconds': round(time.monotonic()-t,3), 'observed_at': row['detected_at'].isoformat()})
                except Exception as exc:
                    report['errors'].append(f'{symbol} {tf}: {type(exc).__name__}')
    except Exception as exc:
        report['errors'].append('Contracts: ' + type(exc).__name__)
    report['seconds'] = round(time.monotonic()-start,3)
    report['api'] = _bingx_client.snapshot()
    report['sample_pass'] = len(report['pairs']) == 6 and not report['errors']
    output.write_text(json.dumps(report, indent=2, allow_nan=False)+'\n')
    print(json.dumps({**report, 'pairs': [{k:v for k,v in r.items() if k != 'raw_candles'} for r in report['pairs']]}, indent=2, allow_nan=False))
    return report['sample_pass']


# Public, deterministic fixture key ONLY for synthetic data; never real state.
FIXTURE_KEY = bytes(range(32))
FIXTURE_REPO = 'p16/synthetic'
FIXTURE_RUN = 16


def fixture_create(path):
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        initialize(root, 123456, '-1001234567890')
        save_checkpoint(root/NAMES[0], {'zones': {'BTC-USDT|1h':'long'}, 'scan_priority': [['ETH-USDT','1d']]})
        manual = load_checkpoint(root/NAMES[2])
        manual['manual']['records']['1'] = {'message_id':1,'status':'acknowledged','album':None,'ready_at':0,'attempts':1,'destination_id':20}
        save_checkpoint(root/NAMES[2], manual)
        path.write_bytes(seal(root, FIXTURE_KEY, FIXTURE_REPO, FIXTURE_RUN))


def fixture_verify(path):
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        restore(root, path.read_bytes(), FIXTURE_KEY, FIXTURE_REPO, FIXTURE_RUN)
        assert all((root/n).is_file() for n in NAMES)
        assert latest(root/NAMES[0])[1]['zones'] == {'BTC-USDT|1h':'long'}
        assert latest(root/NAMES[2])[1]['manual']['records']['1']['destination_id'] == 20
        assert latest(root/NAMES[2])[1]['manual']['owner'] == 123456
    print('Synthetic encrypted artifact restored and validated; production migration not tested.')


def telegram_probe(token, chat, *, session_factory=requests.Session):
    # No production token fallback, no channel/group destination, no polling or retries.
    if not re.fullmatch(r'[0-9]+:[A-Za-z0-9_-]{20,}', token or '') or not re.fullmatch(r'[1-9][0-9]{0,15}', chat or ''):
        raise ValueError('Separate test bot token and positive private test chat ID required')
    with session_factory() as s:
        s.trust_env = False
        def call(method, payload):
            try:
                r = s.post('https://api.telegram.org/bot'+token+'/'+method, json=payload,
                           timeout=(5,20), allow_redirects=False, verify=True)
                result = r.json()
                if r.status_code != 200 or result.get('ok') is not True:
                    raise ValueError('Telegram test request not confirmed')
                return result['result']
            except Exception:
                raise RuntimeError('Telegram test request failed or outcome uncertain; do not automatically retry') from None
        dest = call('getChat', {'chat_id': int(chat)})
        if dest.get('type') != 'private' or dest.get('id') != int(chat):
            raise ValueError('Refusing non-private or mismatched destination')
        start = time.monotonic()
        receipt = call('sendMessage', {'chat_id': int(chat), 'text': 'P16 TEST ONLY — connection check, not a trading signal.'})
        delay = time.monotonic()-start
        if receipt.get('chat',{}).get('id') != int(chat) or type(receipt.get('message_id')) is not int:
            raise ValueError('Send receipt not verified; do not retry automatically')
        edited = call('editMessageText', {'chat_id': int(chat), 'message_id': receipt['message_id'], 'text': f'P16 TEST ONLY — API ACK delay: {delay:.3f} sec. Not a trading signal.'})
        if not isinstance(edited,dict) or edited.get('message_id') != receipt['message_id']:
            raise ValueError('Edit receipt not verified')
    print(f'Private test message and edit confirmed; send ACK delay {delay:.3f}s. No VIP channel test.')


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('mode', choices=['market','fixture-create','fixture-verify','telegram-private'])
    p.add_argument('--output', type=Path, default=Path('p16_market.json'))
    a = p.parse_args()
    try:
        if a.mode == 'market':
            return 0 if market_probe(a.output) else 1
        if a.mode == 'fixture-create': fixture_create(a.output)
        elif a.mode == 'fixture-verify': fixture_verify(a.output)
        else: telegram_probe(os.getenv('P16_TEST_BOT_TOKEN'), os.getenv('P16_TEST_PRIVATE_CHAT_ID'))
        return 0
    except Exception as exc:
        print('P16 failed: '+type(exc).__name__, file=sys.stderr)
        return 1

if __name__ == '__main__':
    sys.exit(main())
