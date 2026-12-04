"""Offline comparison with a user-captured BingX chart value. No credentials/network.
Run from repository root: python tools/compare_rsi.py capture.json
See docs/P04_rsi.md for the input schema and capture protocol.
"""
import argparse
import json
import sys
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from market_data import INTERVAL_MS, validate_klines, number, integer
from rsi_engine import calculate_rsi


def compare(capture):
    interval = capture['interval']
    if interval not in INTERVAL_MS or capture['price_source'] != 'close':
        raise ValueError('Expected 1h/1d and close price source')
    if integer(capture['rsi_length'], 'RSI length') != 6:
        raise ValueError('Expected RSI length 6')
    observed = integer(capture['observed_ms'], 'observed_ms')
    chart_time = integer(capture['chart_candle_time'], 'chart candle time')
    if capture['chart_status'] not in ('Live','Closed'):
        raise ValueError('Expected Live or Closed chart status')
    candles = validate_klines(capture['candles'], interval, min_count=7, limit=500,
                              requested_ms=observed, observed_ms=observed)
    # For a closed-candle comparison, cut off any later live candle.
    candles = [c for c in candles if c['time'] <= chart_time]
    if len(candles) < 7 or candles[-1]['time'] != chart_time:
        raise ValueError('Chart candle not present or insufficient matching history')
    latest = candles[-1]
    if latest['status'] != capture['chart_status']:
        raise ValueError('Chart and captured candle status do not match')
    number(capture['chart_close'], 'chart close')
    if Decimal(str(capture['chart_close'])) != Decimal(latest['close_decimal']):
        raise ValueError('Chart and captured close do not match')
    chart_rsi = number(capture['chart_rsi'], 'chart RSI', allow_zero=True)
    if chart_rsi > 100:
        raise ValueError('Chart RSI must be between 0 and 100')
    values = [c['close_decimal'] for c in candles]
    windows = {str(n): calculate_rsi(values[-n:]) for n in (100,200,500) if len(values)>=n}
    scanner = calculate_rsi(values[-100:])
    return {'symbol':capture['symbol'],'interval':interval,'chart_candle_time':chart_time,
            'chart_status':capture['chart_status'],'matched_history_count':len(values),
            'scanner_history_count':min(len(values),100),'scanner_rsi':scanner,'chart_rsi':chart_rsi,
            'absolute_difference':abs(scanner-chart_rsi),'within_0_01':abs(Decimal(str(scanner))-Decimal(str(chart_rsi)))<=Decimal('0.01'),
            'windows':windows,'note':'Numeric comparison only; independent capture provenance and identical market/chart settings must be verified by operator.'}


if __name__ == '__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('capture',type=Path)
    args=parser.parse_args()
    try:
        result=compare(json.loads(args.capture.read_text(encoding='utf-8')))
        print(json.dumps(result,indent=2))
        sys.exit(0 if result['within_0_01'] else 1)
    except (KeyError,TypeError,ValueError,RuntimeError,ArithmeticError,OSError) as exc:
        parser.exit(2,f'Invalid capture: {exc}\n')
