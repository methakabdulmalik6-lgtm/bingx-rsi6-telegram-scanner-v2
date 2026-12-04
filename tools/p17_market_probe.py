"""P17 read-only classification and strict-history pilot. No dispatch or state writes."""
import argparse
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import scanner
from market_data import MarketDataError, validate_klines, symbol_text
from scan_engine import scan_pairs

SCHEDULE = '/openApi/swap/v1/quote/tradingSchedule'
TYPES = {'nonCryptoForex', 'nonCryptoCommodity', 'nonCryptoStock', 'nonCryptoStockIndex'}
STATUSES = {'open', 'close', 'pause'}
FRAMES = ('1h', '1d')
PREFIXES = ('NCS', 'NCF', 'NCC')  # suspicion only, never confirmed asset classification


def classify(symbols, schedule):
    """Positive schedule matches confirm TradFi; absence never proves crypto."""
    if not isinstance(schedule, list) or not schedule:
        raise MarketDataError('Empty or invalid TradFi schedule; classification unavailable')
    known = {}
    for row in schedule:
        if not isinstance(row, dict):
            raise MarketDataError('Invalid TradFi schedule row')
        symbol = symbol_text(row.get('symbol'))
        kind, status = row.get('contractType'), row.get('marketStatus')
        if not isinstance(kind, str) or kind not in TYPES or not isinstance(status, str) or status not in STATUSES:
            raise MarketDataError('Unknown TradFi type or market status')
        entry = {'contract_type': kind, 'market_status': status}
        if symbol in known and known[symbol] != entry:
            raise MarketDataError('Conflicting TradFi schedule rows')
        known[symbol] = entry
    result = {}
    for symbol in symbols:
        if symbol in known:
            result[symbol] = {'cohort': 'confirmed_tradfi', **known[symbol]}
        elif symbol.startswith(PREFIXES):
            result[symbol] = {'cohort': 'unresolved_candidate'}
        else:
            result[symbol] = {'cohort': 'strict_unlisted'}
    return result


def strict_scan(symbol, timeframe, *, get=None, clock_ms=None):
    """Require 100 genuine consecutive candles before calculating RSI."""
    get = get or scanner.bingx_get
    clock_ms = clock_ms or (lambda: time.time_ns() // 1_000_000)
    requested = clock_ms()
    raw = get('/openApi/swap/v3/quote/klines', {'symbol': symbol, 'interval': timeframe, 'limit': scanner.KLINE_LIMIT})
    candles = validate_klines(raw, timeframe, min_count=scanner.KLINE_LIMIT,
                              limit=scanner.KLINE_LIMIT, requested_ms=requested, observed_ms=clock_ms())
    if candles[-1]['status'] == 'Unknown':
        raise MarketDataError('Candle boundary finality unknown')
    return {'symbol': symbol, 'timeframe': timeframe,
            'rsi': scanner.calculate_rsi([c['close_decimal'] for c in candles]),
            'candle_count': len(candles), 'candle_time': candles[-1]['time'],
            'candle_status': candles[-1]['status'], 'signal_price_decimal': candles[-1]['close_decimal']}


def reason_group(reason):
    if 'Not enough candles' in reason:
        return 'insufficient_history'
    if 'Candle gap' in reason:
        return 'gap_unverified'
    if 'Stale candle' in reason:
        return 'stale_history'
    if 'finality unknown' in reason:
        return 'boundary_unknown'
    if 'BingX' in reason:
        return 'api_or_deferred'
    return 'other_validation_failure'


def run_probe(output, mode='sample', minutes=15, *, contracts=None, schedule=None, tickers=None, scan=None):
    if mode not in ('classify', 'sample', 'full') or not 1 <= minutes <= 90:
        raise ValueError('Invalid probe mode or time budget')
    started = time.monotonic()
    deadline = started + minutes * 60
    old = scanner._session_deadline
    result = {'scope': 'P17 isolated read-only pilot, no production changes', 'mode': mode,
              'started_at': datetime.now(timezone.utc).isoformat(), 'errors': [], 'pairs': [],
              'expected_pairs': 0, 'validated_pairs': 0, 'full_market_validated': False}
    scanner._session_deadline = deadline
    try:
        symbols = tuple(sorted(set((contracts or scanner.get_active_usdt_contracts)())))
        if not symbols:
            raise MarketDataError('Empty active snapshot')
        result['contracts'] = len(symbols)
        result['expected_pairs'] = len(symbols) * len(FRAMES)
        # Initialize every pair before classification: failures cannot disappear from denominator.
        pairs = {(s, f): {'symbol': s, 'timeframe': f, 'outcome': 'classification_unavailable'}
                 for s in symbols for f in FRAMES}
        result['pairs'] = list(pairs.values())
        mapping = classify(symbols, (schedule or (lambda: scanner.bingx_get(SCHEDULE)))())
        result['classification_counts'] = {c: sum(v['cohort'] == c for v in mapping.values())
                                            for c in ('confirmed_tradfi', 'unresolved_candidate', 'strict_unlisted')}
        eligible = tuple(s for s in symbols if mapping[s]['cohort'] == 'strict_unlisted')
        chosen = () if mode == 'classify' else eligible if mode == 'full' else tuple(dict.fromkeys(
            [s for s in ('BTC-USDT', 'ETH-USDT', 'SOL-USDT') if s in eligible] + list(eligible[:7])))
        for (s, f), entry in pairs.items():
            entry.update(mapping[s])
            entry['outcome'] = {'confirmed_tradfi': 'tradfi_calendar_review_pending',
                                'unresolved_candidate': 'classification_pending',
                                'strict_unlisted': 'not_selected' if s not in chosen else 'not_attempted'}[mapping[s]['cohort']]
        result['selected_pairs'] = len(chosen) * len(FRAMES)
        result['strict_unlisted_pairs'] = len(eligible) * len(FRAMES)
        if chosen:
            try:
                snapshot = (tickers or scanner.get_24h_ticker_map)()
                result['ticker_missing_volume_or_timestamp'] = [s for s in chosen if
                    snapshot.get(s, {}).get('quoteVolume_decimal') is None or
                    snapshot.get(s, {}).get('quoteVolume_close_ms') is None]
            except Exception as exc:
                result['errors'].append('Ticker: ' + type(exc).__name__)
                result['ticker_missing_volume_or_timestamp'] = list(chosen)
            report = scan_pairs(chosen, FRAMES, scan or strict_scan, max_workers=scanner.MAX_WORKERS,
                                deadline=deadline, cooldown_remaining=lambda: scanner._bingx_client.snapshot()['cooldown_remaining_seconds'])
            for pair, entry in pairs.items():
                if pair in report.results:
                    entry.update(report.results[pair], outcome='validated')
                elif pair in report.failures:
                    reason = report.failures[pair].reason
                    entry.update(outcome=reason_group(reason), reason=reason)
                if pair in report.attempts:
                    entry['attempts'] = report.attempts[pair]
            result.update(attempted_pairs=len(report.attempts), pair_attempts=sum(report.attempts.values()),
                          stop_reason=report.stop_reason or 'none')
        result['validated_pairs'] = sum(p['outcome'] == 'validated' for p in pairs.values())
        result['full_market_validated'] = result['expected_pairs'] > 0 and result['validated_pairs'] == result['expected_pairs']
        result['overall_coverage_percent'] = 100 * result['validated_pairs'] / result['expected_pairs']
        result['selected_coverage_percent'] = 100 * result['validated_pairs'] / result['selected_pairs'] if result['selected_pairs'] else None
        result['strict_unlisted_coverage_percent'] = 100 * result['validated_pairs'] / result['strict_unlisted_pairs'] if result['strict_unlisted_pairs'] else None
    except Exception as exc:
        result['errors'].append('Probe: ' + type(exc).__name__)
    finally:
        scanner._session_deadline = old
        result['outcome_counts'] = {k: sum(p['outcome'] == k for p in result['pairs']) for k in sorted({p['outcome'] for p in result['pairs']})}
        result['api'] = scanner._bingx_client.snapshot()
        result['elapsed_seconds'] = round(time.monotonic() - started, 3)
        result['finished_at'] = datetime.now(timezone.utc).isoformat()
        output.write_text(json.dumps(result, indent=2, allow_nan=False) + '\n', encoding='utf-8')
    print(json.dumps({k: v for k, v in result.items() if k != 'pairs'}, indent=2))
    # Classification success is not scan success. Pilot success is not full coverage.
    return not result['errors'] and 'classification_counts' in result and (mode == 'classify' or
        (result.get('selected_pairs', 0) > 0 and result['validated_pairs'] == result['selected_pairs'] and
         not result.get('ticker_missing_volume_or_timestamp') and (mode != 'full' or result['full_market_validated'])))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--mode', choices=('classify', 'sample', 'full'), default='sample')
    parser.add_argument('--minutes', type=int, default=15)
    parser.add_argument('--output', type=Path, default=Path('p17_market.json'))
    args = parser.parse_args()
    sys.exit(0 if run_probe(args.output, args.mode, args.minutes) else 1)
