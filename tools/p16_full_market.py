"""P16 read-only full-market coverage test; no dispatch or production state."""
import argparse
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import scanner
from scan_engine import scan_pairs


def run_probe(output, minutes=90, *, contracts=None, tickers=None, scan=None):
    if not 1 <= minutes <= 90:
        raise ValueError('Duration must be between 1 and 90 minutes')
    start = time.monotonic()
    deadline = start + 60 * minutes
    result = {'scope': 'read-only full-market attempt; no Telegram or production state',
              'started_at': datetime.now(timezone.utc).isoformat(),
              'contracts': 0, 'expected_pairs': 0, 'validated_pairs': 0,
              'errors': [], 'full_coverage': False}
    old_deadline = scanner._session_deadline
    scanner._session_deadline = deadline
    try:
        symbols = tuple(sorted(set((contracts or scanner.get_active_usdt_contracts)())))
        if not symbols:
            raise ValueError('Empty active contract snapshot')
        frames = ('1h', '1d')
        result.update(contracts=len(symbols), expected_pairs=len(symbols)*len(frames))
        try:
            snapshot = (tickers or scanner.get_24h_ticker_map)()
            missing = [s for s in symbols if snapshot.get(s, {}).get('quoteVolume_decimal') is None
                       or snapshot.get(s, {}).get('quoteVolume_close_ms') is None]
            result.update(ticker_rows=len(snapshot), ticker_missing_volume_or_timestamp=missing)
        except Exception as exc:
            result['errors'].append('Ticker snapshot: ' + type(exc).__name__)
            result['ticker_missing_volume_or_timestamp'] = list(symbols)
        report = scan_pairs(symbols, frames, scan or scanner.scan_one_timeframe,
                            max_workers=scanner.MAX_WORKERS, deadline=deadline,
                            cooldown_remaining=lambda: scanner._bingx_client.snapshot()['cooldown_remaining_seconds'])
        short = [list(p) for p, row in report.results.items() if row.get('candle_count', 0) < scanner.KLINE_LIMIT]
        result.update(validated_pairs=len(report.results), coverage_percent=report.coverage,
                      attempted_pairs=len(report.attempts), pair_attempts=sum(report.attempts.values()),
                      first_pass_successes=report.first_pass_successes, recovered=report.recovered,
                      missing_pairs=[{'symbol':p[0], 'timeframe':p[1],
                                      'reason':report.failures[p].reason if p in report.failures else 'not attempted'}
                                     for p in report.missing],
                      unattempted_pairs=[list(p) for p in report.unattempted],
                      short_history_pairs=short, stop_reason=report.stop_reason or 'none',
                      scan_seconds=round(report.elapsed_seconds, 3),
                      timeframes={tf:{'expected':len(symbols),'validated':sum(p[1]==tf for p in report.results)} for tf in frames},
                      full_coverage=bool(report.expected) and not report.missing)
    except Exception as exc:
        result['errors'].append('Probe: ' + type(exc).__name__)
    finally:
        scanner._session_deadline = old_deadline
        result['api'] = scanner._bingx_client.snapshot()
        result['elapsed_seconds'] = round(time.monotonic()-start, 3)
        result['finished_at'] = datetime.now(timezone.utc).isoformat()
        output.write_text(json.dumps(result, indent=2, allow_nan=False)+'\n', encoding='utf-8')
    print(json.dumps({k:v for k,v in result.items() if k not in ('missing_pairs','unattempted_pairs','short_history_pairs','ticker_missing_volume_or_timestamp')}, indent=2))
    # A successful job requires full pair coverage and available ticker metadata.
    return result['full_coverage'] and not result['errors'] and not result.get('ticker_missing_volume_or_timestamp', []) and not result.get('short_history_pairs', [])


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--minutes', type=int, default=90)
    parser.add_argument('--output', type=Path, default=Path('p16_full_market.json'))
    args = parser.parse_args()
    sys.exit(0 if run_probe(args.output, args.minutes) else 1)
