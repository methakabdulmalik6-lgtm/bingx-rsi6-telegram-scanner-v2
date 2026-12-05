"""Targeted, bounded recovery of missing public candle history.

The caller must run the normal strict candle validator on the result.
"""
from market_data import INTERVAL_MS, MarketDataError, integer


def recover_history(get, path, params, raw):
    """Fetch one missing window, retaining the original latest candle.

    Return the candidate rows and recovery metadata. Do not call on data from
    another symbol or interval. Reject duplicate/conflicting timestamps and
    leave malformed, oversized and empty responses for normal validation.
    """
    metadata = {'attempted': False, 'initial_count': len(raw) if isinstance(raw, list) else None}
    limit = params.get('limit')
    interval = params.get('interval')
    if not isinstance(raw, list) or not raw or not isinstance(limit, int) or interval not in INTERVAL_MS or len(raw) > limit:
        return raw, metadata
    try:
        by_time = {integer(row['time'], 'candle time'): row for row in raw}
    except (KeyError, TypeError, MarketDataError):
        return raw, metadata
    if len(by_time) != len(raw):
        return raw, metadata
    times = sorted(by_time)
    step = INTERVAL_MS[interval]
    gaps = [(left, right) for left, right in zip(times, times[1:]) if right - left != step]
    if gaps:
        left, right = gaps[0]
        if right - left <= step or (right - left) % step:
            return raw, metadata
        start, end = left + step, right - step
        count = (end - start) // step + 1
    elif len(raw) < limit:
        count = limit - len(raw)
        end = times[0] - step
        start = end - (count - 1) * step
    else:
        return raw, metadata
    # Refuse a large or ambiguous window rather than assembling unbounded data.
    if count > limit or start < 0:
        return raw, metadata
    query = dict(params, startTime=start, endTime=end, limit=limit)
    metadata.update(attempted=True, requested_start=start, requested_end=end)
    extra = get(path, query)
    metadata['received_count'] = len(extra) if isinstance(extra, list) else None
    if not isinstance(extra, list):
        return raw, metadata
    try:
        for row in extra:
            timestamp = integer(row['time'], 'candle time')
            if timestamp in by_time:
                # Overlap can include a live update. Keep the newer snapshot.
                continue
            if start <= timestamp <= end:
                by_time[timestamp] = row
    except (KeyError, TypeError, MarketDataError):
        return raw, metadata
    merged = [by_time[timestamp] for timestamp in sorted(by_time)[-limit:]]
    metadata['candidate_count'] = len(merged)
    return merged, metadata
