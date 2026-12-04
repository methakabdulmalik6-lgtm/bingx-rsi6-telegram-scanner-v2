"""P08: pure approved Telegram alert rendering and snapshot validation."""
from decimal import Decimal, InvalidOperation
from datetime import datetime
import html
import math
from zoneinfo import ZoneInfo

LOCAL_TZ = ZoneInfo('Asia/Aden')
VOLUME_MAX_AGE_SECONDS = 300  # local snapshot age, not exchange-certified freshness


def decimal_value(value, *, allow_zero=False):
    if isinstance(value, bool):
        raise ValueError('Invalid numeric value')
    try:
        d = Decimal(str(value))
    except (InvalidOperation, ValueError) as exc:
        raise ValueError('Invalid numeric value') from exc
    if not d.is_finite() or d < 0 or (not allow_zero and d == 0):
        raise ValueError('Invalid numeric value')
    return d


def price_text(value):
    # Preserve significant decimal places, even for micro-priced contracts.
    text = format(decimal_value(value), ',f')
    whole, _, frac = text.partition('.')
    return whole + '.' + frac.rstrip('0').ljust(2, '0')


def volume_text(value, age_seconds):
    if age_seconds is None or not math.isfinite(age_seconds) or not 0 <= age_seconds <= VOLUME_MAX_AGE_SECONDS:
        return 'N/A'
    try:
        d = decimal_value(value, allow_zero=True)
    except ValueError:
        return 'N/A'
    text = format(d, ',f')
    if '.' in text:
        text = text.rstrip('0').rstrip('.')
    return text + ' USDT'


def timestamp(dt):
    if not isinstance(dt, datetime) or dt.utcoffset() is None:
        raise ValueError('Timezone-aware timestamp required')
    return dt.astimezone(LOCAL_TZ).strftime('%H:%M:%S.%f')[:-3]


def build_message(*, symbol, timeframe, direction, rsi, price, detected_at,
                  volume_text, candle_time, candle_status, sent_at=None, delay_seconds=None):
    direction = direction.upper()
    if direction not in ('LONG', 'SHORT'):
        raise ValueError('Invalid direction')
    rsi = decimal_value(rsi, allow_zero=True)
    if rsi > 100:
        raise ValueError('Invalid RSI')
    if timeframe.lower() not in ('1h', '1d'):
        raise ValueError('Invalid timeframe')
    status = candle_status if candle_status in ('Live', 'Closed') else 'Unknown'
    if sent_at is None and delay_seconds is not None:
        raise ValueError('Incomplete acknowledgement')
    if delay_seconds is not None and (not math.isfinite(delay_seconds) or delay_seconds < 0):
        raise ValueError('Invalid delay')
    sent = 'Pending' if sent_at is None else timestamp(sent_at)
    delay = ('Pending' if sent_at is None else 'N/A') if delay_seconds is None else f'{delay_seconds:.3f} sec'
    candle = datetime.fromtimestamp(candle_time / 1000, LOCAL_TZ).strftime('%I:%M %p')
    emoji = '🟢' if direction == 'LONG' else '🔴'
    lines = [f'Coin: {symbol}', f'Timeframe: {timeframe.upper()}',
             f'Signal: {direction} {emoji}{rsi:.2f}', '',
             f'Price: {price_text(price)} USDT', f'Signal detected: {timestamp(detected_at)}',
             f'Telegram sent: {sent}', f'Total Delay: {delay}',
             f'Volume: 24h Volume {volume_text}', f'Candle time: {candle}',
             f'Candle status: {status}', 'Developer: AlHakimi']
    return '\n'.join(f'<b>{html.escape(line)}</b>' if line else '' for line in lines)
