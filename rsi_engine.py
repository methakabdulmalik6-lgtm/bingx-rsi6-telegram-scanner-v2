"""P04: pure Wilder RSI, with explicit input validation and stable arithmetic."""
from decimal import Decimal, InvalidOperation, localcontext


def calculate_rsi(closes, length=6):
    """Return unrounded RSI (float), or None if fewer than length+1 closes.

    The original policy for a wholly flat history (both averages zero) is 50.
    This is a scanner convention, not a verified BingX chart convention.
    Inputs are chronological closes; chronology is validated by market_data.
    """
    if isinstance(length, bool) or not isinstance(length, int) or length < 1:
        raise ValueError('RSI length must be a positive integer')
    prices = []
    for close in closes:
        if isinstance(close, bool) or not isinstance(close, (str, int, float, Decimal)):
            raise ValueError('Invalid RSI close')
        try:
            price = Decimal(str(close))
        except (InvalidOperation, ValueError) as exc:
            raise ValueError('Invalid RSI close') from exc
        if not price.is_finite() or price <= 0:
            raise ValueError('RSI closes must be finite and positive')
        prices.append(price)
    if len(prices) < length + 1:
        return None
    with localcontext() as ctx:
        ctx.prec = 50
        changes = [b - a for a, b in zip(prices, prices[1:])]
        zero = Decimal(0)
        gains = [max(d, zero) for d in changes]
        losses = [max(-d, zero) for d in changes]
        # Wilder's initial SMA, followed by RMA (alpha = 1 / length).
        avg_gain = sum(gains[:length], zero) / length
        avg_loss = sum(losses[:length], zero) / length
        for gain, loss in zip(gains[length:], losses[length:]):
            avg_gain = (avg_gain * (length - 1) + gain) / length
            avg_loss = (avg_loss * (length - 1) + loss) / length
        if avg_gain == 0 and avg_loss == 0:
            return 50.0
        # Equivalent to 100 - 100/(1+RS); avoids cancellation for low RSI.
        return float(100 * avg_gain / (avg_gain + avg_loss))
