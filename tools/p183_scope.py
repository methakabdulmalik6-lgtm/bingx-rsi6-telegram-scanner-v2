"""Shared P18.3 provisional crypto classification; no network."""
from tools.p171_scope_probe import classify_scope

FRAMES = ("1h",)
IN_SCOPE = frozenset({"crypto_candidate"})
USER_EXCLUDED = frozenset({
    "NCSKDECK2USD-USDT",
    "ICEBERG-USDT",
    "NAIWA-USDT",
    "ANSEM-USDT",
    "TA-USDT",
})


def classify_crypto_scope(symbols, schedule):
    mapping = classify_scope(symbols, schedule)
    return {
        symbol: {**row, "scope_class": "excluded_user"}
        if symbol in USER_EXCLUDED else {**row, "scope_class": "excluded_tradfi"}
        if row.get("cohort") == "confirmed_tradfi" else row
        for symbol, row in mapping.items()
    }
