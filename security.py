"""P12: startup validation and safe diagnostics. No secrets stored on disk."""
import logging
import math
import re

TOKEN_PATTERN = re.compile(r'[0-9]+:[A-Za-z0-9_-]{20,}')
METHODS = frozenset({'sendMessage', 'editMessageText', 'copyMessage', 'copyMessages', 'getUpdates', 'getWebhookInfo'})


def validate_config(token, private, channel, owner, run_minutes, pause):
    if not isinstance(token, str) or not TOKEN_PATTERN.fullmatch(token):
        raise ValueError('Invalid TELEGRAM_BOT_TOKEN format')
    if not isinstance(private, str) or not re.fullmatch(r'[1-9][0-9]{0,15}', private):
        raise ValueError('Invalid TELEGRAM_CHAT_ID: expected a positive private chat ID')
    if type(owner) is not int or owner <= 0 or int(private) != owner:
        raise ValueError('Private chat must match TELEGRAM_ALLOWED_USER_ID')
    # Telegram supports either a numeric channel ID or a public @username.
    if not isinstance(channel, str) or not re.fullmatch(r'(?:-[1-9][0-9]{0,15}|@[A-Za-z0-9_]{5,32})', channel):
        raise ValueError('Invalid TELEGRAM_CHANNEL_ID format')
    if type(run_minutes) is not int or not 1 <= run_minutes <= 345:
        raise ValueError('RUN_MINUTES must be between 1 and 345')
    if not isinstance(pause, (int, float)) or not math.isfinite(pause) or pause < 0:
        raise ValueError('Invalid CYCLE_PAUSE_SECONDS')


class SafeFormatter(logging.Formatter):
    def __init__(self, token, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.token = token

    def format(self, record):
        text = super().format(record)
        if self.token:
            text = text.replace(self.token, '[REDACTED_TOKEN]')
        text = TOKEN_PATTERN.sub('[REDACTED_TOKEN]', text)
        # Prevent untrusted newlines/control characters from creating fake log lines
        # or GitHub Actions workflow commands.
        return ''.join(c if c.isprintable() else repr(c)[1:-1] for c in text)


def protect_logging(token):
    for handler in logging.getLogger().handlers:
        handler.setFormatter(SafeFormatter(token, '%(asctime)s %(levelname)s %(message)s'))
    for name in ('urllib3', 'requests'):
        logging.getLogger(name).setLevel(logging.WARNING)
