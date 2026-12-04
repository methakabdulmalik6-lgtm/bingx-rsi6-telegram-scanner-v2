"""P09 active-zone delivery tracking. Single dispatch writer; JSON-compatible."""
from datetime import datetime
import math
import uuid

SESSION_ID = uuid.uuid4().hex
STATUSES = {'pending', 'in_flight', 'acknowledged', 'uncertain'}


def new_record(direction, fields, destinations):
    snapshot = dict(fields)
    snapshot['detected_at'] = fields['detected_at'].isoformat()
    snapshot['price'] = str(fields['price'])
    snapshot['rsi'] = float(fields['rsi'])
    return {'direction': direction, 'session': SESSION_ID, 'snapshot': snapshot,
            'destinations': {d: {'status': 'pending'} for d in destinations}}


def restore_fields(record):
    fields = dict(record['snapshot'])
    fields['detected_at'] = datetime.fromisoformat(fields['detected_at'])
    if record['session'] != SESSION_ID:
        # Monotonic readings from another runner are not comparable.
        fields['detected_monotonic'] = None
    return fields


def normalize_records(records):
    """Reject invalid delivery data rather than silently resending acknowledged alerts."""
    if not isinstance(records, dict):
        raise ValueError('Invalid P09 deliveries map')
    for key, record in records.items():
        if not isinstance(key, str) or not isinstance(record, dict):
            raise ValueError('Invalid P09 delivery record')
        if record.get('direction') not in ('long', 'short') or not isinstance(record.get('session'), str):
            raise ValueError('Invalid P09 delivery direction/session')
        fields = restore_fields(record)
        if fields['detected_at'].utcoffset() is None or fields['direction'].lower() != record['direction']:
            raise ValueError('Invalid P09 snapshot')
        if key != f"{fields['symbol']}|{fields['timeframe']}":
            raise ValueError('P09 snapshot key mismatch')
        destinations = record['destinations']
        if not isinstance(destinations, dict) or not destinations:
            raise ValueError('Invalid P09 destinations')
        for dest, entry in destinations.items():
            if not isinstance(dest, str) or not isinstance(entry, dict) or entry.get('status') not in STATUSES:
                raise ValueError('Invalid P09 destination status')
            if entry['status'] == 'acknowledged' and (type(entry.get('message_id')) is not int or entry['message_id'] <= 0):
                raise ValueError('Invalid P09 acknowledged message ID')
            if entry['status'] == 'in_flight':
                # Process died with an outstanding request; its outcome is unknowable.
                entry['status'] = 'uncertain'
            if 'retry_not_before' in entry and (type(entry['retry_not_before']) not in (float, int) or not math.isfinite(entry['retry_not_before'])):
                raise ValueError('Invalid P09 retry timestamp')
    return records
