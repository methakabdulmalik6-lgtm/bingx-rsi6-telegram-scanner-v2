"""P10 local crash-safe checkpoints; one writer, same filesystem.
Backup is committed first, then primary. A corrupt backup is not safe to
ignore: it may have contained a newer delivery intent than the primary.
"""
import copy
import hashlib
import json
import logging
import os
import tempfile
import stat
from pathlib import Path
from delivery_state import normalize_records


class StateRecoveryError(ValueError):
    pass


def backup_path(path):
    return Path(str(path) + '.bak')


def canonical(data):
    return json.dumps(data, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False).encode('utf-8')


def digest(generation, data):
    return hashlib.sha256(canonical({'generation': generation, 'state': data})).hexdigest()


def validated(data):
    if not isinstance(data, dict) or not isinstance(data.get('zones'), dict):
        raise StateRecoveryError('Invalid zones map')
    if any(not isinstance(k, str) or not k or v not in ('long', 'short') for k, v in data['zones'].items()):
        raise StateRecoveryError('Invalid zone entry')
    result = copy.deepcopy(data)
    if 'deliveries' in result:
        normalize_records(result['deliveries'])
    if 'scan_priority' in result:
        priority = result['scan_priority']
        if not isinstance(priority, list) or any(not isinstance(p, (list, tuple)) or len(p) != 2 or not isinstance(p[0], str) or p[1] not in ('1h', '1d') for p in priority):
            raise StateRecoveryError('Invalid scan priority')
    return result


def read_copy(path, *, legacy=False):
    try:
        # Avoid reading through symlinks or non-regular files. Workspace must be trusted.
        fd = os.open(path, os.O_RDONLY | getattr(os, 'O_NOFOLLOW', 0) | getattr(os, 'O_NONBLOCK', 0))
        with os.fdopen(fd, 'r', encoding='utf-8') as stream:
            info = os.fstat(stream.fileno())
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                raise StateRecoveryError('Unsafe checkpoint file type')
            if os.name == 'posix':
                os.fchmod(stream.fileno(), 0o600)
            raw = json.load(stream)
        if not isinstance(raw, dict):
            raise StateRecoveryError('Invalid state object')
        metadata = raw.pop('_checkpoint', None)
        if metadata is None:
            if not legacy:
                raise StateRecoveryError('Unversioned backup')
            generation = 0
        else:
            if not isinstance(metadata, dict) or metadata.get('schema') != 1:
                raise StateRecoveryError('Unsupported checkpoint schema')
            generation = metadata.get('generation')
            if type(generation) is not int or generation <= 0 or metadata.get('sha256') != digest(generation, raw):
                raise StateRecoveryError('Checkpoint checksum mismatch')
        validated(raw)
        return generation, raw
    except (ValueError, TypeError, KeyError, OverflowError, OSError) as exc:
        raise StateRecoveryError(f'Unreadable checkpoint: {path.name}') from exc


def latest(path):
    path = Path(path)
    backup = backup_path(path)
    if path.is_symlink() or backup.is_symlink():
        raise StateRecoveryError('Checkpoint symlink rejected')
    if not path.exists() and not backup.exists():
        return 0, {'zones': {}}, False
    # Backup-first ordering means a valid backup is the newest local checkpoint
    # even if the process died before replacing the primary.
    b = read_copy(backup) if backup.exists() else None
    try:
        p = read_copy(path, legacy=True) if path.exists() else None
    except StateRecoveryError:
        if b is None:
            raise
        p = None
    if b is None:
        if p is None:
            raise StateRecoveryError('No readable state')
        return p[0], p[1], False
    if p is not None and (p[0] > b[0] or (p[0] == b[0] and canonical(p[1]) != canonical(b[1]))):
        raise StateRecoveryError('Checkpoint copies disagree; manual recovery required')
    return b[0], b[1], p is None or p[0] != b[0]


def atomic_write(path, payload):
    path = Path(path)
    if path.is_symlink():
        raise StateRecoveryError('Checkpoint symlink rejected')
    fd, name = tempfile.mkstemp(prefix='.' + path.name + '.', suffix='.tmp', dir=path.parent)
    try:
        with os.fdopen(fd, 'wb') as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(name, path)
        # Linux GitHub runner: flush directory entry as well as file contents.
        if os.name == 'posix':
            dir_fd = os.open(path.parent, os.O_RDONLY | getattr(os, 'O_DIRECTORY', 0))
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
    finally:
        if os.path.exists(name):
            os.unlink(name)


def encoded(generation, data):
    return canonical({**data, '_checkpoint': {'schema': 1, 'generation': generation, 'sha256': digest(generation, data)}}) + b'\n'


def load_checkpoint(path):
    generation, raw, repair = latest(path)
    state = validated(raw)
    if generation > 0 and not backup_path(path).exists():
        atomic_write(backup_path(path), encoded(generation, raw))
    if repair:
        logging.warning('P10 restoring primary from local checkpoint generation %s', generation)
        atomic_write(path, encoded(generation, raw))
    return state


def save_checkpoint(path, state):
    # Validate a copy, but preserve in_flight on disk until restart normalizes it.
    validated(state)
    generation, _, _ = latest(path)
    payload = encoded(generation + 1, state)
    atomic_write(backup_path(path), payload)
    atomic_write(path, payload)
