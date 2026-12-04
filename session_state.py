"""P13 encrypted, authenticated GitHub session handoff. No plaintext artifacts.
Only a completed, successfully sealed immediately preceding run is accepted.
A missing handoff is an operational stop, not permission to reset state.
"""
import base64
import io
import json
import os
import re
import secrets
import sys
import zipfile
from pathlib import Path
from urllib.parse import urlsplit

import requests
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from state_store import atomic_write, latest, save_checkpoint

NAMES = ('alert_state.json', 'alert_state.json.bak', 'manual_state.json', 'manual_state.json.bak')
ARTIFACT = 'scanner-state-p13'
MAX_BYTES = 32 * 1024 * 1024
MAGIC = b'P13\x01'


def key_from_env(value):
    if not re.fullmatch(r'[0-9a-fA-F]{64}', value or ''):
        raise ValueError('STATE_ENCRYPTION_KEY must be 32 random bytes encoded as 64 hex characters')
    return bytes.fromhex(value)


def aad(repo, run_id):
    return f'BingX/P13/{repo}/{run_id}'.encode('ascii')


def seal(root, key, repo, run_id):
    root = Path(root)
    files = {}
    for name in NAMES[::2]:
        generation, _, repair = latest(root / name)
        if generation <= 0 or repair or not (root / (name + '.bak')).exists():
            raise ValueError('Incomplete local state; refusing handoff')
    for name in NAMES:
        path = root / name
        if path.is_symlink() or not path.is_file() or path.stat().st_size > MAX_BYTES:
            raise ValueError('Invalid checkpoint file')
        files[name] = base64.b64encode(path.read_bytes()).decode('ascii')
    payload = json.dumps(files, separators=(',', ':')).encode('ascii')
    if len(payload) > MAX_BYTES:
        raise ValueError('State bundle too large')
    nonce = secrets.token_bytes(12)
    return MAGIC + nonce + AESGCM(key).encrypt(nonce, payload, aad(repo, run_id))


def restore(root, blob, key, repo, run_id):
    import tempfile
    root = Path(root)
    if any((root / n).exists() or (root / n).is_symlink() for n in NAMES):
        raise ValueError('Refusing to overwrite existing state')
    if len(blob) > MAX_BYTES + 32 or not blob.startswith(MAGIC) or len(blob) < 32:
        raise ValueError('Invalid encrypted state')
    nonce = blob[4:16]
    files = json.loads(AESGCM(key).decrypt(nonce, blob[16:], aad(repo, run_id)))
    if not isinstance(files, dict) or set(files) != set(NAMES):
        raise ValueError('Unexpected state files')
    with tempfile.TemporaryDirectory(dir=root) as tmp:
        tmp = Path(tmp)
        for name, value in files.items():
            atomic_write(tmp / name, base64.b64decode(value, validate=True))
        for name in NAMES[::2]:
            generation, _, repair = latest(tmp / name)
            if generation <= 0 or repair:
                raise ValueError('Invalid checkpoint pair')
        for name in NAMES:
            atomic_write(root / name, (tmp / name).read_bytes())


def initialize(root, owner, channel):
    root = Path(root)
    if any((root / n).exists() or (root / n).is_symlink() for n in NAMES):
        raise ValueError('Refusing to reset existing state')
    save_checkpoint(root / NAMES[0], {'zones': {}})
    save_checkpoint(root / NAMES[2], {'zones': {}, 'manual': {'owner': owner, 'channel': str(channel), 'records': {}, 'cooldown_until': 0}})


def previous_run(runs, current_id, number, branch):
    current = [r for r in runs if r.get('id') == current_id and r.get('run_number') == number and r.get('head_branch') == branch]
    if len(current) != 1:
        raise ValueError('Current workflow run not verified')
    if any(r.get('head_branch') == branch and type(r.get('run_number')) is int and r['run_number'] > number and r.get('conclusion') == 'success' for r in runs):
        raise ValueError('Newer run already completed; refusing out-of-order state handoff')
    previous = [r for r in runs if r.get('run_number') == number - 1 and r.get('head_branch') == branch]
    if len(previous) != 1:
        raise ValueError('Immediately preceding run unavailable; manual recovery required')
    p = previous[0]
    if p.get('status') != 'completed' or p.get('conclusion') != 'success' or p.get('run_attempt') != 1:
        raise ValueError('Predecessor did not complete a verified first attempt')
    return p['id']


def extract_artifact(data):
    if len(data) > MAX_BYTES + 65536:
        raise ValueError('Oversized artifact')
    with zipfile.ZipFile(io.BytesIO(data)) as archive:
        if archive.namelist() != ['state.enc'] or archive.getinfo('state.enc').file_size > MAX_BYTES + 32:
            raise ValueError('Unexpected artifact contents')
        return archive.read('state.enc')


class Github:
    def __init__(self, repo, token):
        if not re.fullmatch(r'[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+', repo) or not token:
            raise ValueError('Invalid GitHub configuration')
        self.base = 'https://api.github.com/repos/' + repo
        self.session = requests.Session()
        self.session.trust_env = False
        self.headers = {'Authorization': 'Bearer ' + token, 'Accept': 'application/vnd.github+json', 'X-GitHub-Api-Version': '2022-11-28'}

    def get(self, path):
        r = self.session.get(self.base + path, headers=self.headers, timeout=(5, 30), allow_redirects=False)
        if r.status_code != 200:
            raise ValueError('GitHub metadata request failed')
        return r.json()

    def download(self, artifact_id):
        if type(artifact_id) is not int or artifact_id <= 0:
            raise ValueError('Invalid artifact identifier')
        r = self.session.get(self.base + f'/actions/artifacts/{artifact_id}/zip', headers=self.headers, timeout=(5, 30), allow_redirects=False)
        url = r.headers.get('Location', '')
        if r.status_code != 302 or urlsplit(url).scheme != 'https' or not urlsplit(url).hostname or urlsplit(url).username:
            raise ValueError('Invalid artifact download redirect')
        # Signed download URL receives no GitHub token. Never log URL.
        with self.session.get(url, timeout=(5, 30), allow_redirects=False, stream=True) as stream:
            if stream.status_code != 200:
                raise ValueError('Artifact download failed')
            data = bytearray()
            for chunk in stream.iter_content(65536):
                data.extend(chunk)
                if len(data) > MAX_BYTES + 65536:
                    raise ValueError('Artifact too large')
        return extract_artifact(bytes(data))


def restore_previous(root, api, key, repo, run_id, number, branch):
    runs = api.get('/actions/workflows/scan.yml/runs?per_page=100')['workflow_runs']
    prev = previous_run(runs, run_id, number, branch)
    items = api.get(f'/actions/runs/{prev}/artifacts?per_page=100')['artifacts']
    matches = [a for a in items if a.get('name') == ARTIFACT and a.get('expired') is False]
    if len(matches) != 1:
        raise ValueError('Verified predecessor artifact missing or expired')
    restore(root, api.download(matches[0]['id']), key, repo, prev)


def main():
    key = key_from_env(os.environ.get('STATE_ENCRYPTION_KEY'))
    repo = os.environ['GITHUB_REPOSITORY']
    run_id = int(os.environ['GITHUB_RUN_ID'])
    if os.environ.get('GITHUB_RUN_ATTEMPT') != '1':
        raise ValueError('Reruns disabled; inspect previous state before recovery')
    root = Path('.')
    if sys.argv[1:] == ['restore']:
        api = Github(repo, os.environ['GH_TOKEN'])
        if os.environ.get('BOOTSTRAP_STATE') == 'true':
            # Explicitly authorized first migration/reset only; no fallback on restore failure.
            if os.environ.get('GITHUB_EVENT_NAME') != 'workflow_dispatch':
                raise ValueError('Bootstrap requires manual dispatch')
            initialize(root, int(os.environ['TELEGRAM_ALLOWED_USER_ID']), os.environ['TELEGRAM_CHANNEL_ID'])
        else:
            restore_previous(root, api, key, repo, run_id, int(os.environ['GITHUB_RUN_NUMBER']), os.environ['GITHUB_REF_NAME'])
    elif sys.argv[1:] == ['seal']:
        atomic_write(Path('state.enc'), seal(root, key, repo, run_id))
    else:
        raise ValueError('Expected restore or seal')


if __name__ == '__main__':
    try:
        main()
        print('P13 session state operation completed')
    except Exception as exc:
        print('P13 session state operation failed: ' + type(exc).__name__, file=sys.stderr)
        sys.exit(1)
