"""Manifest-only adapter for the existing Home rolling release protocol.

The browser supplies IDs, never paths, images, arguments or commands. Releases
must be provisioned by the host owner with the existing build/backup receipts.
"""
import hashlib
import json
from pathlib import Path
import subprocess
import sys

TOOL = Path(__file__).parents[1] / 'home/rolling_release.py'
APP = 'new-api-ran-app'
FILES = ('rolling_release.py', 'edge_switch.py', 'frontend_operations.py')
PATH_FLAGS = {'canary_receipt': '--canary-receipt', 'satellite_sync_env': '--satellite-sync-env',
              'observability_env': '--observability-env'}
VALUE_FLAGS = {'trusted_https_proxy': '--trusted-https-proxy'}


def validate(target, release, owner, trusted_path, require):
    require(target['component'] == 'all' and target.get('node_name') == 'ran-110',
            'invalid_manifest', 'Operations configuration is invalid.', 503)
    for name in FILES:
        trusted_path(TOOL.with_name(name), owner)
    receipt = trusted_path(release['receipt'], owner)
    trusted_path(release['backup'], owner)
    require(hashlib.sha256(receipt.read_bytes()).hexdigest() == release['artifact_digest'],
            'artifact_changed', 'Release artifact changed.', 422)
    document = json.loads(receipt.read_bytes())
    require(document.get('version') == release['version'] and document.get('result') == 'passed',
            'invalid_artifact', 'Release artifact is invalid.', 422)
    options = release.get('options', {})
    require(isinstance(options, dict) and set(options) <= set(PATH_FLAGS) | set(VALUE_FLAGS) | {'allow_http_sub2api_management'},
            'invalid_manifest', 'Operations configuration is invalid.', 503)
    for key in PATH_FLAGS.keys() & options.keys():
        trusted_path(options[key], owner, directory=key == 'canary_receipt')
    for key in VALUE_FLAGS.keys() & options.keys():
        require(isinstance(options[key], str) and 0 < len(options[key]) <= 128,
                'invalid_manifest', 'Operations configuration is invalid.', 503)
    if 'allow_http_sub2api_management' in options:
        require(type(options['allow_http_sub2api_management']) is bool,
                'invalid_manifest', 'Operations configuration is invalid.', 503)
    return document


def validate_rollback(target, release, owner, trusted_path, require):
    reverse = release.get('rollback')
    if reverse is None:
        return
    require(isinstance(reverse, dict) and 'rollback' not in reverse,
            'invalid_manifest', 'Operations configuration is invalid.', 503)
    original = target['releases'].get(reverse.get('release_id'))
    require(original is not None and original['version'] != release['version']
            and reverse.get('version') == original['version'],
            'invalid_manifest', 'Operations configuration is invalid.', 503)
    validate(target, reverse, owner, trusted_path, require)
    validate(target, original, owner, trusted_path, require)
    forward = validate(target, release, owner, trusted_path, require)
    original_receipt = json.loads(Path(original['receipt']).read_bytes())
    reverse_receipt = json.loads(Path(reverse['receipt']).read_bytes())
    # Reverse deployment changes only its runtime baseline, never build provenance.
    expected = dict(original_receipt, runtime_base=forward['image'], runtime_base_id=forward['image_id'])
    require(reverse_receipt == expected, 'invalid_artifact', 'Release artifact is invalid.', 422)


def current(require):
    result = subprocess.run(['docker', 'inspect', APP], capture_output=True, timeout=3)
    require(result.returncode == 0, 'current_not_reported', 'Current release is not reported.', 503)
    item = json.loads(result.stdout)[0]
    version = item['Config'].get('Labels', {}).get('org.opencontainers.image.version')
    environment = dict(entry.split('=', 1) for entry in item['Config'].get('Env', []))
    require(isinstance(version, str) and item['State']['Running']
            and environment.get('NODE_NAME') == 'ran-110' and environment.get('APP_COMPONENT', 'all') == 'all',
            'current_not_reported', 'Current release is not reported.', 503)
    return version, item['Id'] + ':' + item['Image']


def command(release, journal, apply=False, active_canary_preflight=False):
    args = [sys.executable, str(TOOL), '--release', release['receipt'], '--backup', release['backup'],
            '--state', str(journal), '--drain-timeout', '5']
    for key, flag in (PATH_FLAGS | VALUE_FLAGS).items():
        if key in release.get('options', {}):
            args.extend([flag, release['options'][key]])
    if release.get('options', {}).get('allow_http_sub2api_management'):
        args.append('--allow-http-sub2api-management')
    if apply:
        args.append('--apply')
    if active_canary_preflight:
        args.append('--active-canary-preflight')
    return args


def invoke(release, journal, apply=False, lifecycle_fd=None, active_canary_preflight=False):
    # No shell, inherited stdin or user-defined command. The existing tool owns
    # deployment locking, immutable receipts, readiness and natural drain.
    # Never time out/kill an apply process midway through a route transition.
    result = subprocess.run(command(release, journal, apply, active_canary_preflight), stdin=subprocess.DEVNULL,
                            capture_output=True, timeout=None if apply else 300,
                            pass_fds=() if lifecycle_fd is None else (lifecycle_fd,))
    try:
        response = json.loads(result.stdout)
    except (ValueError, TypeError):
        return {'result': 'failed'}
    if not isinstance(response, dict):
        return {'result': 'failed'}
    return {key: response.get(key) for key in ('phase', 'result', 'deployment_performed')}


def progress(journal, owner, trusted_path):
    if not journal.exists():
        return 'checking'
    state = json.loads(trusted_path(journal, owner).read_bytes())
    phase = state.get('phase', '')
    if phase.startswith(('drain_', 'stop_')):
        return 'draining'
    if phase in {'restore_old', 'old_restored'}:
        return 'rolling_back'
    if phase in {'prepared', 'start_main', 'bridge_ready', 'main_ready'}:
        return 'switching'
    if phase in {'complete', 'rolled_back'}:
        return 'finished'
    return 'checking'
