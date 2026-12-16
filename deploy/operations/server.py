#!/usr/bin/env python3
"""Local, manifest-bound release operations. No TCP listener or arbitrary commands."""
import argparse
import copy
from contextlib import ExitStack
import fcntl
from functools import partial
import hashlib
from http.server import BaseHTTPRequestHandler
import importlib.util
import json
import os
from pathlib import Path
import re
import socket
import socketserver
import signal
import stat
import struct
import threading
import time
from urllib.parse import parse_qs, urlsplit
import uuid

import home_runtime
import home_canary

IDENTIFIER = re.compile(r'[A-Za-z0-9][A-Za-z0-9_.-]{0,95}')
DIGEST = re.compile(r'[0-9a-f]{64}')
TERMINAL = {'completed', 'rolled_back', 'failed'}
LIFECYCLES = {'starting', 'ready', 'draining', 'stopped'}

spec = importlib.util.spec_from_file_location('publish_web', Path(__file__).parents[1] / 'component-split/publish_web.py')
publisher = importlib.util.module_from_spec(spec)
spec.loader.exec_module(publisher)


class OperationError(Exception):
    def __init__(self, code, message, status=409):
        self.code, self.message, self.status = code, message, status
        super().__init__(message)


def require(condition, code, message, status=409):
    if not condition:
        raise OperationError(code, message, status)


def trusted_path(value, owner, directory=False):
    path = Path(value)
    require(path.is_absolute() and '..' not in path.parts, 'unsafe_path', 'Operations configuration is not trusted.', 503)
    for item in [path, *path.parents]:
        metadata = item.lstat()
        require(not stat.S_ISLNK(metadata.st_mode) and metadata.st_uid in {0, owner},
                'unsafe_path', 'Operations configuration is not trusted.', 503)
        sticky_root = stat.S_ISDIR(metadata.st_mode) and metadata.st_uid == 0 and metadata.st_mode & stat.S_ISVTX
        require(not metadata.st_mode & 0o022 or sticky_root,
                'unsafe_permissions', 'Operations configuration is not trusted.', 503)
    require(path.is_dir() if directory else path.is_file(), 'unsafe_path', 'Operations configuration is not trusted.', 503)
    return path


def atomic_json(path, value):
    temporary = path.with_suffix('.tmp')
    descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600)
    with os.fdopen(descriptor, 'w') as stream:
        os.fchmod(stream.fileno(), 0o600)
        json.dump(value, stream, separators=(',', ':'), sort_keys=True)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temporary, path)
    descriptor = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def tree_digest(path, owner):
    """SHA256 of sorted relative names, NUL, file SHA256, LF; activation metadata excluded."""
    path = trusted_path(path, owner, directory=True)
    require((path / 'index.html').is_file(), 'invalid_artifact', 'Release artifact is invalid.', 422)
    result = hashlib.sha256()
    for entry in sorted(path.rglob('*')):
        trusted_path(entry, owner, directory=entry.is_dir())
        if entry.is_dir() or entry.relative_to(path).as_posix() == '__web/version.json':
            continue
        content = hashlib.sha256()
        with entry.open('rb') as stream:
            for block in iter(lambda: stream.read(1024 * 1024), b''):
                content.update(block)
        result.update(entry.relative_to(path).as_posix().encode() + b'\0' + content.hexdigest().encode() + b'\n')
    return result.hexdigest()


def verify_artifact(path, expected_digest, owner):
    require(tree_digest(path, owner) == expected_digest, 'artifact_changed', 'Release artifact changed.', 422)


class Operations:
    def __init__(self, manifest, state_dir, owner=0):
        self.owner = owner
        self.manifest_path = trusted_path(manifest, owner)
        raw = self.manifest_path.read_bytes()
        config = json.loads(raw)
        require(set(config) == {'schema', 'targets'} and config['schema'] == 1 and isinstance(config['targets'], list),
                'invalid_manifest', 'Operations configuration is invalid.', 503)
        self.targets = {}
        for target in config['targets']:
            require(isinstance(target, dict) and IDENTIFIER.fullmatch(target.get('target_id', '')) and
                    target['target_id'] not in self.targets and target.get('adapter') in {'static_web', 'observe', 'home_runtime'},
                    'invalid_manifest', 'Operations configuration is invalid.', 503)
            require(all(isinstance(target.get(key), str) and 0 < len(target[key]) <= 128
                        for key in ('node_name', 'component')), 'invalid_manifest', 'Operations configuration is invalid.', 503)
            releases = {}
            for release in target.get('releases', []):
                require(IDENTIFIER.fullmatch(release.get('release_id', '')) and IDENTIFIER.fullmatch(release.get('version', ''))
                        and DIGEST.fullmatch(release.get('artifact_digest', '')) and release['release_id'] not in releases,
                        'invalid_manifest', 'Operations configuration is invalid.', 503)
                releases[release['release_id']] = release
            require(len({r['version'] for r in releases.values()}) == len(releases),
                    'invalid_manifest', 'Operations configuration is invalid.', 503)
            target = dict(target, releases=releases)
            if target['adapter'] == 'static_web':
                require(target['component'] == 'web', 'invalid_manifest', 'Operations configuration is invalid.', 503)
                target['root'] = str(trusted_path(target['root'], owner, directory=True))
                for release in releases.values():
                    trusted_path(release['source'], owner, directory=True)
            elif target['adapter'] == 'home_runtime':
                for release in releases.values():
                    home_runtime.validate(target, release, owner, trusted_path, require)
                    home_runtime.validate_rollback(target, release, owner, trusted_path, require)
            self.targets[target['target_id']] = target
        require(len({t['root'] for t in self.targets.values() if t['adapter'] == 'static_web'}) ==
                sum(t['adapter'] == 'static_web' for t in self.targets.values()),
                'duplicate_target_root', 'Operations configuration is invalid.', 503)
        require(sum(t['adapter'] == 'home_runtime' for t in self.targets.values()) <= 1,
                'invalid_manifest', 'Operations configuration is invalid.', 503)
        self.state_dir = Path(state_dir)
        self.state_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        trusted_path(self.state_dir, owner, directory=True)
        self.lock_file = os.fdopen(os.open(self.state_dir / 'service.lock', os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600), 'a')
        os.chmod(self.state_dir / 'service.lock', 0o600)
        fcntl.flock(self.lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        self.lock = threading.RLock()
        self.workers = {}
        self.path = self.state_dir / 'journal.json'
        self.data = json.loads(trusted_path(self.path, owner).read_bytes()) if self.path.exists() else {'runs': {}, 'requests': {}}
        for run in self.data['runs'].values():
            if run['status'] not in TERMINAL:
                run['status'] = 'reconciliation_required'
                run['last_error_code'] = 'service_restarted'
                self.touch(run, 'service_restarted', None)
        atomic_json(self.path, self.data)

    def close(self):
        for worker in list(self.workers.values()):
            worker.join()
        self.lock_file.close()

    def touch(self, run, action, actor):
        run['revision'] += 1
        run['updated_at'] = int(time.time())
        run['events'].append({'action': action, 'actor_id': actor, 'at': run['updated_at'], 'phase': run['phase']})

    def binding(self, target):
        return hashlib.sha256(json.dumps(target, sort_keys=True).encode()).hexdigest()

    def current(self, target):
        if target['adapter'] == 'home_runtime':
            version, identity = home_runtime.current(require)
            release = next((r for r in target['releases'].values() if r['version'] == version), None)
            require(release is not None, 'current_not_registered', 'Current release is not registered.', 422)
            return release, '', identity
        root = trusted_path(target['root'], self.owner, directory=True)
        current = root / 'current'
        require(current.is_symlink(), 'current_not_reported', 'Current release is not reported.', 422)
        resolved = current.resolve(strict=True)
        require(resolved.parent == root / 'releases', 'current_not_registered', 'Current release is not registered.', 422)
        release = next((r for r in target['releases'].values() if r['version'] == resolved.name), None)
        require(release is not None, 'current_not_registered', 'Current release is not registered.', 422)
        actual = tree_digest(resolved, self.owner)
        require(actual == release['artifact_digest'], 'current_digest_mismatch', 'Current release artifact changed.', 422)
        return release, str(resolved), release['version'] + ':' + actual

    def target_status(self, target):
        result = {key: target.get(key, '') for key in ('target_id', 'node_name', 'component', 'lane', 'adapter')}
        result.update(current_version=None, active_instance=None, last_seen_at=None, runtime_state=None,
                      active_requests=None, capabilities=[], blocked_reason=None)
        if target['adapter'] in {'static_web', 'home_runtime'}:
            try:
                release, _, identity = self.current(target)
                result.update(current_version=release['version'], active_instance=identity,
                              last_seen_at=int(time.time()), capabilities=['publish'])
                if target['adapter'] == 'static_web' or release.get('rollback'):
                    result['capabilities'].append('rollback')
            except Exception:
                result['blocked_reason'] = 'Current release could not be verified.'
        else:
            result['blocked_reason'] = 'Release execution is not available for this target.'
            if target.get('report'):
                try:
                    report = json.loads(trusted_path(target['report'], self.owner).read_bytes())
                    if isinstance(report, dict) and report.get('target_id') == target['target_id'] and type(report.get('observed_at')) is int:
                        stamp = report['observed_at']
                        if 0 <= time.time() - stamp <= 90:
                            result['last_seen_at'] = stamp
                            for key in ('current_version', 'active_instance'):
                                value = report.get(key)
                                if isinstance(value, str) and re.fullmatch(r'[A-Za-z0-9_.:@/-]{1,192}', value):
                                    result[key] = value
                            if report.get('runtime_state') in LIFECYCLES:
                                result['runtime_state'] = report['runtime_state']
                            value = report.get('active_requests')
                            if type(value) is int and 0 <= value <= 2**53 - 1:
                                result['active_requests'] = value
                except (OperationError, OSError, ValueError, TypeError):
                    pass
        return result

    def public_run(self, run):
        result = {key: copy.deepcopy(value) for key, value in run.items() if not key.startswith('_')}
        if run['status'] == 'running' and run.get('_runtime_journal'):
            try:
                result['phase'] = home_runtime.progress(Path(run['_runtime_journal']), self.owner, trusted_path)
            except (OperationError, OSError, ValueError):
                pass
        result['direction'] = run['_direction']
        actions = {'ready': [run['_direction'], 'pause'], 'paused': ['resume'], 'reconciliation_required': ['resume']}
        result['allowed_actions'] = actions.get(run['status'], [])
        if run['status'] == 'failed' and run.get('_attempt'):
            result['allowed_actions'] = ['resume']
        if run['status'] == 'running' and not run.get('_runtime_mutating') and run['phase'] in {'preflight', 'checking', 'draining'}:
            result['allowed_actions'] = ['pause']
        if run['status'] == 'completed' and run.get('_rollback_release'):
            result['allowed_actions'] = ['rollback']
        return result

    def preflight(self, target, release, expected):
        require(target['adapter'] in {'static_web', 'home_runtime'}, 'target_read_only', 'Release execution is not available for this target.', 422)
        previous, path, identity = self.current(target)
        require(identity == expected, 'instance_changed', 'The active instance changed.', 409)
        require(previous['version'] != release['version'], 'already_active', 'Release is already active.', 409)
        if target['adapter'] == 'home_runtime':
            home_runtime.validate(target, release, self.owner, trusted_path, require)
            return previous, path
        source = trusted_path(release['source'], self.owner, directory=True)
        verify_artifact(source, release['artifact_digest'], self.owner)
        destination = Path(target['root']) / 'releases' / release['version']
        if destination.exists():
            verify_artifact(destination, release['artifact_digest'], self.owner)
        require(previous['version'] != release['version'], 'already_active', 'Release is already active.', 409)
        return previous, path

    def request(self, method, route, body=None):
        parsed = urlsplit(route)
        query = parse_qs(parsed.query, strict_parsing=True)
        with self.lock:
            if method == 'GET' and parsed.path == '/targets' and not query:
                return [self.target_status(t) for t in self.targets.values()]
            if method == 'GET' and parsed.path == '/releases' and set(query) == {'target_id'} and len(query['target_id']) == 1:
                target = self.targets.get(query['target_id'][0])
                require(target is not None, 'not_found', 'Operations target was not found.', 404)
                releases = []
                for release in target['releases'].values():
                    compatible = target['adapter'] == 'static_web'
                    reason = None if compatible else 'Release execution is not available for this target.'
                    if target['adapter'] == 'home_runtime':
                        try:
                            active, _, identity = self.current(target)
                            document = home_runtime.validate(target, release, self.owner, trusted_path, require)
                            compatible = (document.get('runtime_base') == 'new-api:' + active['version']
                                          and identity.endswith(':' + document.get('runtime_base_id', '')))
                            reason = None if compatible else 'Release execution is not available for this target.'
                        except (OperationError, OSError, ValueError, KeyError, TypeError):
                            reason = 'Current release could not be verified.'
                    releases.append(dict(release_id=release['release_id'], version=release['version'],
                                         artifact_digest=release['artifact_digest'], compatible=compatible,
                                         blocked_reason=reason))
                return releases
            if method == 'GET' and parsed.path == '/runs' and not query:
                return [self.public_run(r) for r in reversed(list(self.data['runs'].values()))]
            match = re.fullmatch(r'/runs/([a-f0-9]{32})(/actions)?', parsed.path)
            if method == 'GET' and match and not match[2] and not query:
                run = self.data['runs'].get(match[1])
                require(run is not None, 'not_found', 'Operations run was not found.', 404)
                return self.public_run(run)
            require(method == 'POST' and not query and (parsed.path == '/runs' or match and match[2]),
                    'not_found', 'Operations endpoint was not found.', 404)
            fields = {'target_id', 'release_id', 'expected_instance', 'request_id', 'actor_id'} if not match else {
                'action', 'expected_revision', 'request_id', 'actor_id'}
            require(isinstance(body, dict) and set(body) == fields and type(body.get('actor_id')) is int and body['actor_id'] > 0
                    and isinstance(body.get('request_id'), str) and IDENTIFIER.fullmatch(body['request_id']),
                    'invalid_request', 'Invalid operations request.', 400)
            fingerprint = hashlib.sha256(json.dumps([parsed.path, body], sort_keys=True).encode()).hexdigest()
            previous = self.data['requests'].get(body['request_id'])
            if previous:
                require(previous['fingerprint'] == fingerprint, 'request_reused', 'Request identifier was already used.', 409)
                return self.public_run(self.data['runs'][previous['run_id']])
            if not match:
                run = self.create(body)
            else:
                run = self.data['runs'].get(match[1])
                require(run is not None, 'not_found', 'Operations run was not found.', 404)
                require(type(body['expected_revision']) is int and body['expected_revision'] == run['revision'],
                        'revision_changed', 'Operations run changed. Refresh and try again.', 409)
                self.action(run, body)
            self.data['requests'][body['request_id']] = {'fingerprint': fingerprint, 'run_id': run['run_id']}
            atomic_json(self.path, self.data)
            if run['status'] == 'running':
                thread = threading.Thread(target=self.execute, args=(run['run_id'], run['_attempt']), daemon=False)
                self.workers[run['_attempt']] = thread
                thread.start()
            return self.public_run(run)

    def available(self, target_id, exclude=None):
        require(not any(r['target_id'] == target_id and r['run_id'] != exclude and r['status'] not in TERMINAL
                        for r in self.data['runs'].values()), 'target_busy', 'Another release operation is active for this target.', 409)

    def create(self, body):
        require(all(isinstance(body[key], str) for key in ('target_id', 'release_id', 'expected_instance')),
                'invalid_request', 'Invalid operations request.', 400)
        target = self.targets.get(body['target_id'])
        require(target is not None, 'not_found', 'Operations target was not found.', 404)
        release = target['releases'].get(body['release_id'])
        require(release is not None, 'not_found', 'Operations release was not found.', 404)
        self.available(body['target_id'])
        now = int(time.time())
        run = {key: target.get(key, '') for key in ('target_id', 'node_name', 'component', 'lane')}
        run.update(run_id=uuid.uuid4().hex, release_id=release['release_id'], from_version=None, to_version=release['version'],
                   status='failed', phase='preflight', revision=1, actor_id=body['actor_id'], created_at=now, updated_at=now,
                   gate_checks=[], pending_requests=None, pending_connections=None, last_error_code=None,
                   events=[{'action': 'create', 'actor_id': body['actor_id'], 'at': now, 'phase': 'preflight'}],
                   _binding=self.binding(target), _expected_instance=body['expected_instance'], _direction='apply')
        try:
            previous, path = self.preflight(target, release, body['expected_instance'])
            run.update(status='ready', from_version=previous['version'], _previous_release=previous['release_id'], _previous_path=path)
            if target['adapter'] == 'static_web' or release.get('rollback', {}).get('release_id') == previous['release_id']:
                run['_rollback_release'] = previous['release_id']
            run['gate_checks'] = [{'name': 'Release preflight', 'passed': True, 'code': 'preflight_passed'}]
            if target['adapter'] == 'home_runtime':
                run.update(status='running', phase='preflight', _preflight_only=True, _attempt=uuid.uuid4().hex,
                           _action_actor=body['actor_id'], gate_checks=[])
        except (OperationError, OSError, ValueError) as error:
            code = error.code if isinstance(error, OperationError) else 'preflight_unavailable'
            run['last_error_code'] = code
            run['gate_checks'] = [{'name': 'Release preflight', 'passed': False, 'code': code}]
        self.data['runs'][run['run_id']] = run
        return run

    def action(self, run, body):
        action = body['action']
        require(isinstance(action, str) and action in self.public_run(run)['allowed_actions'],
                'action_unavailable', 'This operation is not available in the current state.', 409)
        target = self.targets.get(run['target_id'])
        require(target is not None and self.binding(target) == run['_binding'],
                'configuration_changed', 'Operations target configuration changed.', 409)
        self.available(run['target_id'], run['run_id'])
        if action == 'pause':
            require(not run.get('_runtime_mutating'), 'action_unavailable', 'This operation is not available in the current state.', 409)
            run['status'] = 'paused'
        elif action == 'resume':
            if target['adapter'] == 'home_runtime':
                if run.get('_rollback_failed'):
                    active, _, identity = self.current(target)
                    require(active['version'] == run['to_version'], 'reconciliation_blocked',
                            'Current release does not match the recorded operation.', 409)
                    run.update(_expected_instance=identity, _rollback_failed=False,
                               _runtime_journal=str(self.state_dir / (run['run_id'] + '-rollback-' + uuid.uuid4().hex + '.json')))
                # Reconcile through the existing durable rollout journal. Do
                # not infer completion from an image or container alone.
                run.update(status='running', phase='preflight', _preflight_only=True,
                           _attempt=uuid.uuid4().hex, _action_actor=body['actor_id'], last_error_code=None)
                if run.get('_canary'):
                    run['_preflight_only'] = False
                self.touch(run, action, body['actor_id'])
                return
            if run['status'] == 'reconciliation_required':
                active, _, identity = self.current(target)
                desired = run['to_version'] if run['_direction'] == 'apply' else run['from_version']
                if run['phase'] == 'switching' and active['version'] == desired:
                    run.update(status='completed' if run['_direction'] == 'apply' else 'rolled_back', phase='finished', last_error_code=None)
                else:
                    require(identity == run['_expected_instance'], 'reconciliation_blocked',
                            'Current release does not match the recorded operation.', 409)
                    run.update(status='ready', phase='preflight', last_error_code=None)
            else:
                run.update(status='ready', phase='preflight')
            if run['status'] == 'ready':
                release_id = run['release_id'] if run['_direction'] == 'apply' else run['_previous_release']
                try:
                    self.preflight(target, target['releases'][release_id], run['_expected_instance'])
                    run['gate_checks'] = [{'name': 'Release preflight', 'passed': True, 'code': 'preflight_passed'}]
                    run['last_error_code'] = None
                except (OperationError, OSError, ValueError) as error:
                    code = error.code if isinstance(error, OperationError) else 'preflight_unavailable'
                    run.update(status='failed', last_error_code=code)
                    run['gate_checks'] = [{'name': 'Release preflight', 'passed': False, 'code': code}]
        else:
            if action == 'rollback':
                _, _, identity = self.current(target)
                expected = target['releases'][run['release_id']]
                require((target['adapter'] == 'home_runtime' and self.current(target)[0]['version'] == expected['version'])
                        or (target['adapter'] == 'static_web' and identity == expected['version'] + ':' + expected['artifact_digest']),
                        'instance_changed', 'The active instance changed.', 409)
                if target['adapter'] == 'home_runtime':
                    home_runtime.validate_rollback(target, expected, self.owner, trusted_path, require)
                    if run['_direction'] != 'rollback':
                        run.pop('_runtime_journal', None)
                        run.pop('_canary', None)
                run.update(_direction='rollback', _expected_instance=identity)
            run.update(status='running', phase='checking', last_error_code=None, _attempt=uuid.uuid4().hex,
                       _action_actor=body['actor_id'], _preflight_only=False)
        self.touch(run, action, body['actor_id'])

    def execute(self, run_id, attempt):
        with self.lock:
            run = self.data['runs'][run_id]
            target = self.targets[run['target_id']]
            release_id = run['release_id'] if run['_direction'] == 'apply' else run['_previous_release']
            release = target['releases'][release_id]
            if target['adapter'] == 'home_runtime' and run['_direction'] == 'rollback':
                forward = target['releases'][run['release_id']]
                release = forward['rollback']
            expected_instance = run['_expected_instance']
        if target['adapter'] == 'home_runtime':
            self.execute_runtime(run, target, release, attempt)
            return
        try:
            _, previous_path = self.preflight(target, release, expected_instance)
            with self.lock:
                if run['status'] != 'running' or run['_attempt'] != attempt:
                    return
                run['phase'] = 'switching'
                self.touch(run, 'activation_started', run['_action_actor'])
                atomic_json(self.path, self.data)

            destination = Path(target['root']) / 'releases' / release['version']
            publisher.publish(Path(target['root']), None if destination.exists() else Path(release['source']),
                              release['version'], expected_current=previous_path,
                              verify_release=partial(verify_artifact, expected_digest=release['artifact_digest'], owner=self.owner))
            active, _, _ = self.current(target)
            require(active['release_id'] == release_id, 'activation_unconfirmed', 'Release activation could not be verified.', 503)
            with self.lock:
                run.update(status='completed' if run['_direction'] == 'apply' else 'rolled_back', phase='finished')
                self.touch(run, run['status'], run['_action_actor'])
                atomic_json(self.path, self.data)
        except Exception as error:
            with self.lock:
                if run.get('_attempt') != attempt or run['status'] in {'paused', 'ready'}:
                    return
                uncertain = run['phase'] in {'switching', 'finished'}
                run['status'] = 'reconciliation_required' if uncertain else 'failed'
                if uncertain:
                    run['phase'] = 'switching'
                run['last_error_code'] = error.code if isinstance(error, OperationError) else 'execution_failed'
                self.touch(run, 'execution_failed', run['_action_actor'])
                atomic_json(self.path, self.data)

    def persist_canary(self, run, attempt, state):
        with self.lock:
            require(run['_attempt'] == attempt and run['status'] == 'running',
                    'action_unavailable', 'This operation is not available in the current state.', 409)
            run['_canary'] = copy.deepcopy(state)
            atomic_json(self.path, self.data)

    def execute_runtime(self, run, target, release, attempt):
        resources = ExitStack()
        try:
            if run['_direction'] == 'rollback':
                home_runtime.validate_rollback(target, target['releases'][run['release_id']], self.owner, trusted_path, require)
            home_runtime.validate(target, release, self.owner, trusted_path, require)
            with self.lock:
                if run['_attempt'] != attempt or run['status'] != 'running':
                    return
                journal = Path(run.setdefault('_runtime_journal', str(self.state_dir / (run['run_id'] + '-' + run['_direction'] + '.json'))))
                if not journal.exists():
                    self.preflight(target, release, run['_expected_instance'])
                atomic_json(self.path, self.data)
            canary = None
            lifecycle_fd = None
            if target.get('canary_control'):
                canary = home_canary.Canary(target, release, self.owner, trusted_path, require)
                lifecycle_fd = resources.enter_context(home_canary.lifecycle_lock(self.state_dir))
                if run.get('_preflight_only'):
                    checked = home_runtime.invoke(release, journal, lifecycle_fd=lifecycle_fd, active_canary_preflight=True)
                    require(checked.get('deployment_performed') is False
                            and checked.get('phase') == 'preflight_requires_canary_pause',
                            'preflight_unavailable', 'Release preflight is unavailable.', 422)
                    canary.observe()
                    with self.lock:
                        if run['_attempt'] != attempt or run['status'] != 'running':
                            return
                        # Native preflight requires zero traffic and a stopped
                        # watcher. Do not claim it passed before explicit apply.
                        run.update(status='ready', phase='preflight', last_error_code=None,
                                   gate_checks=[{'name': 'Release preflight', 'passed': False, 'code': 'canary_pause_required'}])
                        self.touch(run, 'checking', run['_action_actor'])
                        atomic_json(self.path, self.data)
                    return
                with self.lock:
                    if run['_attempt'] != attempt or run['status'] != 'running':
                        return
                    run['_runtime_mutating'] = True
                    atomic_json(self.path, self.data)
                canary_state = canary.pause(copy.deepcopy(run.get('_canary')),
                                            partial(self.persist_canary, run, attempt))
            # Read-only preflight is expensive and belongs outside the API
            # request and runner lock. Existing requests continue untouched.
            checked = home_runtime.invoke(release, journal, lifecycle_fd=lifecycle_fd)
            require(checked.get('deployment_performed') is False and checked.get('phase') is not None,
                    'preflight_unavailable', 'Release preflight is unavailable.', 422)
            with self.lock:
                if run['_attempt'] != attempt or run['status'] != 'running':
                    return
                run['gate_checks'] = [{'name': 'Release preflight', 'passed': True, 'code': 'preflight_passed'}]
                if run.get('_preflight_only'):
                    run.update(status='ready', phase='preflight', last_error_code=None,
                               gate_checks=[{'name': 'Release preflight', 'passed': True, 'code': 'preflight_passed'}])
                    if checked['phase'] in {'complete', 'rolled_back'}:
                        run.update(status='completed' if checked['phase'] == 'complete' and run['_direction'] == 'apply' else 'rolled_back', phase='finished')
                        if checked['phase'] == 'rolled_back':
                            if run['_direction'] == 'rollback':
                                run.update(status='failed', _rollback_failed=True, last_error_code='execution_failed')
                            else:
                                run['_direction'] = 'rollback'
                    self.touch(run, 'preflight_passed', run['_action_actor'])
                    atomic_json(self.path, self.data)
                    return
            while True:
                with self.lock:
                    if run['_attempt'] != attempt or run['status'] != 'running':
                        return
                    # During a command only the existing operator may change
                    # traffic. Pausing never kills it or an in-flight request.
                    run['_runtime_mutating'] = True
                    run['phase'] = home_runtime.progress(journal, self.owner, trusted_path)
                    self.touch(run, 'activation_started', run['_action_actor'])
                    atomic_json(self.path, self.data)
                outcome = home_runtime.invoke(release, journal, apply=True, lifecycle_fd=lifecycle_fd)
                if canary and outcome.get('result') in {'complete', 'rolled_back'}:
                    # Verify the terminal route/identities before re-enabling
                    # sampling; an image label alone is not completion proof.
                    terminal = home_runtime.invoke(release, journal, lifecycle_fd=lifecycle_fd)
                    require(terminal.get('deployment_performed') is False
                            and terminal.get('phase') == outcome['result'],
                            'activation_unconfirmed', 'Release activation could not be verified.', 503)
                    canary.restore(canary_state, partial(self.persist_canary, run, attempt))
                with self.lock:
                    run['_runtime_mutating'] = False
                    phase = home_runtime.progress(journal, self.owner, trusted_path)
                    if outcome.get('result') in {'complete', 'rolled_back'}:
                        run.update(status='completed' if outcome['result'] == 'complete' and run['_direction'] == 'apply' else 'rolled_back', phase='finished')
                        if outcome['result'] == 'rolled_back':
                            if run['_direction'] == 'rollback':
                                run.update(status='failed', _rollback_failed=True, last_error_code='execution_failed')
                            else:
                                run['_direction'] = 'rollback'
                        self.touch(run, run['status'], run['_action_actor'])
                        run['_runtime_mutating'] = False
                        atomic_json(self.path, self.data)
                        return
                    require(outcome.get('result') == 'pending', 'execution_failed', 'Release execution failed.', 503)
                    run.update(phase=phase)
                    self.touch(run, phase, run['_action_actor'])
                    atomic_json(self.path, self.data)
                # The underlying operator only reports pending when old
                # requests/workers are still draining. No forced timeout.
                time.sleep(1)
        except Exception as error:
            with self.lock:
                if run.get('_attempt') != attempt or run['status'] in {'paused', 'ready'}:
                    return
                run.update(status='reconciliation_required' if not run.get('_preflight_only') else 'failed',
                           last_error_code=error.code if isinstance(error, OperationError) else 'execution_failed',
                           _runtime_mutating=False)
                self.touch(run, 'execution_failed', run['_action_actor'])
                atomic_json(self.path, self.data)
        finally:
            resources.close()


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        self.handle_operation()

    def do_POST(self):
        self.handle_operation()

    def handle_operation(self):
        self.connection.settimeout(10)
        try:
            _, uid, _ = struct.unpack('3i', self.connection.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
            require(uid in self.server.allowed_uids, 'peer_forbidden', 'Operations peer is not authorized.', 403)
            require(not self.headers.get('Transfer-Encoding'), 'invalid_request', 'Invalid operations request.', 400)
            length = int(self.headers.get('Content-Length', '0'))
            require(0 <= length <= 16384, 'invalid_request', 'Invalid operations request.', 400)
            body = json.loads(self.rfile.read(length)) if self.command == 'POST' else None
            data = self.server.operations.request(self.command, self.path, body)
            status, response = 200, {'success': True, 'data': data}
        except OperationError as error:
            status, response = error.status, {'success': False, 'message': error.message, 'code': error.code}
        except (ValueError, TypeError, json.JSONDecodeError):
            status, response = 400, {'success': False, 'message': 'Invalid operations request.', 'code': 'invalid_request'}
        except Exception:
            status, response = 503, {'success': False, 'message': 'Operations service is unavailable.', 'code': 'service_unavailable'}
        raw = json.dumps(response, separators=(',', ':')).encode()
        self.send_response(status)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(raw)))
        self.send_header('Cache-Control', 'no-store')
        self.end_headers()
        self.wfile.write(raw)


class Server(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
    daemon_threads = True

    def __init__(self, path, operations, allowed_uids, mode=0o600, group=None):
        self.operations, self.allowed_uids = operations, set(allowed_uids)
        socket_path = Path(path)
        trusted_path(socket_path.parent, operations.owner, directory=True)
        require(mode in {0o600, 0o660}, 'invalid_socket_mode', 'Operations socket configuration is invalid.', 503)
        if socket_path.exists() or socket_path.is_symlink():
            metadata = socket_path.lstat()
            require(stat.S_ISSOCK(metadata.st_mode) and metadata.st_uid == os.geteuid(),
                    'unsafe_socket', 'Operations socket configuration is invalid.', 503)
            probe = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            try:
                probe.connect(str(socket_path))
            except ConnectionRefusedError:
                socket_path.unlink()
            else:
                raise OperationError('service_running', 'Operations service is already running.', 503)
            finally:
                probe.close()
        old_umask = os.umask(0o177)
        try:
            super().__init__(str(socket_path), Handler)
            if group is not None:
                os.chown(socket_path, -1, group)
            os.chmod(socket_path, mode)
        finally:
            os.umask(old_umask)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--manifest', type=Path, required=True)
    parser.add_argument('--state-dir', type=Path, required=True)
    parser.add_argument('--socket', type=Path, required=True)
    parser.add_argument('--trusted-owner-uid', type=int, default=0)
    parser.add_argument('--allow-uid', type=int, action='append', required=True)
    parser.add_argument('--socket-group', type=int)
    args = parser.parse_args()
    operations = Operations(args.manifest, args.state_dir, args.trusted_owner_uid)
    server = Server(args.socket, operations, args.allow_uid, 0o660 if args.socket_group is not None else 0o600, args.socket_group)
    signal.signal(signal.SIGTERM, lambda *_: threading.Thread(target=server.shutdown, daemon=True).start())
    try:
        server.serve_forever()
    finally:
        server.server_close()
        operations.close()


if __name__ == '__main__':
    main()
