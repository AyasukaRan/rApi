import http.client
import json
import os
from pathlib import Path
import socket
import tempfile
import threading
import subprocess
import unittest
from unittest.mock import patch

import server
import prepare_service


class OperationsTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.web = self.root / 'web'
        self.web.mkdir()
        self.old = self.root / 'old'
        self.new = self.root / 'new'
        for source, version in ((self.old, 'old'), (self.new, 'new')):
            source.mkdir()
            (source / 'index.html').write_text('<html>' + version + '</html>')
            (source / (version + '.js')).write_text(version)
        server.publisher.publish(self.web, self.old, 'old')
        self.manifest = self.root / 'manifest.json'
        self.config = {'schema': 1, 'targets': [
            {'target_id': 'lab-web', 'node_name': 'isolated-lab', 'component': 'web', 'adapter': 'static_web',
             'root': str(self.web), 'releases': [
                 {'release_id': version, 'version': version, 'source': str(source),
                  'artifact_digest': server.tree_digest(source, os.getuid())}
                 for source, version in ((self.old, 'old'), (self.new, 'new'))]},
            {'target_id': 'runtime', 'node_name': 'existing-node', 'component': 'gateway', 'adapter': 'observe',
             'report': str(self.root / 'runtime.json')},
        ]}
        self.manifest.write_text(json.dumps(self.config))
        self.operations = server.Operations(self.manifest, self.root / 'state', os.getuid())
        self.counter = 0

    def test_static_target_exposes_verified_release_without_fabricated_lifecycle(self):
        target = self.operations.request('GET', '/targets')[0]
        self.assertEqual(target['adapter'], 'static_web')
        self.assertEqual(target['current_version'], 'old')
        self.assertIsNotNone(target['active_instance'])
        self.assertIsNotNone(target['last_seen_at'])
        self.assertIsNone(target['runtime_state'])
        self.assertIsNone(target['active_requests'])
        self.assertIsNone(target['blocked_reason'])
        (self.web / 'current' / 'index.html').write_text('tampered')
        target = self.operations.request('GET', '/targets')[0]
        self.assertEqual(target['adapter'], 'static_web')
        self.assertIsNone(target['current_version'])
        self.assertIsNone(target['active_instance'])
        self.assertIsNone(target['last_seen_at'])
        self.assertIsNone(target['runtime_state'])
        self.assertEqual(target['capabilities'], [])
        self.assertEqual(target['blocked_reason'], 'Current release could not be verified.')

    def tearDown(self):
        self.operations.close()
        self.temporary.cleanup()

    def create(self, **overrides):
        self.counter += 1
        target = self.operations.request('GET', '/targets')[0]
        body = {'target_id': 'lab-web', 'release_id': 'new', 'expected_instance': target['active_instance'],
                'request_id': 'create-' + str(self.counter), 'actor_id': 7}
        body.update(overrides)
        return self.operations.request('POST', '/runs', body)

    def action(self, run, action, **overrides):
        self.counter += 1
        body = {'action': action, 'expected_revision': run['revision'], 'request_id': 'action-' + str(self.counter), 'actor_id': 8}
        body.update(overrides)
        return self.operations.request('POST', '/runs/' + run['run_id'] + '/actions', body)

    def joined(self, run):
        for worker in list(self.operations.workers.values()):
            worker.join(timeout=5)
            self.assertFalse(worker.is_alive())
        return self.operations.request('GET', '/runs/' + run['run_id'])

    def test_publish_rollback_preserves_old_assets_and_audit(self):
        run = self.create()
        self.assertEqual(run['status'], 'ready')
        self.assertEqual((self.web / 'current').resolve().name, 'old', 'preflight must not publish')
        self.assertNotIn(str(self.root), json.dumps(run))
        self.action(run, 'apply')
        run = self.joined(run)
        self.assertEqual(run['status'], 'completed')
        self.assertEqual((self.web / 'current').resolve().name, 'new')
        self.assertEqual((self.web / 'retained' / 'old.js').read_text(), 'old')
        self.assertEqual(run['actor_id'], 7)
        self.assertEqual(run['events'][-1]['actor_id'], 8)
        self.action(run, 'rollback')
        run = self.joined(run)
        self.assertEqual(run['status'], 'rolled_back')
        self.assertEqual((self.web / 'current').resolve().name, 'old')
        self.assertEqual((self.web / 'retained' / 'new.js').read_text(), 'new')

    def test_private_daemon_umask_keeps_release_and_retained_directories_readable(self):
        web = self.root / 'restricted-web'
        web.mkdir(mode=0o755)
        for source, version in ((self.old, 'old'), (self.new, 'new')):
            chunks = source / 'assets' / 'nested'
            chunks.mkdir(parents=True)
            (chunks / (version + '.js')).write_text(version)
        previous_umask = os.umask(0o077)
        try:
            server.publisher.publish(web, self.old, 'old')
            server.publisher.publish(web, self.new, 'new')
            server.publisher.publish(web, None, 'old')
        finally:
            os.umask(previous_umask)
        for path in web.rglob('*'):
            if path.is_dir() and not path.is_symlink():
                self.assertEqual(path.stat().st_mode & 0o777, 0o755, str(path.relative_to(web)))
        for version in ('old', 'new'):
            retained = web / 'retained' / 'assets' / 'nested' / (version + '.js')
            self.assertEqual(retained.read_text(), version)
            self.assertEqual(retained.stat().st_mode & 0o777, 0o644)

    def test_idempotency_revision_and_single_active_target(self):
        target = self.operations.request('GET', '/targets')[0]
        body = {'target_id': 'lab-web', 'release_id': 'new', 'expected_instance': target['active_instance'],
                'request_id': 'repeat', 'actor_id': 7}
        run = self.operations.request('POST', '/runs', body)
        self.assertEqual(self.operations.request('POST', '/runs', body)['run_id'], run['run_id'])
        for operation, expected in [
            (lambda: self.operations.request('POST', '/runs', dict(body, actor_id=9)), 'request_reused'),
            (lambda: self.create(), 'target_busy'),
            (lambda: self.action(run, 'apply', expected_revision=99), 'revision_changed'),
        ]:
            with self.assertRaises(server.OperationError) as error:
                operation()
            self.assertEqual(error.exception.code, expected)
        self.assertEqual((self.web / 'current').resolve().name, 'old')

    def test_pause_resume_does_not_activate_until_apply(self):
        run = self.create()
        run = self.action(run, 'pause')
        self.assertEqual(run['allowed_actions'], ['resume'])
        run = self.action(run, 'resume')
        self.assertEqual(run['status'], 'ready')
        self.assertEqual((self.web / 'current').resolve().name, 'old')
        self.action(run, 'apply')
        self.assertEqual(self.joined(run)['status'], 'completed')

    def test_paused_worker_cannot_publish_after_resume(self):
        run = self.create()
        started, release = threading.Event(), threading.Event()
        original = self.operations.preflight

        def held_preflight(*args):
            if threading.current_thread() == threading.main_thread():
                return original(*args)
            started.set()
            if not release.wait(5):
                raise AssertionError('test did not release preflight')
            return original(*args)

        with patch.object(self.operations, 'preflight', side_effect=held_preflight):
            run = self.action(run, 'apply')
            self.assertTrue(started.wait(5))
            run = self.action(run, 'pause')
            run = self.action(run, 'resume')
            release.set()
            run = self.joined(run)
        self.assertEqual(run['status'], 'ready')
        self.assertEqual((self.web / 'current').resolve().name, 'old')
        self.action(run, 'apply')
        self.assertEqual(self.joined(run)['status'], 'completed')

    def test_failed_preflight_and_changed_artifact_cannot_publish(self):
        run = self.create(expected_instance='stale')
        self.assertEqual(run['status'], 'failed')
        self.assertEqual(run['last_error_code'], 'instance_changed')
        self.assertEqual(run['allowed_actions'], [])
        run = self.create()
        (self.new / 'new.js').write_text('changed')
        self.action(run, 'apply')
        run = self.joined(run)
        self.assertEqual(run['status'], 'failed')
        self.assertEqual(run['last_error_code'], 'artifact_changed')
        self.assertEqual((self.web / 'current').resolve().name, 'old')

    def test_existing_publisher_checks_current_under_lock(self):
        with self.assertRaisesRegex(ValueError, 'current release changed'):
            server.publisher.publish(self.web, self.new, 'new', expected_current=self.web / 'releases' / 'unexpected')
        self.assertFalse((self.web / 'releases' / 'new').exists())
        self.assertEqual((self.web / 'current').resolve().name, 'old')

    def test_copied_release_is_verified_before_activation(self):
        run = self.create()
        original = server.publisher.shutil.copytree

        def changed_copy(source, destination, *args, **kwargs):
            result = original(source, destination, *args, **kwargs)
            (destination / 'index.html').write_text('changed during transfer')
            return result

        with patch.object(server.publisher.shutil, 'copytree', side_effect=changed_copy):
            self.action(run, 'apply')
            run = self.joined(run)
        self.assertEqual(run['status'], 'reconciliation_required')
        self.assertEqual(run['last_error_code'], 'artifact_changed')
        self.assertEqual((self.web / 'current').resolve().name, 'old')

    def test_restart_requires_reconciliation_without_replaying_publish(self):
        run = self.create()
        stored = self.operations.data['runs'][run['run_id']]
        stored.update(status='running', phase='switching')
        server.atomic_json(self.operations.path, self.operations.data)
        server.publisher.publish(self.web, self.new, 'new')
        self.operations.close()
        self.operations = server.Operations(self.manifest, self.root / 'state', os.getuid())
        run = self.operations.request('GET', '/runs/' + run['run_id'])
        self.assertEqual(run['status'], 'reconciliation_required')
        self.assertEqual(len(self.operations.workers), 0)
        run = self.action(run, 'resume')
        self.assertEqual(run['status'], 'completed')
        self.assertEqual((self.web / 'current').resolve().name, 'new')

    def test_failed_activation_is_uncertain_and_hides_exception(self):
        run = self.create()
        with patch.object(server.publisher, 'publish', side_effect=RuntimeError('secret source /private/token')):
            self.action(run, 'apply')
            run = self.joined(run)
        self.assertEqual(run['status'], 'reconciliation_required')
        self.assertNotIn('secret', json.dumps(run))
        run = self.action(run, 'resume')
        self.assertEqual(run['status'], 'ready')
        self.assertEqual((self.web / 'current').resolve().name, 'old')

    def test_completion_write_failure_requires_reconciliation(self):
        run = self.create()
        original = server.atomic_json

        def fail_completion(path, value):
            if value['runs'][run['run_id']]['status'] == 'completed':
                raise OSError('cannot persist completion')
            return original(path, value)

        with patch.object(server, 'atomic_json', side_effect=fail_completion):
            self.action(run, 'apply')
            run = self.joined(run)
        self.assertEqual(run['status'], 'reconciliation_required')
        self.assertEqual((self.web / 'current').resolve().name, 'new')
        run = self.action(run, 'resume')
        self.assertEqual(run['status'], 'completed')

    def test_read_only_targets_require_fresh_external_evidence(self):
        target = self.operations.request('GET', '/targets')[1]
        self.assertIsNone(target['runtime_state'])
        self.assertEqual(target['capabilities'], [])
        report = {'target_id': 'runtime', 'observed_at': int(server.time.time()), 'current_version': 'ran-123',
                  'active_instance': 'process-1', 'runtime_state': 'draining', 'active_requests': 4, 'env': 'secret'}
        (self.root / 'runtime.json').write_text(json.dumps(report))
        target = self.operations.request('GET', '/targets')[1]
        self.assertEqual(target['runtime_state'], 'draining')
        self.assertEqual(target['active_requests'], 4)
        self.assertNotIn('secret', json.dumps(target))
        report['observed_at'] -= 100
        (self.root / 'runtime.json').write_text(json.dumps(report))
        self.assertIsNone(self.operations.request('GET', '/targets')[1]['runtime_state'])
        for invalid in ([], None, {'observed_at': True}):
            (self.root / 'runtime.json').write_text(json.dumps(invalid))
            self.assertIsNone(self.operations.request('GET', '/targets')[1]['runtime_state'])

    def test_interrupted_rollback_resumes_with_explicit_rollback_action(self):
        run = self.create()
        self.action(run, 'apply')
        run = self.joined(run)
        with patch.object(server.publisher, 'publish', side_effect=RuntimeError('interrupted')):
            self.action(run, 'rollback')
            run = self.joined(run)
        self.assertEqual(run['status'], 'reconciliation_required')
        run = self.action(run, 'resume')
        self.assertEqual(run['direction'], 'rollback')
        self.assertEqual(run['allowed_actions'], ['rollback', 'pause'])
        self.action(run, 'rollback')
        self.assertEqual(self.joined(run)['status'], 'rolled_back')

    def test_untrusted_inputs_and_symlink_artifacts_are_rejected(self):
        with self.assertRaises(server.OperationError):
            self.create(command='arbitrary')
        with self.assertRaises(server.OperationError):
            self.create(actor_id=True)
        (self.new / 'link').symlink_to(self.old / 'index.html')
        run = self.create()
        self.assertEqual(run['status'], 'failed')
        self.assertEqual(run['last_error_code'], 'unsafe_path')
        self.assertEqual(run['allowed_actions'], [])
        self.manifest.chmod(0o666)
        with self.assertRaises(server.OperationError):
            server.Operations(self.manifest, self.root / 'other-state', os.getuid())

    def test_unix_socket_enforces_peer_uid_and_error_contract(self):
        listener = server.Server(self.root / 'operations.sock', self.operations, [os.getuid()])
        thread = threading.Thread(target=listener.serve_forever)
        thread.start()
        try:
            def request(path, body=None):
                connection = http.client.HTTPConnection('localhost')
                connection.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                connection.sock.connect(str(self.root / 'operations.sock'))
                connection.request('POST' if body is not None else 'GET', path, body=body)
                response = connection.getresponse()
                result = response.status, json.loads(response.read())
                connection.close()
                return result

            self.assertEqual((self.root / 'operations.sock').stat().st_mode & 0o777, 0o600)
            status, result = request('/targets')
            self.assertEqual(status, 200)
            self.assertTrue(result['success'])
            status, result = request('/runs', '{"actor_id":true}')
            self.assertEqual(status, 400)
            self.assertEqual(result['code'], 'invalid_request')
            listener.allowed_uids = {os.getuid() + 10000}
            status, result = request('/targets')
            self.assertEqual(status, 403)
            self.assertEqual(result['code'], 'peer_forbidden')
        finally:
            listener.shutdown()
            listener.server_close()
            thread.join()

    def runtime_registry(self):
        tools = self.root / 'trusted-tools'
        tools.mkdir()
        for name in server.home_runtime.FILES:
            (tools / name).write_bytes(server.home_runtime.TOOL.with_name(name).read_bytes())
        tool_path = patch.object(server.home_runtime, 'TOOL', tools / 'rolling_release.py')
        tool_path.start()
        self.addCleanup(tool_path.stop)
        releases = []
        for version, base in (('old', 'initial'), ('new', 'old'), ('next', 'new')):
            receipt = self.root / (version + '-receipt.json')
            receipt.write_text(json.dumps({'version': version, 'result': 'passed', 'image': 'new-api:' + version,
                                           'image_id': 'image-' + version, 'runtime_base': 'new-api:' + base, 'runtime_base_id': 'image-' + base}))
            releases.append({'release_id': version, 'version': version, 'receipt': str(receipt),
                             'backup': str(receipt), 'artifact_digest': server.hashlib.sha256(receipt.read_bytes()).hexdigest()})
        reverse = self.root / 'next-to-new-receipt.json'
        reverse.write_text(json.dumps(dict(json.loads(Path(releases[1]['receipt']).read_bytes()),
                                          runtime_base='new-api:next', runtime_base_id='image-next')))
        releases[2]['rollback'] = dict(releases[1], receipt=str(reverse),
                                       artifact_digest=server.hashlib.sha256(reverse.read_bytes()).hexdigest())
        self.operations.close()
        self.manifest.write_text(json.dumps({'schema': 1, 'targets': [{
            'target_id': 'home-runtime', 'node_name': 'ran-110', 'component': 'all',
            'adapter': 'home_runtime', 'releases': releases}]}))
        self.operations = server.Operations(self.manifest, self.root / 'runtime-state', os.getuid())
        self.runtime_version = 'old'

    def runtime_process(self, args, **kwargs):
        self.assertNotIn('shell', kwargs)
        if args[:2] == ['docker', 'inspect']:
            result = [{'Id': 'container-' + self.runtime_version, 'Image': 'image-' + self.runtime_version,
                       'State': {'Running': True}, 'Config': {
                           'Env': ['NODE_NAME=ran-110', 'APP_COMPONENT=all'],
                           'Labels': {'org.opencontainers.image.version': self.runtime_version}}}]
        else:
            self.assertEqual(Path(args[1]).name, 'rolling_release.py')
            journal = Path(args[args.index('--state') + 1])
            receipt = json.loads(Path(args[args.index('--release') + 1]).read_bytes())
            if not journal.exists():
                self.assertEqual(receipt['runtime_base'], 'new-api:' + self.runtime_version)
            if '--apply' in args:
                self.assertIsNone(kwargs['timeout'], 'never kill an apply subprocess during drain')
                self.runtime_version = json.loads(Path(args[args.index('--release') + 1]).read_bytes())['version']
                server.atomic_json(journal, {'phase': 'complete'})
                result = {'phase': 'complete', 'result': 'complete'}
            else:
                result = {'phase': json.loads(journal.read_bytes())['phase'] if journal.exists() else 'preflight_passed',
                          'deployment_performed': False}
        return subprocess.CompletedProcess(args, 0, json.dumps(result).encode(), b'')

    def test_runtime_preflight_publish_and_registered_reverse_release(self):
        self.runtime_registry()
        with patch.object(server.home_runtime.subprocess, 'run', side_effect=self.runtime_process):
            releases = self.operations.request('GET', '/releases?target_id=home-runtime')
            self.assertEqual([item['release_id'] for item in releases if item['compatible']], ['new'])
            receipt = self.root / 'new-receipt.json'
            original = receipt.read_bytes()
            receipt.write_text('{}')
            blocked = self.operations.request('GET', '/releases?target_id=home-runtime')
            self.assertFalse(next(item for item in blocked if item['release_id'] == 'new')['compatible'])
            receipt.write_bytes(original)
            self.runtime_version = 'unregistered'
            self.assertTrue(all(not item['compatible'] for item in self.operations.request('GET', '/releases?target_id=home-runtime')))
            self.runtime_version = 'old'
            run = self.joined(self.create(target_id='home-runtime', expected_instance='container-old:image-old'))
            self.assertEqual(run['status'], 'ready')
            self.assertEqual(self.runtime_version, 'old')
            self.action(run, 'apply')
            run = self.joined(run)
            self.assertEqual(run['status'], 'completed')
            self.assertEqual(self.runtime_version, 'new')
            self.assertEqual(run['allowed_actions'], [], 'no rollback without an explicit verified reverse receipt')
            self.assertEqual(self.operations.request('GET', '/targets')[0]['capabilities'], ['publish'])
            with self.assertRaises(server.OperationError):
                self.action(run, 'rollback')
            run = self.joined(self.create(target_id='home-runtime', release_id='next', expected_instance='container-new:image-new'))
            self.action(run, 'apply')
            run = self.joined(run)
            self.assertEqual(self.runtime_version, 'next')
            self.assertEqual(run['allowed_actions'], ['rollback'])
            self.action(run, 'rollback')
            run = self.joined(run)
            self.assertEqual(run['status'], 'rolled_back')
            self.assertEqual(self.runtime_version, 'new')
            self.assertEqual(json.loads((self.root / 'new-receipt.json').read_bytes())['runtime_base'], 'new-api:old')
            self.assertNotIn(str(self.root), json.dumps(run))
            target = self.operations.targets['home-runtime']
            reverse = target['releases']['next']['rollback']
            path = Path(reverse['receipt'])
            altered = dict(json.loads(path.read_bytes()), image_id='different-image')
            path.write_text(json.dumps(altered))
            reverse['artifact_digest'] = server.hashlib.sha256(path.read_bytes()).hexdigest()
            with self.assertRaises(server.OperationError) as failure:
                server.home_runtime.validate_rollback(target, target['releases']['next'], os.getuid(), server.trusted_path, server.require)
            self.assertEqual(failure.exception.code, 'invalid_artifact')

    def test_runtime_failed_reverse_restores_current_and_can_retry_without_rewriting_journal(self):
        self.runtime_registry()
        with patch.object(server.home_runtime.subprocess, 'run', side_effect=self.runtime_process):
            first = self.joined(self.create(target_id='home-runtime', expected_instance='container-old:image-old'))
            self.action(first, 'apply')
            self.joined(first)
            run = self.joined(self.create(target_id='home-runtime', release_id='next', expected_instance='container-new:image-new'))
            self.action(run, 'apply')
            run = self.joined(run)

        def restore_current(args, **kwargs):
            if '--apply' in args:
                journal = Path(args[args.index('--state') + 1])
                server.atomic_json(journal, {'phase': 'rolled_back'})
                return subprocess.CompletedProcess(args, 1, b'{"result":"rolled_back","phase":"rolled_back"}', b'')
            return self.runtime_process(args, **kwargs)

        with patch.object(server.home_runtime.subprocess, 'run', side_effect=restore_current):
            self.action(run, 'rollback')
            run = self.joined(run)
        self.assertEqual(run['status'], 'failed')
        self.assertEqual(self.runtime_version, 'next')
        old_journal = Path(self.operations.data['runs'][run['run_id']]['_runtime_journal'])
        self.assertEqual(json.loads(old_journal.read_bytes())['phase'], 'rolled_back')
        # A process restart reconciles the terminal native journal without claiming B became active.
        self.operations.data['runs'][run['run_id']].update(status='reconciliation_required', _rollback_failed=False)
        with patch.object(server.home_runtime.subprocess, 'run', side_effect=self.runtime_process):
            run = self.operations.request('GET', '/runs/' + run['run_id'])
            self.action(run, 'resume')
            run = self.joined(run)
            self.assertEqual(run['status'], 'failed')
            self.action(run, 'resume')
            run = self.joined(run)
            self.assertEqual(run['status'], 'ready')
            self.action(run, 'rollback')
            run = self.joined(run)
        self.assertEqual(run['status'], 'rolled_back')
        self.assertEqual(self.runtime_version, 'new')
        self.assertEqual(json.loads(old_journal.read_bytes())['phase'], 'rolled_back')
        self.assertNotEqual(str(old_journal), self.operations.data['runs'][run['run_id']]['_runtime_journal'])

    def test_runtime_long_drain_keeps_operation_exclusive_and_never_stops_request(self):
        self.runtime_registry()
        draining, finish = threading.Event(), threading.Event()

        def process(args, **kwargs):
            if '--apply' in args:
                journal = Path(args[args.index('--state') + 1])
                server.atomic_json(journal, {'phase': 'drain_old'})
                draining.set()
                self.assertTrue(finish.wait(5), 'test must finish the request naturally')
            return self.runtime_process(args, **kwargs)

        with patch.object(server.home_runtime.subprocess, 'run', side_effect=process):
            run = self.joined(self.create(target_id='home-runtime', expected_instance='container-old:image-old'))
            self.action(run, 'apply')
            try:
                self.assertTrue(draining.wait(5))
                current = self.operations.request('GET', '/runs/' + run['run_id'])
                self.assertEqual(current['phase'], 'draining')
                self.assertEqual(current['status'], 'running')
                self.assertEqual(current['allowed_actions'], [])
                self.assertEqual(self.runtime_version, 'old')
                with self.assertRaises(server.OperationError) as error:
                    self.create(target_id='home-runtime', expected_instance='container-old:image-old')
                self.assertEqual(error.exception.code, 'target_busy')
            finally:
                finish.set()
            self.assertEqual(self.joined(run)['status'], 'completed')

    def test_runtime_failure_requires_read_only_reconciliation_and_hides_output(self):
        self.runtime_registry()
        with patch.object(server.home_runtime.subprocess, 'run', side_effect=self.runtime_process):
            run = self.joined(self.create(target_id='home-runtime', expected_instance='container-old:image-old'))
        def fail_apply(args, **kwargs):
            if '--apply' in args:
                return subprocess.CompletedProcess(args, 1, b'{"result":"failed","error_code":"secret"}', b'private')
            return self.runtime_process(args, **kwargs)
        with patch.object(server.home_runtime.subprocess, 'run', side_effect=fail_apply):
            self.action(run, 'apply')
            run = self.joined(run)
            self.assertEqual(run['status'], 'reconciliation_required')
            self.assertNotIn('secret', json.dumps(run))
            self.assertEqual(self.runtime_version, 'old')
            self.action(run, 'resume')
            run = self.joined(run)
            self.assertEqual(run['status'], 'ready')
            self.assertEqual(self.runtime_version, 'old')

    def test_canary_publish_defers_native_preflight_and_preserves_policy_on_resume(self):
        self.runtime_registry()
        target = self.operations.targets['home-runtime']
        target['canary_control'] = {'fixture': True}
        events = []
        failed = [True]

        class CanaryFixture:
            def observe(self):
                events.append('observe')
                return {'phase': 'pausing', 'percent': 1, 'watcher': {'pid': 7, 'start': 'original'}}

            def pause(self, saved, persist):
                events.append('pause')
                if saved is None:
                    saved = self.observe()
                self_outer.assertEqual(saved['percent'], 1)
                saved['phase'] = 'paused'
                persist(saved)
                return saved

            def restore(self, saved, persist):
                events.append('restore')
                self_outer.assertEqual(saved['percent'], 1)
                saved['phase'] = 'restored'
                persist(saved)

        self_outer = self

        def process(args, **kwargs):
            if args[:2] != ['docker', 'inspect']:
                self.assertEqual(len(kwargs['pass_fds']), 1, 'native child retains the lifecycle fence')
                events.append('apply' if '--apply' in args else 'native_check')
                if '--active-canary-preflight' in args:
                    return subprocess.CompletedProcess(args, 0, b'{"phase":"preflight_requires_canary_pause","deployment_performed":false}', b'')
                if failed[0]:
                    return subprocess.CompletedProcess(args, 1, b'{"result":"failed"}', b'')
            return self.runtime_process(args, **kwargs)

        with patch.object(server.home_canary, 'Canary', return_value=CanaryFixture()), \
                patch.object(server.home_runtime.subprocess, 'run', side_effect=process):
            run = self.joined(self.create(target_id='home-runtime', expected_instance='container-old:image-old'))
            self.assertEqual(run['status'], 'ready')
            self.assertEqual(run['gate_checks'][0]['code'], 'canary_pause_required')
            self.assertFalse(run['gate_checks'][0]['passed'], 'full preflight has not run while canary is active')
            self.assertEqual(events, ['native_check', 'observe'])
            self.action(run, 'apply')
            run = self.joined(run)
            self.assertEqual(run['status'], 'reconciliation_required')
            saved = self.operations.data['runs'][run['run_id']]['_canary']
            self.assertEqual((saved['phase'], saved['percent']), ('paused', 1))
            self.assertNotIn('restore', events)
            self.assertEqual(self.runtime_version, 'old')
            failed[0] = False
            self.action(run, 'resume')
            run = self.joined(run)
            self.assertEqual(run['status'], 'completed')
            self.assertTrue(run['gate_checks'][0]['passed'])
            self.assertEqual(events[-5:], ['pause', 'native_check', 'apply', 'native_check', 'restore'])
            self.assertEqual(self.runtime_version, 'new')
            self.assertNotIn('_canary', run)

    def test_canary_original_zero_without_watcher_never_starts_one(self):
        control = object.__new__(server.home_canary.Canary)
        control.require = server.require
        control.unit = lambda: {'ActiveState': 'inactive', 'MainPID': '0'}
        control.config = self.root / 'config'
        control.receipt = self.root
        control.prepared = {'edge_id': 'fixture'}
        saved = {'phase': 'paused', 'percent': 0, 'watcher': None}
        snapshots = []
        with patch.object(server.home_canary.subprocess, 'run') as process, \
                patch.object(server.home_canary.canary, 'bound_edge'), \
                patch.object(server.home_canary.frontend_operations, 'canary_binding'):
            control.restore(saved, lambda value: snapshots.append(dict(value)))
        process.assert_not_called()
        self.assertEqual(snapshots, [{'phase': 'restored', 'percent': 0, 'watcher': None}])

    def test_canary_lifecycle_fence_excludes_another_operation(self):
        with server.home_canary.lifecycle_lock(self.root) as descriptor:
            self.assertGreaterEqual(descriptor, 0)
            with self.assertRaises(BlockingIOError):
                with server.home_canary.lifecycle_lock(self.root):
                    self.fail('another lifecycle acquired the fence')
        with server.home_canary.lifecycle_lock(self.root):
            pass

    def test_canary_unit_requires_graceful_process_only_stop(self):
        control = object.__new__(server.home_canary.Canary)
        control.require = server.require
        control.owner = os.getuid()
        control.trusted_path = server.trusted_path
        unit_file = self.root / 'watch.service'
        unit_file.write_text('[Service]\nKillMode=process\n')
        control.policy = {'unit_files': {str(unit_file): server.hashlib.sha256(unit_file.read_bytes()).hexdigest()}}
        properties = dict(FragmentPath=str(unit_file), DropInPaths='', NeedDaemonReload='no',
                          ActiveState='active', SubState='running', MainPID='7', InvocationID='original',
                          TimeoutStopUSec='infinity', SendSIGKILL='no', KillMode='process')
        for key, value in ((None, None), ('KillMode', 'control-group'), ('SendSIGKILL', 'yes'),
                           ('TimeoutStopUSec', '2min'), ('NeedDaemonReload', 'yes')):
            with self.subTest(key=key):
                state = dict(properties)
                if key:
                    state[key] = value
                result = subprocess.CompletedProcess([], 0, '\n'.join(k + '=' + v for k, v in state.items()).encode())
                with patch.object(server.home_canary.subprocess, 'run', return_value=result):
                    if key:
                        with self.assertRaises(server.OperationError):
                            control.unit()
                    else:
                        self.assertEqual(control.unit()['KillMode'], 'process')

    def test_independent_service_reuses_auth_and_exposes_no_runtime_control(self):
        baseline = {'State': {'Running': True}, 'Image': 'sha256:pinned', 'Config': {'Env': [
            'SESSION_SECRET=existing-session', 'CRYPTO_SECRET=existing-crypto', 'SQL_DSN=postgres://private',
            'REDIS_CONN_STRING=redis://private', 'NODE_NAME=ran-110', 'AUTH_CACHE_LEGACY_FENCE_KEYS=true',
            'SESSION_COOKIE_SECURE=true', 'SESSION_COOKIE_TRUSTED_URL=https://operations.example.test']},
            'NetworkSettings': {'Networks': {'existing': {}}}}
        config = prepare_service.configuration(baseline, 'existing', '/private/run', '/private/data')
        management = config['services']['management']
        self.assertEqual(management['environment']['SESSION_SECRET'], 'existing-session')
        self.assertEqual(management['environment']['CRYPTO_SECRET'], 'existing-crypto')
        self.assertEqual(management['environment']['APP_COMPONENT'], 'management')
        self.assertEqual(management['environment']['AUTH_CACHE_LEGACY_FENCE_KEYS'], 'true')
        self.assertNotIn('ports', management)
        self.assertNotIn('docker.sock', json.dumps(management))
        self.assertEqual(config['networks']['private'], {'name': 'existing', 'external': True})
        for missing in ('SESSION_COOKIE_SECURE', 'SESSION_COOKIE_TRUSTED_URL'):
            insecure = dict(baseline, Config={'Env': [entry for entry in baseline['Config']['Env'] if not entry.startswith(missing + '=')]})
            with self.assertRaises(server.OperationError):
                prepare_service.configuration(insecure, 'existing', '/private/run', '/private/data')
        http_baseline = dict(baseline, Config={'Env': [entry for entry in baseline['Config']['Env']
            if not entry.startswith(('SESSION_COOKIE_SECURE=', 'SESSION_COOKIE_TRUSTED_URL='))] + ['SESSION_COOKIE_SECURE=false']})
        before = json.dumps(http_baseline, sort_keys=True)
        secure = prepare_service.configuration(http_baseline, 'existing', '/private/run', '/private/data',
                                               'https://operations.example.test')['services']['management']['environment']
        self.assertEqual(secure['SESSION_COOKIE_SECURE'], 'true')
        self.assertEqual(secure['SESSION_COOKIE_TRUSTED_URL'], 'https://operations.example.test')
        for key in ('SESSION_SECRET', 'CRYPTO_SECRET', 'SQL_DSN', 'REDIS_CONN_STRING', 'AUTH_CACHE_LEGACY_FENCE_KEYS'):
            self.assertEqual(secure[key], management['environment'][key])
        self.assertEqual(json.dumps(http_baseline, sort_keys=True), before)
        for origin in ('http://operations.example.test', 'https://user@operations.example.test', 'https://*.example.test',
                       'https://operations.example.test/path', 'https://operations.example.test?x=1',
                       'https://operations.example.test#fragment', 'https://a.example,https://b.example',
                       'https://operations.example.test:invalid', 'https://operations.example.test:0', 'https://',
                       'https://operations.example.test\n'):
            with self.assertRaises(server.OperationError, msg=origin):
                prepare_service.configuration(http_baseline, 'existing', '/private/run', '/private/data', origin)
        baseline['Config']['Env'] = ['NODE_NAME=ran-110']
        with self.assertRaises(server.OperationError):
            prepare_service.configuration(baseline, 'existing', '/private/run', '/private/data')

    def test_cloudflare_private_entry_preserves_existing_model_and_frp_routes(self):
        import re
        edge = 'events {} http { upstream home_web { server web:3000; } server { listen 8079; location / { proxy_pass http://model; } } }\n'
        frp = 'server { listen unix:/run/newapi-frp/nginx-1.30.7.sock proxy_protocol; location / { proxy_pass http://original; } }'
        ingress = 'events {} http { ' + frp + '\nserver { listen unix:/run/newapi-frp/cloudflare/nginx-1.30.7.sock; location / { proxy_pass http://original; } } }'
        locations = Path(__file__).with_name('edge-locations.conf').read_text()
        endpoint = dict(edge_ip='10.1.2.14', ingress_ip='10.1.2.8', hostname='operations.example.test')
        actual_edge, actual_ingress = prepare_service.cloudflare_configuration(edge, ingress, locations, **endpoint)
        self.assertIn(frp, actual_ingress)
        for before, after, name in ((edge, actual_edge, 'private'), (ingress, actual_ingress, 'cloudflare')):
            self.assertEqual(re.sub(r'\n# independent-operations ' + name + r' begin\n.*?# independent-operations ' + name + r' end\n', '', after, flags=re.S), before)
        self.assertIn('listen 10.1.2.14:18084;', actual_edge)
        self.assertIn('allow 10.1.2.8;\n deny all;', actual_edge)
        self.assertIn('if ($http_x_forwarded_proto != https) { return 403; }', actual_ingress)
        for kwargs in ({'edge_ip': '0.0.0.0'}, {'edge_ip': '8.8.8.8'}, {'ingress_ip': '127.0.0.1'},
                       {'hostname': '*.example.test'}, {'hostname': 'example.test; malicious'}, {'edge_ip': '10.1.2.8'}):
            with self.subTest(kwargs=kwargs), self.assertRaises(server.OperationError):
                prepare_service.cloudflare_configuration(edge, ingress, locations, **{**endpoint, **kwargs})
        for changed_edge, changed_ingress in ((actual_edge, ingress), (edge, actual_ingress),
                                               (edge.replace('events {}', 'worker_shutdown_timeout 10s; events {}'), ingress),
                                               (edge, ingress.replace('/cloudflare/', '/wrong/'))):
            with self.assertRaises(server.OperationError):
                prepare_service.cloudflare_configuration(changed_edge, changed_ingress, locations, **endpoint)


if __name__ == '__main__':
    unittest.main()
