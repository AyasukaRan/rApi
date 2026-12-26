"""Deterministic release control-flow checks; no Docker or production access."""
import argparse
import contextlib
import copy
import fcntl
import hashlib
import io
import json
from pathlib import Path
import socket
import shutil
import subprocess
import tempfile
import unittest
from unittest.mock import Mock, patch

import rolling_release as release
import frontend_operations as frontend
import satellite_release as satellite
import satellite_handoff as handoff
import build_receipt as build
import registry_versions as registry


DRAIN_FAILURE_LOGS = (
    'pending quota updates did not finish: database unavailable',
    'request trace writes did not finish: disk unavailable',
    'failed to persist performance metrics during shutdown: database unavailable',
    'server forced to shutdown',
    '服务未能正常关闭，已强制退出',
    'error refunding billing source: database unavailable',
    '退还资金来源出错: database unavailable',
    'error refunding subscription extra reserved quota: database unavailable',
    '退还订阅额外预扣的额度出错: database unavailable',
    'error refunding token quota: database unavailable',
    '退还令牌额度出错: database unavailable',
    'error adjusting token quota after funding settled (userId=1, tokenId=2, delta=-3): database unavailable',
    '资金来源已结算，调整令牌额度时出错 (userId=1, tokenId=2, delta=-3): database unavailable',
    'Terminal financial intent is not confirmed durable; reservation retained; operator reconciliation required: request-1',
    '请求终态计费记录尚未确认持久化；保留预扣额度，需人工核对：request-1',
)
DURABLE_PROJECTION_LOGS = '\n'.join((
    'request wallet committed; quota cache projection failed: redis unavailable',
    'request token committed; quota cache projection failed: redis unavailable',
    'Terminal financial intent cleanup remains pending after SQL handoff: request-1',
    'batch update finished',
    'server exited',
))


@contextlib.contextmanager
def root_owned_files():
    actual_stat = release.os.fstat

    def root_stat(descriptor):
        metadata = actual_stat(descriptor)
        return argparse.Namespace(st_mode=metadata.st_mode, st_uid=0)

    with patch.object(release.os, 'fstat', side_effect=root_stat), patch.object(release.os, 'geteuid', return_value=0):
        yield


def app(image, identity, running=True):
    return {'Id': identity, 'Image': image, 'Config': {'Labels': {}, 'Env': ['A=one', 'B=two=three'],
            'Cmd': ['run', '--serve'], 'Healthcheck': {'Test': ['CMD', 'probe']}},
            'HostConfig': {'Binds': ['b:/b', 'a:/a'], 'PortBindings': {'3000/tcp': [
                {'HostIp': '127.0.0.1', 'HostPort': '18081'}, {'HostIp': '::1', 'HostPort': '18081'}]}},
            'Mounts': [{'Source': 'b', 'Destination': '/b', 'RW': True}, {'Source': 'a', 'Destination': '/a', 'RW': True}],
            'NetworkSettings': {'Networks': {release.NETWORK: {}}},
            'State': {'Running': running, 'ExitCode': 0, 'OOMKilled': False}}


class FakeRollout(release.Rollout):
    def __init__(self):
        self.args = argparse.Namespace(state=Path('/private/release.json'))
        self.state = {'phase': 'prepared', 'old_id': 'old-container', 'old_version': 'old', 'edges': {}}
        self.release = {'image_id': 'new', 'runtime_base_id': 'old', 'version': 'new'}
        self.original, self.final, self.compose = b'old', b'new', b'old'
        self.containers = {release.APP: app('old', 'old-container')}
        self.events, self.pending = [], set()
        self.route = release.APP
        self.fail_bridge = self.fail_main = self.fail_restore = self.fail_stop = False

    def inspect(self, name, optional=False):
        item = self.containers.get(name)
        if not optional and item is None:
            raise RuntimeError('missing_container')
        return item

    def guard(self):
        self.events.append('guard')

    def save(self, phase=None, **values):
        if phase:
            self.state['phase'] = phase
        self.state.update(values)

    def ready(self, name, old=False):
        self.events.append('ready:' + name + (':old' if old else ''))
        if name == release.BRIDGE and self.fail_bridge:
            raise RuntimeError('bridge_failed')
        if name == release.APP and not old and self.fail_main:
            raise RuntimeError('master_failed')
        if old and self.fail_restore:
            raise RuntimeError('restore_failed')
        assert self.containers[name]['State']['Running']

    def compose_up(self, bridge=False):
        name = release.BRIDGE if bridge else release.APP
        image = 'new' if bridge or self.compose == self.final else 'old'
        self.containers[name] = app(image, image + '-container')
        self.events.append('start:' + name + ':' + image)
        self.assert_service()

    def assert_service(self):
        assert self.containers[self.route]['State']['Running'], 'stopped the serving application'
        masters = [name for name, item in self.containers.items() if item['State']['Running'] and name != release.BRIDGE]
        assert len(masters) <= 1, 'overlapping masters'

    def replace_compose(self, content):
        self.compose = content

    def switch(self, key, current, candidate, version):
        assert self.route == current
        assert self.containers[candidate]['State']['Running']
        self.events.append('switch:' + key)
        self.route = candidate
        self.assert_service()

    def drained(self, key):
        self.events.append('drain:' + key)
        return key not in self.pending

    def require_route(self, key, target, old=False, victim=None):
        release.check(self.route == target and key not in self.pending, 'serving_route_changed')
        self.ready(target, old=old)

    def stop(self, name, unserved=False):
        assert self.route != name, 'stopping ingress target'
        if name == release.APP and self.fail_stop:
            raise RuntimeError('unclean_shutdown')
        self.containers[name]['State']['Running'] = False
        self.events.append('stop:' + name)
        self.assert_service()
        return True

    def finish(self, phase):
        self.guard()
        self.save(phase)

    def cleanup_bridge(self):
        assert self.state['phase'] in ('complete', 'rolled_back')
        item = self.containers.get(release.BRIDGE)
        if item:
            assert not item['State']['Running']
            del self.containers[release.BRIDGE]
            self.events.append('remove:' + release.BRIDGE)


class BuildReceiptTests(unittest.TestCase):
    def test_numbered_version_survives_redispatch_and_cannot_cross_revisions(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / 'build'
            commit = 'a' * 40
            version = build.rapi_version(root, commit, 14)
            self.assertEqual(version, 'v1.0.13')
            root.mkdir()
            (root / 'source-manifest.json').write_text(json.dumps({'commit': commit, 'version': version}))
            self.assertEqual(build.rapi_version(root, commit, 15), version)
            with self.assertRaisesRegex(RuntimeError, 'recorded_version_mismatch'):
                build.rapi_version(root, 'b' * 40, 15)
            self.assertTrue(release.valid_image_version('ran-' + commit[:9], commit))
            for invalid in ('v1.0.01', 'v1.0.1-snapshot', 'ran-bbbbbbbbb', None):
                self.assertFalse(release.valid_image_version(invalid, commit))

    def test_historical_tags_never_replace_different_content(self):
        first, second = registry.HISTORICAL_DIGESTS[:2]
        with patch.object(registry, 'HISTORICAL_DIGESTS', (first, second)), \
                patch.object(registry, 'remote_digest', side_effect=[first, None, second, second]) as lookup, \
                patch.object(registry.subprocess, 'run') as create, contextlib.redirect_stdout(io.StringIO()):
            registry.backfill()
            create.assert_called_once()
            self.assertEqual(create.call_args.args[0][-2:], [registry.REGISTRY + ':v1.0.1', registry.REGISTRY + '@' + second])
            with self.assertRaisesRegex(RuntimeError, 'Refusing to replace'):
                registry.backfill()
            self.assertEqual(lookup.call_count, 4)
            create.assert_called_once()

    def test_registry_outage_is_not_a_missing_tag(self):
        with patch.object(registry.subprocess, 'run', return_value=subprocess.CompletedProcess([], 1, '', 'timeout')):
            with self.assertRaisesRegex(RuntimeError, 'Cannot verify registry tag'):
                registry.missing_version('v1.0.13', registry.HISTORICAL_DIGESTS[0])

    def test_frontend_version_tracks_both_frontend_trees_but_not_backend_changes(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            repository = root / 'repository'
            repository.mkdir()

            def git(*args):
                return subprocess.run(
                    ['git', '-c', 'user.name=Build fixture', '-c', 'user.email=fixture@example.invalid',
                     '-c', 'commit.gpgsign=false', '-c', 'core.hooksPath=/dev/null', *args],
                    cwd=repository, check=True, capture_output=True, text=True,
                ).stdout.strip()

            git('init', '-q')
            for name in ('web/index.ts', 'experiments/grafana-dashboard/src/main.ts',
                         'main.go', 'relaykit/go.mod', 'tokenkit/go.mod', 'pluginkit/go.mod'):
                path = repository / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text('initial\n')
            manifests = []
            for index, changed in enumerate((None, 'main.go', 'experiments/grafana-dashboard/src/main.ts', 'web/index.ts')):
                if changed:
                    (repository / changed).write_text('changed\n')
                git('add', '.')
                git('commit', '-qm', f'fixture {index}')
                commit = git('rev-parse', 'HEAD')
                output = root / f'build-{index}'
                with contextlib.chdir(repository), contextlib.redirect_stdout(io.StringIO()):
                    build.prepare(output, commit)
                manifest = json.loads((output / 'source-manifest.json').read_bytes())
                self.assertEqual(manifest['web_tree'], git('rev-parse', commit + ':web'))
                self.assertRegex(manifest['frontend_tree'], r'^[0-9a-f]{64}$')
                self.assertEqual(manifest['archive_sha256'], release.digest(output / 'source.tar.gz'))
                self.assertEqual(manifest['files']['experiments/grafana-dashboard/src/main.ts'],
                                 release.digest(repository / 'experiments/grafana-dashboard/src/main.ts'))
                manifests.append(manifest)
            versions = ['ran-web-' + item['frontend_tree'][:9] for item in manifests]
            self.assertEqual(manifests[0]['frontend_tree'], manifests[1]['frontend_tree'])
            self.assertEqual(versions[0], versions[1])
            self.assertEqual(manifests[1]['web_tree'], manifests[2]['web_tree'])
            self.assertNotEqual(versions[1], versions[2])
            self.assertNotEqual(manifests[2]['web_tree'], manifests[3]['web_tree'])
            self.assertNotEqual(versions[2], versions[3])


class RollingReleaseTests(unittest.TestCase):
    def test_read_only_terminal_resume_revalidates_serving_route(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            state = root / 'state.json'
            for phase in ('complete', 'rolled_back'):
                state.write_text(json.dumps({'phase': phase}))
                for drifted in (False, True):
                    with self.subTest(phase=phase, drifted=drifted), patch.object(release, 'EDGE_CONFIG', root / 'absent'), \
                            patch.object(release, 'Rollout') as rollout, contextlib.redirect_stdout(io.StringIO()) as output:
                        if drifted:
                            rollout.return_value.require_route.side_effect = RuntimeError('serving_route_changed')
                        code = release.main(['--release', str(root / 'release.json'), '--backup', str(root / 'backup.json'),
                                             '--state', str(state)])
                        self.assertEqual(code, 1 if drifted else 0)
                        rollout.return_value.require_route.assert_called_once_with(
                            'to-main' if phase == 'complete' else 'restore-route', release.APP, old=phase == 'rolled_back')
                        rollout.return_value.cleanup_bridge.assert_not_called()
                        rollout.return_value.run.assert_not_called()
                        result = json.loads(output.getvalue())
                        if drifted:
                            self.assertEqual(result['error_code'], 'serving_route_changed')
                        else:
                            self.assertFalse(result['deployment_performed'])

    def test_dashboard_drain_requires_actual_image_capability_and_identity(self):
        item = app('immutable-image', 'container-id')
        image = {'Config': {'Labels': {}}}
        with patch.object(release, 'inspect', side_effect=lambda name, **kwargs: image if kwargs.get('image') else item), \
                patch.object(release, 'command') as command:
            self.assertFalse(release.drain_dashboard_streams('retired', 'container-id'))
            command.assert_not_called()
            image['Config']['Labels']['io.new-api.dashboard-stream-drain'] = 'sigusr2-v1'
            self.assertTrue(release.drain_dashboard_streams('retired', 'container-id'))
            self.assertTrue(release.drain_dashboard_streams('retired', 'container-id'))
            self.assertEqual(command.call_args_list, [unittest.mock.call('docker', 'kill', '--signal=USR2', 'container-id')] * 2)
            with self.assertRaisesRegex(RuntimeError, 'dashboard_drain_identity_changed'):
                release.drain_dashboard_streams('retired', 'replacement-id')
            self.assertEqual(command.call_count, 2)

    def test_home_dashboard_drain_follows_verified_cutover_including_rollback(self):
        with tempfile.TemporaryDirectory() as directory:
            private = Path(directory)
            config = private / 'active.conf'
            config.write_bytes(b'candidate')
            for key in ('to-bridge', 'to-main', 'restore-route'):
                with self.subTest(key=key):
                    (private / key).mkdir()
                    route = {'phase': 'switched', 'after_sha256': release.digest(config),
                             'current': 'retired', 'current_id': 'retired-id',
                             'candidate': 'serving', 'candidate_id': 'serving-id'}
                    receipt = private / key / 'state.json'
                    receipt.write_text(json.dumps(route))
                    flow = object.__new__(release.Rollout)
                    flow.private, flow.state = private, {'edges': {key: [key]}}
                    flow.save = lambda **values: flow.state.update(values)
                    events = []
                    flow.edge = lambda *args: events.append('edge-wait') or {'phase': 'draining'}
                    with patch.object(release, 'EDGE_CONFIG', config), \
                            patch.object(release, 'inspect', return_value={'Id': 'serving-id'}), \
                            patch.object(release, 'drain_dashboard_streams', side_effect=lambda *args: events.append('dashboard-signal') or True) as drain:
                        self.assertFalse(flow.drained(key))
                        self.assertFalse(flow.drained(key))
                        self.assertEqual(events, ['dashboard-signal', 'edge-wait'] * 2)
                        self.assertEqual(flow.state['dashboard_drain_signals'], 2)
                        route['phase'] = 'prepared'
                        receipt.write_text(json.dumps(route))
                        with self.assertRaisesRegex(RuntimeError, 'serving_route_changed'):
                            flow.drained(key)
                        self.assertEqual(drain.call_count, 2)


    def test_additive_schema_failure_does_not_start_bridge(self):
        for flag, prepare in (('relay_file_schema', 'prepare_relay_file_schema'),
                              ('shared_sub2api_schema', 'prepare_sub2api_shared_schema')):
            with self.subTest(flag=flag):
                flow = FakeRollout()
                flow.release[flag] = True
                with patch.object(release, prepare, side_effect=RuntimeError('locked')):
                    with self.assertRaisesRegex(RuntimeError, 'locked'):
                        self.run_fake(flow)
                self.assertEqual(flow.state['phase'], 'prepared')
                self.assertNotIn('start:' + release.BRIDGE + ':new', flow.events)
                self.assertTrue(flow.containers[release.APP]['State']['Running'])
                self.assertFalse(flow.state.get(flag + '_prepared'))

    def test_shared_account_schema_precedes_bridge_and_resumes_once(self):
        flow = FakeRollout()
        flow.release['shared_sub2api_schema'] = True
        flow.pending.add('to-bridge')
        with patch.object(release, 'prepare_sub2api_shared_schema', side_effect=lambda: flow.events.append('prepare-schema')) as prepare:
            self.assertEqual(self.run_fake(flow), 'pending')
            self.assertTrue(flow.state['shared_sub2api_schema_prepared'])
            self.assertLess(flow.events.index('prepare-schema'), flow.events.index('start:' + release.BRIDGE + ':new'))
            flow.pending.clear()
            self.assertEqual(self.run_fake(flow), 'complete')
            prepare.assert_called_once_with()



    def test_document_pagination_mount_requires_isolated_verified_worker(self):
        receipt = {'document_pages': {'container_name': 'new-api-document-pages',
                   'image_id': 'sha256:' + '1' * 64, 'volume_name': 'new-api-document-pages-socket'}}
        worker = {'Image': receipt['document_pages']['image_id'], 'State': {'Health': {'Status': 'healthy'}},
                  'Config': {'User': '65532:65532'},
                  'HostConfig': {'NetworkMode': 'none', 'ReadonlyRootfs': True, 'Privileged': False,
                                 'CapDrop': ['ALL'], 'SecurityOpt': ['no-new-privileges:true'], 'Memory': 1024 ** 3},
                  'Mounts': [{'Type': 'volume', 'Name': 'new-api-document-pages-socket',
                              'Destination': '/run/document-pages', 'Source': '/volume/_data',
                              'Driver': 'local', 'Mode': 'rw', 'RW': True, 'Propagation': ''}]}
        with patch.object(release, 'inspect', return_value=worker):
            mount = release.document_pages_mount(receipt)
        self.assertFalse(mount['RW'])
        self.assertEqual(mount['Mode'], 'ro')
        self.assertTrue(worker['Mounts'][0]['RW'])
        for field, value in [('NetworkMode', 'bridge'), ('Privileged', True), ('ReadonlyRootfs', False),
                             ('Memory', 0), ('CapDrop', []), ('SecurityOpt', [])]:
            changed = copy.deepcopy(worker)
            changed['HostConfig'][field] = value
            with self.subTest(field=field), patch.object(release, 'inspect', return_value=changed):
                with self.assertRaisesRegex(RuntimeError, 'document_pages_isolation_changed'):
                    release.document_pages_mount(receipt)
        changed = copy.deepcopy(worker)
        changed['Mounts'].append({'Type': 'bind', 'Destination': '/data'})
        with patch.object(release, 'inspect', return_value=changed), self.assertRaisesRegex(RuntimeError, 'document_pages_mounts_changed'):
            release.document_pages_mount(receipt)
        self.assertIsNone(release.document_pages_mount({}))


    def test_optional_inspect_only_accepts_exact_named_missing_object(self):
        for message in ('Error: No such object: fixture-bridge', 'error: no such object: fixture-bridge',
                        'Error response from daemon: No such container: fixture-bridge',
                        'No such image: fixture-bridge', '  NO SUCH OBJECT: FIXTURE-BRIDGE\n'):
            result = release.subprocess.CompletedProcess([], 1, stdout='[]', stderr=message)
            with patch.object(release.subprocess, 'run', return_value=result):
                self.assertIsNone(release.inspect('fixture-bridge', optional=True))
                with self.assertRaisesRegex(RuntimeError, 'inspect_failed'):
                    release.inspect('fixture-bridge')
        for message in ('Cannot connect to the Docker daemon', 'permission denied',
                        'Cannot connect to the Docker daemon: dial unix /var/run/docker.sock: connect: no such file or directory',
                        'error: no such object: other-bridge',
                        'error: no such object: fixture-bridge\npermission denied',
                        'error:\nno such object: fixture-bridge'):
            result = release.subprocess.CompletedProcess([], 1, stdout='', stderr=message)
            with patch.object(release.subprocess, 'run', return_value=result):
                with self.assertRaisesRegex(RuntimeError, 'inspect_failed'):
                    release.inspect('fixture-bridge', optional=True)

    def run_fake(self, flow):
        with patch.object(release, 'inspect', side_effect=flow.inspect):
            return flow.run()

    def test_success_waits_for_each_drain_and_preserves_ingress(self):
        flow = FakeRollout()
        self.assertEqual(self.run_fake(flow), 'complete')
        events = [event for event in flow.events if event.startswith(('start:', 'switch:', 'stop:', 'drain:'))]
        self.assertEqual(events, ['start:' + release.BRIDGE + ':new', 'switch:to-bridge', 'drain:to-bridge',
                                 'stop:' + release.APP, 'start:' + release.APP + ':new', 'switch:to-main',
                                 'drain:to-main', 'stop:' + release.BRIDGE])
        self.assertEqual(flow.compose, flow.final)
        self.assertNotIn(release.BRIDGE, flow.containers)

    def test_first_long_drain_resumes_without_restarting_apps(self):
        flow = FakeRollout()
        flow.pending.add('to-bridge')
        self.assertEqual(self.run_fake(flow), 'pending')
        self.assertEqual(flow.state['phase'], 'drain_old')
        self.assertTrue(flow.containers[release.APP]['State']['Running'])
        self.assertEqual(flow.route, release.BRIDGE)
        flow.pending.clear()
        self.assertEqual(self.run_fake(flow), 'complete')
        self.assertEqual(flow.events.count('start:' + release.BRIDGE + ':new'), 1)

    def test_second_long_drain_keeps_bridge_until_resume(self):
        flow = FakeRollout()
        flow.pending.add('to-main')
        self.assertEqual(self.run_fake(flow), 'pending')
        self.assertEqual(flow.route, release.APP)
        self.assertTrue(flow.containers[release.BRIDGE]['State']['Running'])
        flow.pending.clear()
        self.assertEqual(self.run_fake(flow), 'complete')
        self.assertEqual(flow.events.count('start:' + release.APP + ':new'), 1)

    def test_bridge_failure_keeps_old_master_serving(self):
        flow = FakeRollout()
        flow.fail_bridge = True
        with self.assertRaisesRegex(RuntimeError, 'bridge_failed'):
            self.run_fake(flow)
        self.assertEqual(flow.route, release.APP)
        self.assertEqual(flow.containers[release.APP]['Image'], 'old')
        self.assertFalse(any(event.startswith('stop:') for event in flow.events))

    def test_failed_new_master_restores_old_while_bridge_serves(self):
        flow = FakeRollout()
        flow.fail_main = True
        self.assertEqual(self.run_fake(flow), 'rolled_back')
        self.assertEqual(flow.containers[release.APP]['Image'], 'old')
        self.assertEqual(flow.compose, flow.original)
        self.assertLess(flow.events.index('start:' + release.APP + ':old'), flow.events.index('switch:restore-route'))
        self.assertEqual(flow.events[-3:], ['stop:' + release.BRIDGE, 'guard', 'remove:' + release.BRIDGE])
        self.assertNotIn(release.BRIDGE, flow.containers)

    def test_failed_restore_keeps_bridge_and_can_resume(self):
        flow = FakeRollout()
        flow.fail_main = flow.fail_restore = True
        with self.assertRaisesRegex(RuntimeError, 'restore_failed'):
            self.run_fake(flow)
        self.assertEqual(flow.route, release.BRIDGE)
        self.assertTrue(flow.containers[release.BRIDGE]['State']['Running'])
        self.assertEqual(flow.state['phase'], 'restore_old')
        flow.fail_restore = False
        self.assertEqual(self.run_fake(flow), 'rolled_back')

    def test_unclean_old_shutdown_does_not_start_new_master(self):
        flow = FakeRollout()
        flow.fail_stop = True
        with self.assertRaisesRegex(RuntimeError, 'unclean_shutdown'):
            self.run_fake(flow)
        self.assertEqual(flow.route, release.BRIDGE)
        self.assertEqual(flow.state['phase'], 'stop_old')
        self.assertNotIn('start:' + release.APP + ':new', flow.events)

    def test_bridge_cleanup_is_owned_stopped_and_resumable_after_completion(self):
        for phase in ('complete', 'rolled_back'):
            with self.subTest(phase=phase), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                flow = object.__new__(release.Rollout)
                flow.args = argparse.Namespace(state=root / 'release.json')
                key = 'to-main' if phase == 'complete' else 'restore-route'
                flow.state = {'phase': phase, 'edges': {key: ['edge']}}
                flow.args.state.write_bytes(release.json_bytes(flow.state))
                flow.private = root
                (root / 'edge').mkdir()
                (root / 'edge/state.json').write_bytes(release.json_bytes({'current_id': 'bridge-id'}))
                flow.release = {'image_id': 'new'}
                bridge = app('new', 'bridge-id', running=False)
                bridge['Config']['Labels']['io.new-api.rollout'] = str(flow.args.state)
                containers = {release.BRIDGE: bridge}
                flow.require_route = lambda *_args, **_kwargs: None
                flow.guard = lambda: None
                flow.save = lambda **values: flow.state.update(values)

                def remove(*args):
                    self.assertEqual(args, ('docker', 'rm', 'bridge-id'), 'remove the verified ID without forcing or removing volumes')
                    self.assertEqual(release.read_json(flow.args.state)['phase'], phase)
                    del containers[release.BRIDGE]

                with patch.object(release, 'inspect', side_effect=lambda name, **_kwargs: containers.get(name)), \
                        patch.object(release, 'command', side_effect=remove) as command:
                    for field, value in (('Running', True), ('ExitCode', 137), ('OOMKilled', True)):
                        old_value = bridge['State'][field]
                        bridge['State'][field] = value
                        with self.assertRaisesRegex(RuntimeError, 'bridge_not_cleanly_stopped'):
                            flow.run()
                        bridge['State'][field] = old_value
                    bridge['Config']['Labels']['io.new-api.rollout'] = '/another-release.json'
                    with self.assertRaisesRegex(RuntimeError, 'unowned_bridge'):
                        flow.run()
                    bridge['Config']['Labels']['io.new-api.rollout'] = str(flow.args.state)
                    command.assert_not_called()
                    with patch.object(flow, 'save', side_effect=OSError('interrupted journal write')):
                        with self.assertRaises(OSError):
                            flow.run()
                    self.assertNotIn(release.BRIDGE, containers)
                    self.assertEqual(release.read_json(flow.args.state)['phase'], phase)
                    flow.save = lambda **values: flow.state.update(values)
                    self.assertEqual(flow.run(), phase)
                    self.assertTrue(flow.state['bridge_removed'])
                    command.assert_called_once_with('docker', 'rm', 'bridge-id')

    def test_bridge_cleanup_refuses_unfinished_or_undrained_release(self):
        flow = object.__new__(release.Rollout)
        flow.state = {'phase': 'stop_bridge'}
        with patch.object(release, 'command') as command:
            with self.assertRaisesRegex(RuntimeError, 'release_not_complete'):
                flow.cleanup_bridge()
            flow.state['phase'] = 'complete'
            flow.require_route = lambda *_args, **_kwargs: release.check(False, 'serving_route_changed')
            with self.assertRaisesRegex(RuntimeError, 'serving_route_changed'):
                flow.cleanup_bridge()
            command.assert_not_called()

    def test_resuming_after_external_edge_rollback_never_stops_serving_app(self):
        flow = FakeRollout()
        flow.pending.add('to-bridge')
        self.assertEqual(self.run_fake(flow), 'pending')
        flow.pending.clear()
        flow.state['phase'] = 'stop_old'
        flow.route = release.APP
        with self.assertRaisesRegex(RuntimeError, 'serving_route_changed'):
            self.run_fake(flow)
        self.assertTrue(flow.containers[release.APP]['State']['Running'])
        self.assertFalse(any(event.startswith('stop:') for event in flow.events))

    def test_runtime_normalizes_order_without_hiding_value_changes(self):
        original = app('old', 'original')
        reordered = copy.deepcopy(original)
        reordered['Config']['Env'].reverse()
        reordered['HostConfig']['Binds'].reverse()
        reordered['HostConfig']['PortBindings']['3000/tcp'].reverse()
        reordered['Mounts'].reverse()
        self.assertEqual(release.runtime_fingerprint(original), release.runtime_fingerprint(reordered))
        for mutate in (
                lambda item: item['Config']['Env'].append('C=added'),
                lambda item: item['Mounts'][0].update(RW=False),
                lambda item: item['HostConfig']['PortBindings']['3000/tcp'][0].update(HostPort='9999'),
                lambda item: item['Config']['Cmd'].reverse()):
            changed = copy.deepcopy(original)
            mutate(changed)
            self.assertNotEqual(release.runtime_fingerprint(original), release.runtime_fingerprint(changed))
        with self.assertRaisesRegex(RuntimeError, 'duplicate'):
            release.environment(['A=one', 'A=two'])

    def test_default_preflight_does_not_create_state_or_invoke_mutations(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with patch.object(release, 'preflight', return_value=(None, None, None, {})), \
                    patch.object(release, 'initialize', side_effect=AssertionError('mutation')), \
                    contextlib.redirect_stdout(io.StringIO()) as output:
                self.assertEqual(release.main(['--release', str(root / 'release.json'), '--backup', str(root / 'backup.json'),
                                               '--state', str(root / 'state.json')]), 0)
            self.assertEqual(list(root.iterdir()), [])
            self.assertFalse(json.loads(output.getvalue())['deployment_performed'])

    def test_backup_reuse_tracks_data_containers_and_preserves_preflight_guards(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            compose, env, edge, dump, backup_path, release_path = (
                root / name for name in ('compose', 'env', 'edge', 'dump', 'backup.json', 'release.json'))
            receipt = {'runtime_base': 'new-api:current', 'runtime_base_id': 'current-image', 'commit': 'fixture'}
            release_path.write_bytes(release.json_bytes(receipt))
            for path in (env, edge, root / 'gates.json'):
                path.write_bytes(b'fixture')
            dump.write_bytes(b'verified database backup')
            current = app('current-image', 'replacement-app')
            current['Config'].update(Image='new-api:current', Env=['NODE_NAME=fixture'])
            current['State'].update(StartedAt='new-start', Health={'Status': 'healthy'})
            containers = {release.APP: current, release.BRIDGE: None}
            for name in (release.DB, release.CACHE):
                containers[name] = app(name + '-image', name + '-id')
                containers[name]['State']['StartedAt'] = 'data-start'
            backup = {'passed': True, 'payload_verified': True, 'toc_verified': True,
                      'finished_epoch': 100000, 'path': str(dump), 'bytes': dump.stat().st_size,
                      'sha256': release.digest(dump), 'containers': {
                          name: {'id': item['Id'], 'image': item['Image'], 'started_at': item['State']['StartedAt']}
                          for name, item in containers.items() if item is not None}}
            backup['containers'][release.APP] = {'id': 'previous-app', 'image': 'previous-image', 'started_at': 'old-start'}
            document = {'services': {'new-api': {'image': 'new-api:current', 'container_name': release.APP,
                         'networks': ['private']}}, 'networks': {'private': {'name': release.NETWORK, 'external': True}}}
            cases = [('replaced-app', None)]
            cases += [(name + ':' + field, 'backup_base_changed')
                      for name in (release.DB, release.CACHE) for field in ('id', 'image', 'started_at')]
            cases += [(field, 'backup_not_fresh_and_verified')
                      for field in ('expired', 'future', 'passed', 'payload_verified', 'toc_verified')]
            cases += [('sha256', 'backup_hash_mismatch'), ('bytes', 'backup_hash_mismatch'),
                      ('current-app-image', 'base_image_mismatch'), ('current-app-health', 'base_unhealthy'),
                      ('compose-image', 'unexpected_compose')]
            for case, error in cases:
                with self.subTest(case=case):
                    saved, actual, config = copy.deepcopy(backup), copy.deepcopy(containers), copy.deepcopy(document)
                    if ':' in case:
                        name, field = case.split(':', 1)
                        saved['containers'][name][field] = 'changed'
                    elif case in ('expired', 'future'):
                        saved['finished_epoch'] = 13600 if case == 'expired' else 100002
                    elif case in ('passed', 'payload_verified', 'toc_verified'):
                        saved[case] = False
                    elif case == 'sha256':
                        saved['sha256'] = '0' * 64
                    elif case == 'bytes':
                        saved['bytes'] += 1
                    elif case == 'current-app-image':
                        actual[release.APP]['Image'] = 'unexpected-image'
                    elif case == 'current-app-health':
                        actual[release.APP]['State']['Health']['Status'] = 'unhealthy'
                    elif case == 'compose-image':
                        config['services']['new-api']['image'] = 'unexpected-image'
                    backup_path.write_bytes(release.json_bytes(saved))
                    compose.write_bytes(release.json_bytes(config))
                    with patch.object(release, 'verify_release', return_value=receipt), \
                            patch.object(release, 'document_pages_mount'), \
                            patch.object(release, 'inspect', side_effect=lambda name, **_: actual[name]), \
                            patch.object(release, 'dependencies', return_value={}), \
                            patch.object(release, 'log_bounds', return_value={}), \
                            patch.object(release.time, 'time', return_value=100001), \
                            patch.object(release, 'COMPOSE', compose), patch.object(release, 'ENV', env), \
                            patch.object(release, 'EDGE_TOOL', edge):
                        if error:
                            with self.assertRaisesRegex(RuntimeError, error):
                                release.preflight(release_path, backup_path)
                        else:
                            _, _, selected, state = release.preflight(release_path, backup_path)
                            self.assertEqual(selected['Id'], 'replacement-app')
                            self.assertEqual(state['old_id'], 'replacement-app')
                            self.assertEqual(state['backup_sha256'], release.digest(backup_path))

    def test_http_sub2api_option_is_bound_to_resume_and_defaults_off(self):
        flow = object.__new__(release.Rollout)
        for saved, supplied in ((False, True), (True, False), (None, True)):
            with self.subTest(saved=saved, supplied=supplied):
                flow.state = {'trusted_https_proxy': None}
                if saved is not None:
                    flow.state['allow_http_sub2api_management'] = saved
                flow.args = argparse.Namespace(trusted_https_proxy=None, allow_http_sub2api_management=supplied)
                with self.assertRaisesRegex(RuntimeError, 'http_sub2api_management_changed'):
                    flow.guard()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for options in ([], ['--allow-http-sub2api-management']):
                with self.subTest(options=options), patch.object(release, 'preflight', return_value=(None, None, None, {})), \
                        patch.object(release, 'initialize', side_effect=AssertionError('mutation')), \
                        contextlib.redirect_stdout(io.StringIO()):
                    self.assertEqual(release.main(['--release', str(root / 'release.json'), '--backup', str(root / 'backup.json'),
                                                   '--state', str(root / 'state.json'), *options]), 0)
            self.assertEqual(list(root.iterdir()), [])

    def test_candidate_environment_options_preserve_rollback(self):
        key = 'SUB2API_ALLOW_HTTP_MANAGEMENT'
        for enabled, existing, sync_mode, observability_mode in (
                (False, None, None, None), (True, None, None, None),
                (False, 'true', None, None), (True, 'false', None, None),
                (False, None, 'new', None), (True, None, 'rotate', None),
                (False, None, None, 'new'), (True, None, 'rotate', 'rotate')):
            with self.subTest(enabled=enabled, existing=existing, sync_mode=sync_mode,
                              observability_mode=observability_mode), tempfile.TemporaryDirectory() as directory, root_owned_files():
                root = Path(directory)
                old = app('old', 'old-container')
                old['Config']['Env'].append('NODE_NAME=fixture')
                old['State']['Health'] = {'Status': 'healthy'}
                if existing is not None:
                    old['Config']['Env'].append(key + '=' + existing)
                if sync_mode == 'rotate':
                    old['Config']['Env'].append('SATELLITE_SYNC_NODES=' + json.dumps({'fixture': 'old-' * 12}))
                sync_path = None
                sync_value = json.dumps({'fixture': 'new-' * 12}, separators=(',', ':'))
                if sync_mode:
                    sync_path = root / 'satellite.env'
                    sync_path.write_text('SATELLITE_SYNC_NODES=' + sync_value + '\n')
                    sync_path.chmod(0o600)
                observability_path = None
                observability_values = {}
                if observability_mode == 'rotate':
                    old['Config']['Env'] += ['METRICS_TOKEN=' + 'old-token-' * 4,
                                            'GRAFANA_UPSTREAM_URL=http://old-grafana:3000',
                                            'PROMETHEUS_QUERY_URL=http://old-prometheus:9090']
                if observability_mode:
                    observability_path = root / 'observability.env'
                    observability_values = {'METRICS_TOKEN': 'new-token-' * 4,
                                            'DASHBOARD_OBSERVATIONS_ENABLED': 'true',
                                            'GRAFANA_UPSTREAM_URL': 'http://new-api-ran-grafana:3000',
                                            'PROMETHEUS_QUERY_URL': 'http://new-api-ran-prometheus:9090'}
                    observability_path.write_text(''.join(name + '=' + value + '\n'
                                                          for name, value in observability_values.items()))
                    observability_path.chmod(0o600)
                old_env = release.environment(old['Config']['Env'])
                original = {'name': 'fixture', 'services': {'new-api': {'environment': old_env, 'image': 'old'}}}
                compose, env, template = (root / name for name in ('compose', 'env', 'template'))
                compose.write_bytes(release.json_bytes(original))
                env.write_bytes(b'UNCHANGED=fixture\n')
                template.write_bytes(b'fixture')
                args = argparse.Namespace(state=root / 'state.json', release=root / 'release/release.json', backup=root / 'backup.json',
                                          trusted_https_proxy=None, allow_http_sub2api_management=enabled,
                                          satellite_sync_env=sync_path, observability_env=observability_path)
                raw_index = b'<html>fixture</html>'
                dist = root / 'candidate/web/dist'
                dist.mkdir(parents=True)
                (dist / 'index.html').write_bytes(raw_index)
                receipt = {'image': 'new', 'image_id': 'new', 'runtime_base_id': 'old', 'version': 'new',
                           'entry_assets': {}, 'index_sha256': hashlib.sha256(raw_index).hexdigest()}
                args.release.parent.mkdir()
                args.release.write_bytes(release.json_bytes(receipt))
                with patch.object(release, 'preflight', return_value=(receipt, compose.read_bytes(), old, {'old_version': 'old'})), \
                        patch.object(release, 'COMPOSE', compose), patch.object(release, 'ENV', env), \
                        patch.object(release, 'EDGE_TEMPLATE', template), patch.object(release, 'command', return_value=''):
                    state = release.initialize(args)
                self.assertIs(state['allow_http_sub2api_management'], enabled)
                self.assertEqual(state['satellite_sync_env'], {'path': str(sync_path), 'sha256': release.digest(sync_path)} if sync_path else None)
                self.assertEqual(state['observability_env'], {'path': str(observability_path),
                                 'sha256': release.digest(observability_path)} if observability_path else None)
                self.assertNotIn('new-' * 12, json.dumps(state))
                self.assertNotIn('new-token-' * 4, json.dumps(state))
                self.assertEqual(release.read_json(compose), original)
                self.assertEqual(env.read_bytes(), b'UNCHANGED=fixture\n')
                flow = release.Rollout(args, state)
                flow.release = receipt
                for filename, service_name, container_name in (('compose.final', 'new-api', release.APP),
                                                                 ('compose.bridge', 'new-api-bridge', release.BRIDGE)):
                    saved = release.read_json(flow.private / filename)['services'][service_name]['environment']
                    self.assertEqual(saved.get(key), 'true' if enabled else existing)
                    self.assertEqual(saved.get('SATELLITE_SYNC_NODES'), sync_value if sync_mode else None)
                    self.assertEqual(saved.get('DASHBOARD_CONFIG_READ_ONLY'), 'true' if container_name == release.BRIDGE else None)
                    self.assertEqual(saved.get('DASHBOARD_OBSERVATIONS_ENABLED'),
                                     'false' if container_name == release.BRIDGE else observability_values.get('DASHBOARD_OBSERVATIONS_ENABLED'))
                    for name, value in observability_values.items():
                        self.assertEqual(saved[name], 'false' if name == 'DASHBOARD_OBSERVATIONS_ENABLED' and container_name == release.BRIDGE else value)
                    candidate = copy.deepcopy(old)
                    candidate['Image'] = 'new'
                    candidate['Config']['Env'] = saved
                    if container_name == release.BRIDGE:
                        candidate['HostConfig']['PortBindings'] = {}
                    with patch.object(release, 'inspect', return_value=candidate), \
                            patch.object(release, 'fetch', side_effect=lambda _item, path: b'{"success":true,"data":{"version":"new"}}' if path == '/api/status' else raw_index):
                        flow.ready(container_name)
                with patch.object(release, 'inspect', return_value=old), \
                        patch.object(release, 'fetch', return_value=b'{"success":true,"data":{"version":"old"}}'):
                    flow.ready(release.APP, old=True)
                self.assertEqual(release.read_json(flow.private / 'app.before.json'), old)
                self.assertEqual(release.read_json(flow.private / 'compose.before'), original)

    def test_observability_environment_rejects_unsafe_files_and_values(self):
        valid = 'METRICS_TOKEN=' + 'test-token-' * 4 + '\n'
        grafana = 'GRAFANA_UPSTREAM_URL=http://new-api-ran-grafana:3000\n'
        prometheus = 'PROMETHEUS_QUERY_URL=http://new-api-ran-prometheus:9090\n'
        invalid = ['', grafana, 'METRICS_TOKEN=short\n', valid + valid,
                   valid + 'SQL_DSN=forbidden\n', valid + grafana + grafana,
                   valid + prometheus + prometheus,
                   valid + 'PROMETHEUS_QUERY_URL=https://example.com\n',
                   valid + 'PROMETHEUS_QUERY_URL=http://new-api-ran-prometheus:9090/\n',
                   valid + 'GRAFANA_UPSTREAM_URL=https://example.com\n',
                   valid + 'GRAFANA_UPSTREAM_URL=http://new-api-ran-grafana:3000/\n',
                   valid + '\n', valid.replace('\n', '\r\n'), valid.replace('test', 'te\x00st', 1),
                   valid.replace('test', 'te\tst', 1), valid.replace('test', 'te\x7fst', 1),
                   valid.replace('test', 'te\u2028st', 1), valid.replace('test', '${TOKEN}', 1)]
        with tempfile.TemporaryDirectory() as directory, root_owned_files():
            path = Path(directory) / 'observability.env'
            for contents in invalid:
                with self.subTest(contents=contents):
                    path.write_text(contents)
                    path.chmod(0o600)
                    with self.assertRaises((RuntimeError, ValueError)):
                        release.observability_environment(path, allow_grafana=True)
            path.write_text(valid + grafana)
            with self.assertRaisesRegex(RuntimeError, 'invalid_observability_environment'):
                release.observability_environment(path)
            values, binding = release.observability_environment(path, allow_grafana=True)
            self.assertEqual(values['GRAFANA_UPSTREAM_URL'], 'http://new-api-ran-grafana:3000')
            self.assertEqual(binding, {'path': str(path), 'sha256': release.digest(path)})
            path.write_text(valid + prometheus)
            with self.assertRaisesRegex(RuntimeError, 'invalid_observability_environment'):
                release.observability_environment(path)
            values, binding = release.observability_environment(path, allow_grafana=True)
            self.assertEqual(values['PROMETHEUS_QUERY_URL'], 'http://new-api-ran-prometheus:9090')
            self.assertEqual(binding, {'path': str(path), 'sha256': release.digest(path)})
            path.write_text(valid)
            for mode in (0o644, 0o400, 0o1600):
                path.chmod(mode)
                with self.subTest(mode=mode), self.assertRaisesRegex(RuntimeError, 'unsafe_observability_environment_file'):
                    release.observability_environment(path)
            path.chmod(0o600)
            with patch.object(release.os, 'fstat', return_value=argparse.Namespace(st_mode=path.stat().st_mode, st_uid=1000)):
                with self.assertRaisesRegex(RuntimeError, 'unsafe_observability_environment_file'):
                    release.observability_environment(path)
            link = path.with_suffix('.link')
            link.symlink_to(path)
            with self.assertRaises(OSError):
                release.observability_environment(link)
            fifo = path.with_suffix('.fifo')
            release.os.mkfifo(fifo, 0o600)
            with self.assertRaisesRegex(RuntimeError, 'unsafe_observability_environment_file'):
                release.observability_environment(fifo)
            path.write_text('METRICS_TOKEN=' + 'a' * 16384)
            with self.assertRaisesRegex(RuntimeError, 'observability_environment_too_large'):
                release.observability_environment(path)

    def test_observability_dashboard_configuration_on_both_nodes(self):
        token = 'test-token-' * 4
        source = {'id': 'home-log-db', 'nodes': ['ran-110', 'ran-us2'], 'log_local_node': 'ran-110'}
        peer = {'node': 'ran-us2', 'url': 'https://us2.example.com', 'token': token}
        valid = {'METRICS_TOKEN': token, 'DASHBOARD_OBSERVATIONS_ENABLED': 'true',
                 'DASHBOARD_BUSINESS_SOURCE': json.dumps(source), 'DASHBOARD_METRIC_NODES': json.dumps([peer])}
        invalid = [
            {'DASHBOARD_OBSERVATIONS_ENABLED': '1'},
            {'DASHBOARD_BUSINESS_SOURCE': '[]'},
            {'DASHBOARD_BUSINESS_SOURCE': json.dumps({**source, 'nodes': ['ran-110', 'ran-110']})},
            {'DASHBOARD_BUSINESS_SOURCE': json.dumps({**source, 'log_local_node': 'missing'})},
            {'DASHBOARD_BUSINESS_SOURCE': json.dumps({**source, 'id': '${SOURCE}'})},
            {'DASHBOARD_METRIC_NODES': '{}'},
            {'DASHBOARD_METRIC_NODES': json.dumps([peer] * 2)},
            {'DASHBOARD_METRIC_NODES': json.dumps([{**peer, 'token': 'short'}])},
            {'DASHBOARD_METRIC_NODES': json.dumps([{**peer, 'business': {'id': 'us2'}}])},
        ]
        for name in ('', '127.0.0.1', '::1', 'https://us2.example.com', 'us2.example.com:443', '*.example.com',
                     'us2.example.com.', '-us2.example.com', 'a' * 64 + '.example.com', 123):
            invalid.append({'DASHBOARD_METRIC_NODES': json.dumps([{**peer, 'tls_server_name': name}])})
        invalid.append({'DASHBOARD_METRIC_NODES': json.dumps([
            {**peer, 'url': 'http://127.0.0.1:19300', 'tls_server_name': 'us2.example.com'}])})
        for url in ('http://us2.example.com', 'https://user:password@us2.example.com',
                    'https://us2.example.com/observations', 'https://us2.example.com?',
                    'https://us2.example.com#', 'https://us2.example.com:${PORT}',
                    'https://us2.example.com:70000'):
            invalid.append({'DASHBOARD_METRIC_NODES': json.dumps([{**peer, 'url': url}])})
        with tempfile.TemporaryDirectory() as directory, root_owned_files():
            path = Path(directory) / 'observability.env'
            for changes in [{}, {'DASHBOARD_METRIC_NODES': json.dumps([{**peer, 'url': 'http://127.0.0.1:19300'}])},
                            {'DASHBOARD_METRIC_NODES': json.dumps([{**peer, 'url': 'http://[::1]:19300'}])},
                            {'DASHBOARD_METRIC_NODES': json.dumps([
                                {**peer, 'url': 'https://new-api-ran-native-metrics:443',
                                 'tls_server_name': 'us2.example.com'}])},
                            {'DASHBOARD_OBSERVATIONS_ENABLED': 'false', 'DASHBOARD_METRIC_NODES': '[]'}]:
                expected = {**valid, **changes}
                path.write_text(''.join(f'{key}={value}\n' for key, value in expected.items()))
                path.chmod(0o600)
                for allow_grafana in (False, True):
                    with self.subTest(changes=changes, main=allow_grafana):
                        values, binding = release.observability_environment(path, allow_grafana=allow_grafana)
                        self.assertEqual(values, expected)
                        self.assertEqual(binding, {'path': str(path), 'sha256': release.digest(path)})
            for changes in invalid:
                path.write_text(''.join(f'{key}={value}\n' for key, value in {**valid, **changes}.items()))
                for allow_grafana in (False, True):
                    with self.subTest(changes=changes, main=allow_grafana), self.assertRaises((RuntimeError, ValueError)):
                        release.observability_environment(path, allow_grafana=allow_grafana)

    def test_observability_resume_binds_content_path_and_flag_on_both_nodes(self):
        with tempfile.TemporaryDirectory() as directory, root_owned_files():
            path = Path(directory) / 'observability.env'
            contents = 'METRICS_TOKEN=' + 'test-token-' * 4 + '\n'
            path.write_text(contents)
            path.chmod(0o600)
            _, binding = release.observability_environment(path)
            duplicate = path.with_name('same-content.env')
            duplicate.write_text(contents)
            duplicate.chmod(0o600)
            for flow_type in (release.Rollout, satellite.SatelliteRollout):
                flow = object.__new__(flow_type)
                flow.state = {'trusted_https_proxy': None, 'observability_env': binding}
                flow.args = argparse.Namespace(trusted_https_proxy=None, allow_http_sub2api_management=False)
                for selected in (None, duplicate, path):
                    path.write_text(contents)
                    if selected == path:
                        path.write_text(contents.replace('test-token-', 'rotated-token-'))
                    flow.args.observability_env = selected
                    with self.subTest(flow=flow_type.__name__, selected=selected), \
                            self.assertRaisesRegex(RuntimeError, 'observability_environment_changed'):
                        flow.guard()
                flow.state['observability_env'] = None
                with self.assertRaisesRegex(RuntimeError, 'observability_environment_changed'):
                    flow.guard()

    def test_observability_cli_preflight_does_not_create_files(self):
        with tempfile.TemporaryDirectory() as directory, root_owned_files():
            root = Path(directory)
            path = root / 'observability.env'
            path.write_text('METRICS_TOKEN=' + 'test-token-' * 4 + '\n')
            path.chmod(0o600)
            with patch.object(release, 'preflight', return_value=(None, None, None, {})), \
                    contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(release.main(['--release', str(root / 'release.json'), '--backup', str(root / 'backup.json'),
                                              '--state', str(root / 'state.json'), '--observability-env', str(path)]), 0)
            with patch.object(satellite.os, 'geteuid', return_value=0), \
                    patch.object(satellite, 'prepare', return_value={'bootstrap': False, 'old': {'version': 'old'},
                                                                   'new': {'version': 'new'}}) as prepare, \
                    contextlib.redirect_stdout(io.StringIO()):
                satellite.main(['--image', 'new', '--commit', 'a' * 40, '--version', 'ran-aaaaaaaaa',
                                '--state', str(root / 'state.json'), '--observability-env', str(path),
                                '--stdout-only-logs'])
                self.assertEqual(prepare.call_args.args[0].observability_env, path)
                self.assertTrue(prepare.call_args.args[0].stdout_only_logs)
            self.assertEqual(list(root.iterdir()), [path])

    def test_satellite_environment_rejects_extra_keys_weak_secrets_and_unsafe_files(self):
        secret = 'test-secret-' * 4
        valid = 'SATELLITE_SYNC_NODES=' + json.dumps({'ran-us2': secret}) + '\n'
        invalid = [
            '', 'OTHER=' + json.dumps({'ran-us2': secret}), valid + 'SQL_DSN=forbidden\n',
            'SATELLITE_SYNC_NODES={}', 'SATELLITE_SYNC_NODES=[]',
            'SATELLITE_SYNC_NODES=' + json.dumps({'bad node': secret}),
            'SATELLITE_SYNC_NODES=' + json.dumps({'ran-us2': 'short'}),
            'SATELLITE_SYNC_NODES=' + json.dumps({'ran-us2': secret + '\n'}),
            'SATELLITE_SYNC_NODES=' + json.dumps({'ran-us2': ['not a secret']}),
            'SATELLITE_SYNC_NODES={"ran-us2":"' + secret + '","ran-us2":"' + secret + '"}',
        ]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'sync.env'
            for contents in invalid:
                with self.subTest(contents=contents):
                    path.write_text(contents)
                    path.chmod(0o600)
                    with self.assertRaises((RuntimeError, ValueError)):
                        release.satellite_sync_environment(path)
            path.write_text(valid)
            path.chmod(0o644)
            with self.assertRaisesRegex(RuntimeError, 'unsafe_satellite_sync_environment_file'):
                release.satellite_sync_environment(path)
            path.chmod(0o600)
            link = path.with_suffix('.link')
            link.symlink_to(path)
            with self.assertRaises(OSError):
                release.satellite_sync_environment(link)

    def test_satellite_environment_resume_binds_content_path_and_flag(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'sync.env'
            path.write_text('SATELLITE_SYNC_NODES=' + json.dumps({'ran-us2': 'a' * 32}) + '\n')
            path.chmod(0o600)
            _, binding = release.satellite_sync_environment(path)
            flow = object.__new__(release.Rollout)
            flow.state = {'trusted_https_proxy': None, 'satellite_sync_env': binding}
            flow.args = argparse.Namespace(trusted_https_proxy=None, allow_http_sub2api_management=False,
                                           satellite_sync_env=None)
            with self.assertRaisesRegex(RuntimeError, 'satellite_sync_environment_changed'):
                flow.guard()
            duplicate = path.with_name('same-content.env')
            duplicate.write_bytes(path.read_bytes())
            duplicate.chmod(0o600)
            flow.args.satellite_sync_env = duplicate
            with self.assertRaisesRegex(RuntimeError, 'satellite_sync_environment_changed'):
                flow.guard()
            path.write_text('SATELLITE_SYNC_NODES=' + json.dumps({'ran-us2': 'b' * 32}) + '\n')
            flow.args.satellite_sync_env = path
            with self.assertRaisesRegex(RuntimeError, 'satellite_sync_environment_changed'):
                flow.guard()

    def test_different_journals_share_one_exclusive_release_lock(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with (root / '.rolling-release.lock').open('a') as lock:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                for name in ('one.json', 'two.json'):
                    with patch.object(release, 'PROJECT', root), \
                            patch.object(release, 'initialize', side_effect=AssertionError('mutation')), \
                            contextlib.redirect_stdout(io.StringIO()) as output:
                        self.assertEqual(release.main(['--apply', '--release', str(root / 'release.json'), '--backup', str(root / 'backup.json'),
                                                       '--state', str(root / name)]), 1)
                        self.assertEqual(json.loads(output.getvalue())['error_type'], 'BlockingIOError')
                    self.assertFalse((root / name).exists())

    def test_application_connections_block_stop_even_after_edge_drain(self):
        header = '  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt uid timeout inode'
        for state in ('01', '08'):
            for protocol in ('tcp', 'tcp6'):
                with self.subTest(state=state, protocol=protocol):
                    flow = object.__new__(release.Rollout)
                    flow.state = {}
                    flow.save = lambda **values: flow.state.update(values)
                    live = app('old', 'old')
                    live['State']['Pid'] = 123
                    row = f'0: 00000000:0BB8 00000000:1234 {state} 0 0 0 0 0 1'
                    def contents(path):
                        return header + ('\n' + row if path.name == protocol else '')
                    with patch.object(release, 'inspect', return_value=live), \
                            patch.object(release.Path, 'read_text', contents), \
                            patch.object(release, 'command') as command:
                        self.assertFalse(flow.stop(release.APP))
                    command.assert_not_called()
                    self.assertEqual(flow.state['application_connections_pending'], 1)
        flow = object.__new__(release.Rollout)
        flow.state = {}
        live['State']['Pid'] = 123
        for failure in (PermissionError(), 'malformed'):
            with patch.object(release, 'inspect', return_value=live), \
                    patch.object(release.Path, 'read_text', side_effect=failure if isinstance(failure, Exception) else None,
                                 return_value=failure if isinstance(failure, str) else ''), \
                    patch.object(release, 'command') as command:
                with self.assertRaises((PermissionError, RuntimeError)):
                    flow.stop(release.APP)
                command.assert_not_called()

    def test_stop_waits_then_signals_once_and_never_kills(self):
        item = {'Id': 'candidate-id', 'State': {'Running': True, 'Pid': 123, 'StartedAt': 'start',
                'ExitCode': 0, 'OOMKilled': False},
                'HostConfig': {'RestartPolicy': {'Name': 'unless-stopped', 'MaximumRetryCount': 0}}}
        flow = object.__new__(release.Rollout)
        flow.old = copy.deepcopy(item)
        flow.state = {'started_at': 'now', 'logs_before': {'min_id': None}}
        flow.save = lambda **values: flow.state.update(values)
        empty = 'sl local_address rem_address st tx_queue rx_queue tr tm_when retrnsmt uid timeout inode\n'
        readiness = {'active_requests': 1, 'active_task_locks': 0, 'running_tasks': 0}
        def fake_command(*args, **_):
            if args[:3] == ('docker', 'update', '--restart=no'):
                item['HostConfig']['RestartPolicy'] = {'Name': 'no', 'MaximumRetryCount': 0}
            return ''
        with patch.object(release, 'inspect', side_effect=lambda *_, **__: copy.deepcopy(item)), \
                patch.object(Path, 'read_text', return_value=empty), \
                patch.object(release, 'idle_application', side_effect=lambda _: dict(readiness)), \
                patch.object(release, 'command', side_effect=fake_command) as command, \
                patch.object(release, 'log_bounds', return_value={'min_id': None}):
            self.assertFalse(flow.stop(release.APP))
            readiness.update(active_requests=0, active_task_locks=1)
            self.assertFalse(flow.stop(release.APP))
            readiness.update(active_task_locks=0, running_tasks=1)
            self.assertFalse(flow.stop(release.APP))
            command.assert_not_called()
            readiness['running_tasks'] = 0
            self.assertFalse(flow.stop(release.APP))
            self.assertEqual(command.call_args_list, [unittest.mock.call('docker', 'update', '--restart=no', 'candidate-id'),
                unittest.mock.call('docker', 'kill', '--signal=TERM', 'candidate-id')])
            self.assertFalse(flow.stop(release.APP))
            self.assertEqual(command.call_count, 2)
            item['State']['Pid'] = 124
            with self.assertRaisesRegex(RuntimeError, 'term_target_restarted'):
                flow.stop(release.APP)
            item['State'].update(Pid=0, Running=False, ExitCode=137)
            with self.assertRaisesRegex(RuntimeError, 'application_not_cleanly_stopped'):
                flow.stop(release.APP)
            item['State']['ExitCode'] = 0
            self.assertTrue(flow.stop(release.APP))
            self.assertFalse(any('stop' in call.args or '--signal=KILL' in call.args for call in command.call_args_list))

    def test_pending_application_stop_keeps_release_journal_in_stop_phase(self):
        for phase, route in (('stop_old', release.BRIDGE), ('stop_bridge', release.APP),
                             ('stop_rollback_bridge', release.APP)):
            flow = FakeRollout()
            flow.state['phase'], flow.route = phase, route
            flow.containers[release.BRIDGE] = app('new', 'bridge')
            with patch.object(flow, 'stop', return_value=False):
                self.assertEqual(self.run_fake(flow), 'pending')
            self.assertEqual(flow.state['phase'], phase)
            self.assertTrue(all(v['State']['Running'] for v in flow.containers.values()))

    def test_stop_rejects_financial_failures_even_after_clean_exit(self):
        flow = object.__new__(release.Rollout)
        flow.state = {'phase': 'stop_old', 'started_at': 'now', 'logs_before': {'min_id': None}}
        item = app('old', 'old-id', running=False)
        for failure in DRAIN_FAILURE_LOGS:
            with self.subTest(failure=failure), \
                    patch.object(release, 'inspect', return_value=item), \
                    patch.object(release, 'command', return_value=f'[SYS] {failure}\nbatch update finished\nserver exited') as command, \
                    patch.object(release, 'log_bounds') as bounds, \
                    patch.object(flow, 'save') as save:
                # Refund errors are not necessarily ERROR-level logs. A later
                # successful flush or retrying the release must not erase them.
                for _ in range(2):
                    with self.assertRaisesRegex(RuntimeError, 'application_writes_not_drained'):
                        flow.stop(release.APP)
                self.assertEqual(command.call_args_list, [unittest.mock.call(
                    'docker', 'logs', '--since', 'now', release.APP, stderr=True)] * 2)
                bounds.assert_not_called()
                save.assert_not_called()
                self.assertEqual(flow.state['phase'], 'stop_old')

    def test_stop_accepts_committed_finances_with_projection_warnings(self):
        flow = object.__new__(release.Rollout)
        flow.state = {'started_at': 'now', 'logs_before': {'min_id': None}}
        flow.save = lambda **values: flow.state.update(values)
        with patch.object(release, 'inspect', return_value=app('old', 'old-id', running=False)), \
                patch.object(release, 'command', return_value=DURABLE_PROJECTION_LOGS), \
                patch.object(release, 'log_bounds', return_value={'min_id': None}):
            self.assertTrue(flow.stop(release.APP))
        self.assertEqual(flow.state['logs_drained'], {'min_id': None})

    def test_rollback_restores_policy_before_reusing_stopped_original(self):
        original_policy = {'Name': 'unless-stopped', 'MaximumRetryCount': 0}
        old = {'Id': 'old-id', 'Config': {'Env': ['A=old']}, 'HostConfig': {'RestartPolicy': original_policy},
               'Mounts': [], 'NetworkSettings': {'Networks': {release.NETWORK: {}}}, 'State': {'Running': False}}
        item = copy.deepcopy(old)
        item['HostConfig']['RestartPolicy'] = {'Name': 'no', 'MaximumRetryCount': 0}
        flow = object.__new__(release.Rollout)
        flow.original = b'{"name":"synthetic"}'
        flow.private = Path('/private')
        flow.old = old
        flow.state = {'old_id': 'old-id', 'old_runtime_sha256': release.runtime_fingerprint(old),
                      'retired_restart_policies': {'old-id': original_policy}}
        calls = []
        def command(*args, **_):
            calls.append(args)
            if args[:3] == ('docker', 'update', '--restart=unless-stopped'):
                item['HostConfig']['RestartPolicy'] = copy.deepcopy(original_policy)
            return ''
        with patch.object(Path, 'read_bytes', return_value=flow.original), \
                patch.object(release, 'inspect', side_effect=lambda *_, **__: copy.deepcopy(item)), \
                patch.object(release, 'command', side_effect=command):
            flow.compose_up()
            self.assertEqual(calls[0], ('docker', 'update', '--restart=unless-stopped', 'old-id'))
            self.assertEqual(calls[1][:2], ('docker', 'compose'))
            item['State']['Running'] = True
            with self.assertRaisesRegex(RuntimeError, 'old_restart_policy_restore_refused'):
                flow.compose_up()


    def test_bridge_compose_project_isolated_from_archived_same_service(self):
        flow = object.__new__(release.Rollout)
        flow.private = Path('/private/rollout')
        flow.original = b'{"name":"home"}'
        flow.state = {'commit': 'a' * 40}
        with patch.object(release, 'command') as command:
            flow.compose_up(bridge=True)
            bridge_args = command.call_args.args
            flow.compose_up()
            main_args = command.call_args.args
        self.assertEqual(bridge_args[bridge_args.index('-p') + 1], 'home-bridge-aaaaaaaaa')
        self.assertEqual(main_args[main_args.index('-p') + 1], 'home')
        self.assertEqual(bridge_args[-1], 'new-api-bridge')
        self.assertIn('--no-deps', bridge_args)
        self.assertEqual(bridge_args[bridge_args.index('-f') + 1], '/private/rollout/compose.bridge')

    def test_shutdown_detects_stderr_flush_failure_and_killed_process(self):
        flow = object.__new__(release.Rollout)
        flow.state = {'started_at': '2026-11-11T00:00:00Z'}
        stopped = app('old', 'old', running=False)
        for message in ('request trace writes did not finish', '服务未能正常关闭，已强制退出',
                        'failed to persist performance metrics during shutdown'):
            with patch.object(release, 'inspect', return_value=stopped), \
                    patch.object(release, 'command', return_value=message) as command:
                with self.assertRaisesRegex(RuntimeError, 'writes_not_drained'):
                    flow.stop(release.APP)
                self.assertTrue(command.call_args.kwargs['stderr'])
        stopped['State']['ExitCode'] = 137
        with patch.object(release, 'inspect', return_value=stopped):
            with self.assertRaisesRegex(RuntimeError, 'not_cleanly_stopped'):
                flow.stop(release.APP, unserved=True)

    def test_ready_checks_rendered_homepage_and_assets_against_release(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            dist = root / 'candidate/web/dist'
            dist.mkdir(parents=True)
            raw = b'<html><!--umami-->\n<!--Google Analytics-->\n</html>'
            (dist / 'index.html').write_bytes(raw)
            rendered = b'<html><!--Umami QuantumNous-->\n<!--Google Analytics QuantumNous-->\n</html>'
            flow = object.__new__(release.Rollout)
            flow.args = argparse.Namespace(release=root / 'release/release.json')
            flow.old = app('old', 'old')
            flow.state = {'old_version': 'old'}
            flow.release = {'runtime_base_id': 'old', 'image_id': 'new', 'version': 'new',
                            'index_sha256': hashlib.sha256(raw).hexdigest(),
                            'entry_assets': {'/entry.js': hashlib.sha256(b'entry').hexdigest()}}
            candidate = copy.deepcopy(flow.old)
            candidate['Image'] = 'new'
            candidate['Config']['Env'].append('AUTH_CACHE_LEGACY_FENCE_KEYS=true')
            candidate['State']['Health'] = {'Status': 'healthy'}
            bodies = {'/api/status': b'{"success":true,"data":{"version":"new"}}', '/usage-logs': rendered, '/entry.js': b'entry'}
            with patch.object(release, 'inspect', return_value=candidate), \
                    patch.object(release, 'fetch', side_effect=lambda _item, path: bodies[path]):
                flow.ready(release.APP)
                bodies['/usage-logs'] = raw
                with self.assertRaisesRegex(RuntimeError, 'served_index_mismatch'):
                    flow.ready(release.APP)
                bodies['/usage-logs'] = rendered
                bodies['/entry.js'] = b'wrong bundle'
                with self.assertRaisesRegex(RuntimeError, 'served_asset_mismatch'):
                    flow.ready(release.APP)

    def test_release_accepts_bound_reused_gates_but_rejects_evidence_or_identity_drift(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            commit = 'a' * 40
            work = root / 'release-ran-aaaaaaaaa'
            work.mkdir()
            dist = root / 'candidate/web/dist'
            dist.mkdir(parents=True)
            for path, content in ((root / 'candidate/main.go', b'code'), (root / 'source.tar.gz', b'archive'),
                                  (work / 'new-api', b'binary'), (dist / 'entry.js', b'entry'), (dist / 'index.html', b'index')):
                path.write_bytes(content)
            manifest = {'commit': commit, 'web_tree': 'b' * 40, 'archive_sha256': release.digest(root / 'source.tar.gz'),
                        'files': {'main.go': release.digest(root / 'candidate/main.go')}}
            (root / 'source-manifest.json').write_bytes(release.json_bytes(manifest))
            receipt = {'result': 'passed', 'commit': commit, 'version': 'ran-aaaaaaaaa', 'image': 'new-api:ran-aaaaaaaaa',
                       'base_path': '/', 'runtime_base': 'new-api:old', 'runtime_base_id': 'old-id', 'image_id': 'new-id',
                       'frontend_operations': {'web_version': 'ran-web-bbbbbbbbb'},
                       'manifest_sha256': release.digest(root / 'source-manifest.json'), 'binary_sha256': release.digest(work / 'new-api'),
                       'assets': {'/entry.js': release.digest(dist / 'entry.js')}, 'entry_assets': {'/entry.js': release.digest(dist / 'entry.js')}}
            (work / 'release.json').write_bytes(release.json_bytes(receipt))
            startup = root / 'startup-final/result.json'
            startup.parent.mkdir()
            startup.write_bytes(release.json_bytes({'passed': True, 'commit': commit, 'new_image_id': 'new-id',
                                                    'old_image_id': 'old-id', 'mixed_version_bridge': {'passed': True}, 'remaining_containers': []}))
            reused = root / 'prior-checks.json'
            reused.write_bytes(release.json_bytes({'commit': 'b' * 40, 'passed': True}))
            gates = {'passed': True, 'commit': commit, 'manifest_sha256': receipt['manifest_sha256'],
                     'checks': sorted(release.REQUIRED_CHECKS | {'database-matrix', 'startup-matrix'}),
                     'evidence': [{'path': str(path), 'sha256': release.digest(path)} for path in (startup, reused)]}
            (work / 'gates.json').write_bytes(release.json_bytes(gates))
            labels = {'org.opencontainers.image.revision': commit, 'org.opencontainers.image.version': receipt['version'],
                      'io.new-api.source-manifest-sha256': receipt['manifest_sha256'], 'io.new-api.frontend-base-path': '/'}
            with patch.object(release, 'inspect', side_effect=lambda name, **_kwargs: {'Id': 'old-id' if name == 'new-api:old' else 'new-id', 'Config': {'Labels': labels}}):
                self.assertEqual(release.verify_release(work / 'release.json'), receipt)
                manifest['frontend_tree'] = 'c' * 64
                (root / 'source-manifest.json').write_bytes(release.json_bytes(manifest))
                receipt['manifest_sha256'] = release.digest(root / 'source-manifest.json')
                receipt['frontend_operations']['web_version'] = 'ran-web-ccccccccc'
                (work / 'release.json').write_bytes(release.json_bytes(receipt))
                gates['manifest_sha256'] = receipt['manifest_sha256']
                (work / 'gates.json').write_bytes(release.json_bytes(gates))
                labels['io.new-api.source-manifest-sha256'] = receipt['manifest_sha256']
                self.assertEqual(release.verify_release(work / 'release.json'), receipt)
                # A separately verified static release may advance while the runtime build stays immutable.
                receipt['frontend_operations']['artifact_digest'] = 'd' * 64
                original = root / 'original-release.json'
                original.write_bytes(release.json_bytes(receipt))
                original_gates = root / 'original-gates.json'
                original_gates.write_bytes(release.json_bytes(gates))
                frontend_root = root / 'frontend'
                (frontend_root / 'candidate').mkdir(parents=True)
                frontend_manifest = {'commit': 'e' * 40, 'frontend_tree': 'f' * 64, 'archive_sha256': '0' * 64}
                (frontend_root / 'source-manifest.json').write_bytes(release.json_bytes(frontend_manifest))
                log = frontend_root / 'frontend-check.log'
                log.write_text('executed static frontend check passed\n')
                verification = {'passed': True, 'commit': frontend_manifest['commit'],
                                'manifest_sha256': release.digest(frontend_root / 'source-manifest.json'),
                                'archive_sha256': frontend_manifest['archive_sha256'],
                                'artifact_digest': '1' * 64,
                                'full_source_manifest_verified': True, 'source_hashes_unchanged': True,
                                'required_stages': ['focused', 'typecheck', 'lint', 'owned-format-check', 'build', 'source-integrity', 'bun-version', 'node-version']}
                verification['stages'] = [{'name': name, 'exit_code': 0, 'log': str(log), 'log_sha256': release.digest(log)}
                                          for name in verification['required_stages']]
                verification_path = frontend_root / 'verification.json'
                verification_path.write_bytes(release.json_bytes(verification))
                new_dist = frontend_root / 'candidate/web/dist'
                new_dist.mkdir(parents=True)
                (new_dist / 'index.html').write_bytes(b'new static index')
                (new_dist / 'new.js').write_bytes(b'new static entry')
                frontend_receipt = {'result': 'passed', 'commit': frontend_manifest['commit'],
                                    'version': 'ran-web-fffffffff', 'web_version': 'ran-web-fffffffff',
                                    'frontend_tree': frontend_manifest['frontend_tree'], 'artifact_digest': '1' * 64,
                                    'manifest_sha256': verification['manifest_sha256'], 'archive_sha256': verification['archive_sha256'],
                                    'source': str(frontend_root / 'candidate'), 'verification_path': str(verification_path),
                                    'dist': str(new_dist), 'index_sha256': release.digest(new_dist / 'index.html'),
                                    'assets': {'/new.js': release.digest(new_dist / 'new.js')}, 'entry_assets': {'/new.js': release.digest(new_dist / 'new.js')},
                                    'verification_sha256': release.digest(verification_path)}
                frontend_path = frontend_root / 'release.json'
                frontend_path.write_bytes(release.json_bytes(frontend_receipt))
                mirror = root / 'protected-evidence'
                shutil.copytree(frontend_root, mirror / frontend_root.relative_to('/'))
                binding = {'schema': 1, 'binding_only_no_test_execution': True, 'evidence_root': str(mirror),
                           'original_receipt': {'path': str(original), 'sha256': release.digest(original)},
                           'original_gates': {'path': str(original_gates), 'sha256': release.digest(original_gates)},
                           'frontend_release': {'path': str(frontend_path), 'sha256': release.digest(frontend_path)}}
                binding_path = root / 'frontend-binding.json'
                binding_path.write_bytes(release.json_bytes(binding))
                rebound = copy.deepcopy(receipt)
                rebound['frontend_operations'].update(web_version=frontend_receipt['web_version'], artifact_digest=frontend_receipt['artifact_digest'])
                rebound['frontend_binding'] = {'path': str(binding_path), 'sha256': release.digest(binding_path)}
                bound_gates = copy.deepcopy(gates)
                bound_gates['evidence'] += [binding['original_receipt'], binding['original_gates'], rebound['frontend_binding']]
                (work / 'gates.json').write_bytes(release.json_bytes(bound_gates))
                (work / 'release.json').write_bytes(release.json_bytes(rebound))
                self.assertEqual(release.verify_release(work / 'release.json'), rebound)
                for name, candidate, code in (
                    ('unbound frontend', {key: value for key, value in rebound.items() if key != 'frontend_binding'}, 'frontend_web_tree_mismatch'),
                    ('runtime artifact', dict(rebound, binary_sha256='2' * 64), 'frontend_binding_runtime_changed'),
                    ('frontend mount', dict(rebound, frontend_operations=dict(rebound['frontend_operations'], web_root='/arbitrary')), 'frontend_binding_configuration_changed'),
                    ('frontend version', dict(rebound, frontend_operations=dict(rebound['frontend_operations'], web_version='ran-web-111111111')), 'frontend_binding_release_mismatch'),
                    ('frontend digest', dict(rebound, frontend_operations=dict(rebound['frontend_operations'], artifact_digest='2' * 64)), 'frontend_binding_release_mismatch'),
                    ('baseline without startup proof', dict(rebound, runtime_base='new-api:unverified', runtime_base_id='unverified'), 'missing_startup_matrix'),
                ):
                    with self.subTest(binding=name):
                        (work / 'release.json').write_bytes(release.json_bytes(candidate))
                        with self.assertRaisesRegex(RuntimeError, code):
                            release.verify_release(work / 'release.json')
                (work / 'release.json').write_bytes(release.json_bytes(rebound))
                log = mirror / log.relative_to('/')
                verification_path = mirror / verification_path.relative_to('/')
                old_log = log.read_bytes()
                log.write_bytes(b'changed validation log')
                with self.assertRaisesRegex(RuntimeError, 'frontend_binding_evidence_changed'):
                    release.verify_release(work / 'release.json')
                log.write_bytes(old_log)
                verification_path.write_bytes(b'changed verification')
                with self.assertRaisesRegex(RuntimeError, 'frontend_binding_evidence_changed'):
                    release.verify_release(work / 'release.json')
                verification_path.write_bytes(release.json_bytes(verification))
                self.assertEqual(release.verify_release(work / 'release.json'), rebound)
                log.unlink()
                with self.assertRaises(FileNotFoundError):
                    release.verify_release(work / 'release.json')
                log.symlink_to(frontend_root / 'frontend-check.log')
                with self.assertRaisesRegex(RuntimeError, 'unsafe_frontend_binding_evidence'):
                    release.verify_release(work / 'release.json')
                log.unlink(); log.write_bytes(old_log)
                log.parent.chmod(0o777)
                with self.assertRaisesRegex(RuntimeError, 'unsafe_frontend_binding_evidence'):
                    release.verify_release(work / 'release.json')
                log.parent.chmod(0o755)
                with self.assertRaisesRegex(RuntimeError, 'unsafe_frontend_binding_evidence'):
                    release.verified_document({'path': '/../../outside', 'sha256': 'a' * 64}, str(mirror))
                with self.assertRaisesRegex(RuntimeError, 'unsafe_frontend_binding_evidence'):
                    release.verified_document({'path': str(frontend_path), 'sha256': release.digest(frontend_path)}, str(mirror / '..'))
                self.assertEqual(release.verify_release(work / 'release.json'), rebound)
                # Even correctly rehashed documents cannot omit or fail required validation stages.
                bad_stage = copy.deepcopy(verification)
                bad_stage['stages'][0]['exit_code'] = 1
                for invalid_proof in (dict(verification, required_stages=[]), bad_stage):
                    verification_path.write_bytes(release.json_bytes(invalid_proof))
                    frontend_path.write_bytes(release.json_bytes(dict(frontend_receipt, verification_sha256=release.digest(verification_path))))
                    altered_binding = dict(binding, frontend_release={'path': str(frontend_path), 'sha256': release.digest(frontend_path)})
                    binding_path.write_bytes(release.json_bytes(altered_binding))
                    altered = dict(rebound, frontend_binding={'path': str(binding_path), 'sha256': release.digest(binding_path)})
                    (work / 'release.json').write_bytes(release.json_bytes(altered))
                    changed_gates = dict(gates, evidence=gates['evidence'] + [binding['original_receipt'], binding['original_gates'], altered['frontend_binding']])
                    (work / 'gates.json').write_bytes(release.json_bytes(changed_gates))
                    with self.assertRaisesRegex(RuntimeError, 'frontend_binding_validation_failed'):
                        release.verify_release(work / 'release.json')
                verification_path.write_bytes(release.json_bytes(verification))
                frontend_path.write_bytes(release.json_bytes(frontend_receipt))
                binding_path.write_bytes(release.json_bytes(binding))
                (work / 'release.json').write_bytes(release.json_bytes(rebound))
                (work / 'gates.json').write_bytes(release.json_bytes(bound_gates))
                self.assertEqual(release.verify_release(work / 'release.json'), rebound)
                # Independent attachment binding never rewrites the historical runtime receipts or gates.
                self.assertEqual(json.loads(original.read_bytes()), receipt)
                self.assertEqual(json.loads(original_gates.read_bytes()), gates)
                (work / 'release.json').write_bytes(release.json_bytes(receipt))
                (work / 'gates.json').write_bytes(release.json_bytes(gates))
                reused.write_bytes(b'changed')
                with self.assertRaisesRegex(RuntimeError, 'gate_evidence_changed'):
                    release.verify_release(work / 'release.json')
                gates['commit'] = 'c' * 40
                (work / 'gates.json').write_bytes(release.json_bytes(gates))
                with self.assertRaisesRegex(RuntimeError, 'validation_gate_identity_mismatch'):
                    release.verify_release(work / 'release.json')

    def test_edge_crash_resume_distinguishes_unmodified_and_switched_config(self):
        for content, expected in ((b'original', ['rollback', 'switch']), (b'after', ['rollback', 'switch'])):
            with self.subTest(content=content), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                edge_config = root / 'nginx.conf'
                edge_config.write_bytes(content)
                receipt = root / 'to-bridge-1'
                receipt.mkdir()
                hashes = {key + '_sha256': hashlib.sha256(value).hexdigest()
                          for key, value in [('original', b'original'), ('before', b'before'), ('after', b'after')]}
                (receipt / 'state.json').write_text(json.dumps(dict(hashes, phase='switching')))
                flow = object.__new__(release.Rollout)
                flow.private = root
                flow.state = {'edges': {'to-bridge': [receipt.name]}}
                actions = []
                flow.save = lambda: None
                flow.edge = lambda action, *_args, **_kwargs: actions.append(action)
                with patch.object(release, 'EDGE_CONFIG', edge_config):
                    flow.switch('to-bridge', release.APP, release.BRIDGE, 'new')
                self.assertEqual(actions, expected)


class SatelliteReleaseTests(unittest.TestCase):
    def test_restart_during_switch_restores_healthy_predecessor_before_drain(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            flow = object.__new__(satellite.SatelliteRollout)
            old, new = {'slot': 'blue'}, {'slot': 'green'}
            flow.state = {'phase': 'switch', 'old': old, 'new': new}
            flow.guard = Mock()
            flow.guard_trace_spool_rollback = Mock()
            flow.ready = Mock(side_effect=[True, RuntimeError('not_ready'), True])
            flow.record_active, flow.save, flow.terminate = Mock(), Mock(), Mock()
            # The marker was already flipped before a worker interruption.
            with patch.object(satellite, 'ROLLOUT', root), patch.object(satellite, 'ACTIVE', root / 'active-blue'):
                self.assertEqual(satellite.current_slot(), 'green')
                with self.assertRaisesRegex(RuntimeError, 'not_ready'):
                    flow.advance()
                self.assertEqual(satellite.current_slot(), 'blue')
            flow.guard_trace_spool_rollback.assert_called_once()
            flow.record_active.assert_called_once_with(old)
            flow.save.assert_called_once_with('rollback_drain', quiet_since=None, term_target=None)
            flow.terminate.assert_not_called()

    def test_busy_handoff_never_bounces_back_or_terminates_an_open_stream(self):
        for source, target in (('blue', 'green'), ('green', 'blue')):
            with self.subTest(source=source), tempfile.TemporaryDirectory() as directory:
                marker = Path(directory) / 'active-blue'
                if source == 'blue':
                    marker.write_bytes(b'blue\n')
                calls, routes = [], []
                trial = Mock(marker=marker, st={'phase': 'candidate'})
                trial.save.side_effect = lambda phase, **values: trial.st.update(phase=phase, **values)
                trial.verify_entry.side_effect = lambda: routes.append(handoff.selected_slot(marker))

                def sample(start):
                    calls.append(start)
                    routes.append(handoff.selected_slot(marker))
                    return {source: dict(ok=20, requests=20, errors=0, **{'5xx': 0}),
                            target: dict(ok=len(calls) * 850, requests=len(calls) * 850, errors=0, **{'5xx': 0})}

                trial.sample.side_effect = sample
                now = [0]
                with patch.object(handoff.time, 'monotonic', side_effect=lambda: now[0]), \
                        patch.object(handoff.time, 'sleep', side_effect=lambda _: now.__setitem__(0, now[0]+60)), \
                        patch.object(handoff, 'select_slot', wraps=handoff.select_slot) as switch:
                    handoff.handoff(trial, source, target)
                    switch.assert_called_once_with(marker, source, target)
                self.assertEqual(routes, [target] * 5)
                self.assertEqual(len(set(calls)), 1)
                trial.accept.assert_called_once()
                trial.restore_previous.assert_not_called()
                trial.terminate.assert_not_called()

    def test_failed_or_interrupted_observation_restores_only_new_requests(self):
        for reason in ('billing', '5xx', 'interrupted', 'unhealthy', 'publish'):
            with self.subTest(reason=reason), tempfile.TemporaryDirectory() as directory:
                marker = Path(directory) / 'active-blue'
                phase = 'observing' if reason == 'interrupted' else 'candidate'
                if phase == 'candidate':
                    marker.write_bytes(b'blue\n')
                trial = Mock(marker=marker, st={'phase': phase})
                trial.committed.return_value = False
                trial.save.side_effect = lambda phase, **values: trial.st.update(phase=phase, **values)
                trial.restore_previous.side_effect = lambda: handoff.select_slot(marker, 'green', 'blue')
                if reason == 'unhealthy':
                    trial.verify_entry.side_effect = RuntimeError('entry_failed')
                if reason == 'publish':
                    trial.accept.side_effect = RuntimeError('receipt_failed')
                trial.sample.return_value = {
                    'green': {'ok': 1800, 'requests': 1801, '5xx': int(reason == '5xx'), 'errors': 0},
                    'blue': {'ok': 4, 'requests': 4, '5xx': 0, 'errors': int(reason == 'billing')},
                }
                with patch.object(handoff.time, 'monotonic', side_effect=[0, 120, 120, 120]), \
                        self.assertRaises(RuntimeError):
                    handoff.handoff(trial, 'blue', 'green')
                self.assertEqual(handoff.selected_slot(marker), 'blue')
                trial.restore_previous.assert_called_once()
                trial.terminate.assert_not_called()
                if reason != 'publish':
                    trial.accept.assert_not_called()

    def test_handoff_rejects_stale_marker_and_stalled_accounting(self):
        with tempfile.TemporaryDirectory() as directory:
            marker = Path(directory) / 'active-blue'
            trial = Mock(marker=marker, st={'phase': 'candidate'})
            with self.assertRaisesRegex(RuntimeError, 'stale_handoff'):
                handoff.handoff(trial, 'blue', 'green')
            trial.save.assert_not_called()
            marker.symlink_to('missing')
            with self.assertRaisesRegex(RuntimeError, 'unsafe_slot_marker'):
                handoff.handoff(trial, 'green', 'blue')
            self.assertTrue(marker.is_symlink())
        live = dict(busy=89, avg_locked=2, max_lock_ms=20, oldest_ms=62, sync_ms=0)
        handoff.check_database_pressure(live)
        for degraded in ({'oldest_ms': 4000}, {'max_lock_ms': 1000}, {'sync_ms': 15000}):
            with self.assertRaisesRegex(RuntimeError, 'settlement_or_sync_stalled'):
                handoff.check_database_pressure(live | degraded)

    def test_satellite_dashboard_drain_only_after_normal_or_rollback_cutover(self):
        old = {'id': 'old-id', 'name': 'old', 'slot': 'blue'}
        new = {'id': 'new-id', 'name': 'new', 'slot': 'green'}
        for phase, retired, serving in [('drain', old, new), ('rollback_drain', new, old)]:
            with self.subTest(phase=phase):
                flow = object.__new__(satellite.SatelliteRollout)
                flow.state = {'phase': phase, 'old': old, 'new': new}
                flow.save = lambda **values: flow.state.update(values)
                flow.item = lambda _: self.runtime()
                with patch.object(satellite, 'current_slot', return_value=serving['slot']) as slot, \
                        patch.object(satellite, 'drain_dashboard_streams', return_value=True) as drain, \
                        patch.object(satellite, 'caddy_api', return_value=[]), \
                        patch.object(satellite, 'application_connections', return_value=1):
                    self.assertFalse(flow.drained(retired))
                    self.assertFalse(flow.drained(retired))
                    self.assertEqual(drain.call_args_list, [unittest.mock.call(retired['name'], retired['id'])] * 2)
                    self.assertEqual(flow.state['dashboard_drain_signals'], 2)
                    slot.return_value = retired['slot']
                    with self.assertRaisesRegex(RuntimeError, 'serving_route_changed'):
                        flow.drained(retired)
                    self.assertEqual(drain.call_count, 2)
                    flow.state['phase'] = 'prepared'
                    self.assertFalse(flow.drained(retired))
                    self.assertEqual(drain.call_count, 2)

    def runtime(self):
        item = app('old', 'old-id')
        item['Config'].update(Cmd=None, Env=[
            'SATELLITE_ROLE=satellite', 'SATELLITE_NODE_ID=ran-us2', 'NODE_NAME=ran-us2',
            'HOST=127.0.0.1', 'PORT=3000', 'BATCH_UPDATE_ENABLED=false',
            'SQL_DSN=postgres://private:secret@127.0.0.1:25432/newapi',
            'REDIS_CONN_STRING=redis://:private@127.0.0.1:26379/0', 'CRYPTO_SECRET=private',
        ])
        item['HostConfig'].update(NetworkMode='host', RestartPolicy={'Name': 'unless-stopped'})
        item['Mounts'] = [{'Destination': '/data', 'RW': True}]
        return item

    def test_satellite_candidate_preserves_identity_secrets_and_shared_mounts(self):
        old = self.runtime()
        config = satellite.candidate_config(old, 'new', 'green', Path('/private/journal.json'))
        before, after = release.environment(old['Config']['Env']), release.environment(config['Env'])
        self.assertEqual(after.pop('PORT'), '3001')
        self.assertEqual(after.pop('SATELLITE_DIRECT_UPSTREAM'), 'true')
        before.pop('PORT')
        self.assertEqual(after, before)
        self.assertEqual(config['HostConfig'], old['HostConfig'])
        self.assertEqual(config['Healthcheck']['Test'][-1], 'http://127.0.0.1:3001/api/status')
        self.assertNotIn('com.docker.compose.project', config['Labels'])

    def test_satellite_stdout_logs_enable_inherit_compose_and_rollback(self):
        for old_command, enable in ((None, True), ([], True), (['--log-dir='], False)):
            with self.subTest(command=old_command, enable=enable), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                old = self.runtime()
                old['Config']['Cmd'] = old_command
                old['HostConfig']['LogConfig'] = {'Type': 'json-file', 'Config': {'max-size': '10m', 'max-file': '3'}}
                original = {'services': {'app': {'image': old['Image'], 'container_name': 'old',
                            'environment': release.environment(old['Config']['Env']), 'healthcheck': {'test': []},
                            'logging': {'driver': 'json-file', 'options': {'max-size': '10m', 'max-file': '3'}}}}}
                if old_command is not None:
                    original['services']['app']['command'] = old_command
                (root / 'app.before.json').write_bytes(release.json_bytes(old))
                (root / 'compose.before.json').write_bytes(release.json_bytes(original))
                flow = object.__new__(satellite.SatelliteRollout)
                flow.private, flow.args = root, argparse.Namespace(state=root / 'state.json', stdout_only_logs=enable)
                old_target = {'name': 'old', 'id': 'old-id', 'image_id': old['Image'], 'slot': 'blue', 'version': 'old'}
                new_target = {'name': 'new', 'id': 'new-id', 'image_id': old['Image'], 'slot': 'green', 'version': 'old'}
                flow.state = {'old': old_target, 'new': new_target, 'stdout_only_logs': enable}
                config = satellite.candidate_config(old, old['Image'], 'green', flow.args.state, stdout_only_logs=enable)
                candidate = copy.deepcopy(old)
                candidate.update(Id='new-id', HostConfig=config['HostConfig'])
                candidate['Config'].update(Env=config['Env'], Cmd=config['Cmd'])
                flow.item = lambda target: candidate if target['id'] == 'new-id' else old
                self.assertEqual(config['Image'], old['Image'])
                self.assertEqual(config['Cmd'], ['--log-dir='])
                self.assertEqual(config['HostConfig'], old['HostConfig'])
                inherited = satellite.candidate_config(candidate, 'next-image', 'blue', root / 'next.json')
                self.assertEqual(inherited['Cmd'], ['--log-dir='])
                self.assertEqual(inherited['HostConfig']['LogConfig'], old['HostConfig']['LogConfig'])
                with patch.object(satellite.edge_switch, 'status', return_value=True), \
                        patch.object(satellite, 'APP_COMPOSE', root / 'compose.active.json'), \
                        patch.object(satellite, 'REGISTRY', root / 'active.json'):
                    self.assertTrue(flow.ready(new_target))
                    flow.record_active(new_target)
                    saved = release.read_json(root / 'compose.active.json')['services']['app']
                    self.assertEqual(saved['command'], ['--log-dir='])
                    self.assertEqual(saved['logging'], original['services']['app']['logging'])
                    candidate['Config']['Cmd'] = None
                    with self.assertRaisesRegex(RuntimeError, 'application_logging_configuration_changed'):
                        flow.ready(new_target)
                    candidate['Config']['Cmd'] = ['--log-dir=']
                    candidate['HostConfig']['LogConfig']['Config']['max-size'] = '20m'
                    with self.assertRaisesRegex(RuntimeError, 'application_logging_configuration_changed'):
                        flow.ready(new_target)
                    self.assertTrue(flow.ready(old_target))
                    flow.record_active(old_target)
                    restored = release.read_json(root / 'compose.active.json')['services']['app']
                    self.assertEqual(restored.get('command'), original['services']['app'].get('command'))
                    self.assertEqual('command' in restored, 'command' in original['services']['app'])
                    self.assertEqual(restored['logging'], original['services']['app']['logging'])
                    self.assertEqual(restored['environment'], original['services']['app']['environment'])
                self.assertEqual(release.read_json(root / 'app.before.json'), old)
                self.assertEqual(release.read_json(root / 'compose.before.json'), original)

    def test_satellite_stdout_logs_reject_unsafe_commands_and_unbounded_rotation(self):
        for command in ('', '--log-dir=', ['--log-dir'], ['--log-dir=./logs'], ['--log-dir=', '--port=9999']):
            old = self.runtime()
            old['Config']['Cmd'] = command
            with self.subTest(command=command), self.assertRaisesRegex(RuntimeError, 'unsupported_container_configuration'):
                satellite.candidate_config(old, 'new', 'green', Path('/private/state.json'), stdout_only_logs=True)
        for logging in (None, {}, {'Type': 'local', 'Config': {'max-size': '10m', 'max-file': '3'}},
                        {'Type': 'json-file', 'Config': {}},
                        *({'Type': 'json-file', 'Config': {'max-size': size, 'max-file': files}}
                          for size, files in (('10m', ''), ('', '3'), ('0', '3'), ('-1', '3'), ('0m', '3'),
                                              ('1.5m', '3'), ('10m', '0'), ('10m', '-1'), ('10m', 3)))):
            for command, enable in ((None, True), (['--log-dir='], False)):
                old = self.runtime()
                old['Config']['Cmd'], old['HostConfig']['LogConfig'] = command, logging
                with self.subTest(logging=logging, inherited=not enable), \
                        self.assertRaisesRegex(RuntimeError, 'stdout_logs_require_bounded_json_file'):
                    satellite.candidate_config(old, 'new', 'green', Path('/private/state.json'), stdout_only_logs=enable)

    def test_satellite_stdout_logs_flag_is_pinned_on_resume(self):
        flow = object.__new__(satellite.SatelliteRollout)
        for stored, requested in ((True, False), (False, True), (None, True)):
            flow.state = {} if stored is None else {'stdout_only_logs': stored}
            flow.args = argparse.Namespace(stdout_only_logs=requested)
            with self.subTest(stored=stored, requested=requested), \
                    self.assertRaisesRegex(RuntimeError, 'stdout_logs_release_changed'):
                flow.guard()
        flow.state, flow.args = {}, argparse.Namespace()
        self.assertFalse(flow.stdout_only_logs(), 'old journals remain valid without the new flag')
        flow.state, flow.args = {'stdout_only_logs': True}, argparse.Namespace(stdout_only_logs=True)
        self.assertTrue(flow.stdout_only_logs())

    def test_satellite_trace_spool_requires_compatible_drained_release(self):
        old = self.runtime()
        with self.assertRaisesRegex(RuntimeError, 'trace_spool_compatible_release_required'):
            satellite.candidate_config(old, 'new', 'green', Path('/private/journal.json'), trace_spool='enable')
        prepared = satellite.candidate_config(old, 'new', 'green', Path('/private/journal.json'), trace_spool='prepare')
        values = release.environment(prepared['Env'])
        self.assertEqual(values['SATELLITE_TRACE_SPOOL_ENABLED'], 'false')
        self.assertEqual(values['SATELLITE_TRACE_SPOOL_DIR'], '/data/request-trace-spool')
        compatible = copy.deepcopy(old)
        compatible['Config']['Env'], compatible['Image'] = prepared['Env'], 'new'
        enabled = satellite.candidate_config(compatible, 'new', 'blue', Path('/private/enable.json'), trace_spool='enable')
        values = release.environment(enabled['Env'])
        self.assertEqual(values['SATELLITE_TRACE_SPOOL_ENABLED'], 'true')
        self.assertEqual(int(values['SATELLITE_TRACE_SPOOL_MAX_BYTES']), 2 << 30)
        self.assertEqual(values['SATELLITE_TRACE_SPOOL_MAX_FILES'], '16384')
        self.assertEqual(enabled['HostConfig'], old['HostConfig'])
        with self.assertRaisesRegex(RuntimeError, 'trace_spool_compatible_release_required'):
            satellite.candidate_config(compatible, 'different', 'blue', Path('/private/enable.json'), trace_spool='enable')

    def test_satellite_trace_spool_file_cap_preserves_other_settings_and_rollback(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            old = self.runtime()
            old['Config']['Env'] += ['SATELLITE_TRACE_SPOOL_DIR=/data/request-trace-spool',
                                     'SATELLITE_TRACE_SPOOL_ENABLED=true',
                                     'SATELLITE_TRACE_SPOOL_MAX_BYTES=1073741824',
                                     'SATELLITE_TRACE_SPOOL_MAX_FILES=16384']
            before = release.environment(old['Config']['Env'])
            original = {'services': {'app': {'environment': before, 'healthcheck': {'test': []},
                                             'image': old['Image'], 'container_name': 'old'}}}
            (root / 'app.before.json').write_bytes(release.json_bytes(old))
            (root / 'compose.before.json').write_bytes(release.json_bytes(original))
            flow = object.__new__(satellite.SatelliteRollout)
            flow.private, flow.args = root, argparse.Namespace(state=root / 'state.json', trace_spool_max_files=65536)
            old_target = {'name': 'old', 'id': 'old-id', 'image_id': old['Image'], 'slot': 'blue', 'version': 'old'}
            new_target = {'name': 'new', 'id': 'new-id', 'image_id': old['Image'], 'slot': 'green', 'version': 'old'}
            flow.state = {'old': old_target, 'new': new_target, 'trace_spool_max_files': 65536}
            config = satellite.candidate_config(old, old['Image'], 'green', flow.args.state,
                                                trace_spool_max_files=65536)
            candidate = copy.deepcopy(old)
            candidate['Id'], candidate['Config']['Env'] = 'new-id', config['Env']
            flow.item = lambda target: candidate if target['id'] == 'new-id' else old
            expected = dict(before, PORT='3001', SATELLITE_DIRECT_UPSTREAM='true',
                            SATELLITE_TRACE_SPOOL_MAX_FILES='65536')
            self.assertEqual(release.environment(config['Env']), expected)
            self.assertEqual(config['Image'], old['Image'])
            self.assertEqual(config['HostConfig'], old['HostConfig'])
            with patch.object(satellite.edge_switch, 'status', return_value=True), \
                    patch.object(satellite, 'APP_COMPOSE', root / 'compose.active.json'), \
                    patch.object(satellite, 'REGISTRY', root / 'active.json'):
                self.assertTrue(flow.ready(new_target))
                flow.record_active(new_target)
                self.assertEqual(release.read_json(root / 'compose.active.json')['services']['app']['environment'], expected)
                candidate['Config']['Env'] = dict(expected, SATELLITE_TRACE_SPOOL_MAX_FILES='16384')
                with self.assertRaisesRegex(RuntimeError, 'application_configuration_changed'):
                    flow.ready(new_target)
                self.assertTrue(flow.ready(old_target))
                flow.record_active(old_target)
                self.assertEqual(release.read_json(root / 'compose.active.json')['services']['app']['environment'], before)
            self.assertEqual(release.read_json(root / 'app.before.json'), old)
            self.assertEqual(release.read_json(root / 'compose.before.json'), original)

    def test_satellite_trace_spool_file_cap_rejects_invalid_or_unprepared_release(self):
        for value in (0, -1, 65537, '16384', True, 1.5):
            with self.subTest(value=value), self.assertRaisesRegex(RuntimeError, 'invalid_trace_spool_max_files'):
                satellite.trace_spool_environment(None, value)
        self.assertEqual(satellite.trace_spool_environment(None, 1), {'SATELLITE_TRACE_SPOOL_MAX_FILES': '1'})
        for mode in ('prepare', 'enable'):
            with self.subTest(mode=mode), self.assertRaisesRegex(RuntimeError, 'trace_spool_capacity_requires_enabled_release'):
                satellite.trace_spool_environment(mode, 65536)
        for enabled, directory, image in ((None, None, 'old'),
                                          ('false', '/data/request-trace-spool', 'old'),
                                          ('true', '/other', 'old'),
                                          ('true', '/data/request-trace-spool', 'different')):
            with self.subTest(enabled=enabled, directory=directory, image=image):
                old = self.runtime()
                if enabled is not None:
                    old['Config']['Env'] += ['SATELLITE_TRACE_SPOOL_ENABLED=' + enabled,
                                             'SATELLITE_TRACE_SPOOL_DIR=' + directory]
                with self.assertRaisesRegex(RuntimeError, 'trace_spool_capacity_requires_enabled_release'):
                    satellite.candidate_config(old, image, 'green', Path('/private/state.json'), trace_spool_max_files=65536)
        with patch.object(satellite, 'inspect') as inspect, patch.object(satellite, 'private_write') as write:
            with self.assertRaisesRegex(RuntimeError, 'trace_spool_capacity_requires_managed_release'):
                satellite.prepare(argparse.Namespace(bootstrap=True, trace_spool_max_files=65536))
            inspect.assert_not_called()
            write.assert_not_called()

    def test_satellite_trace_spool_file_cap_is_pinned_on_resume(self):
        flow = object.__new__(satellite.SatelliteRollout)
        flow.state = {'trace_spool_max_files': 65536}
        for value in (None, 16384):
            flow.args = argparse.Namespace(trace_spool_max_files=value)
            with self.subTest(value=value), self.assertRaisesRegex(RuntimeError, 'trace_spool_max_files_changed'):
                flow.guard()
        flow.args.trace_spool_max_files = 65536
        self.assertEqual(flow.trace_spool_values(), {'SATELLITE_TRACE_SPOOL_MAX_FILES': '65536'})
        flow.state = {}
        with self.assertRaisesRegex(RuntimeError, 'trace_spool_max_files_changed'):
            flow.guard()
        flow.args = argparse.Namespace()
        self.assertEqual(flow.trace_spool_values(), {})

    def test_satellite_trace_spool_latch_blocks_older_journal_after_compatible_rollback(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            latch, registry = root / 'trace-spool.json', root / 'active.json'
            flow = object.__new__(satellite.SatelliteRollout)
            flow.private = root
            legacy = self.runtime()
            (root / 'app.before.json').write_text(json.dumps(legacy))
            flow.state = {'phase': 'complete', 'bootstrap': False,
                          'old': {'id': 'legacy'}, 'new': {'id': 'prepared'}}
            flow.guard = lambda: satellite.check(release.read_json(registry)['id'] in
                                                (flow.state['old']['id'], flow.state['new']['id']),
                                                'superseded_release_journal')
            with patch.object(satellite, 'TRACE_SPOOL_LATCH', latch), \
                    patch.object(satellite, 'command') as command, patch.object(satellite, 'route') as route:
                # Prior to enabling, the prepare release can still roll back.
                flow.guard_trace_spool_rollback()
                satellite.private_write(latch, release.json_bytes({'encoding': 'spool_v1', 'image_id': 'compatible'}))
                prepared = copy.deepcopy(legacy)
                prepared['Config']['Env'] += ['SATELLITE_TRACE_SPOOL_DIR=/data/request-trace-spool',
                                             'SATELLITE_TRACE_SPOOL_ENABLED=false']
                (root / 'app.before.json').write_text(json.dumps(prepared))
                flow.guard_trace_spool_rollback()
                # Enable's rollback restores this ID, so the old identity guard
                # alone now passes the earlier prepare journal again.
                registry.write_text(json.dumps({'id': 'prepared'}))
                (root / 'app.before.json').write_text(json.dumps(legacy))
                with self.assertRaisesRegex(RuntimeError, 'trace_spool_incompatible_rollback'):
                    flow.rollback()
                command.assert_not_called()
                route.assert_not_called()
                self.assertTrue(latch.exists())

    def test_satellite_trace_spool_latch_is_durable_before_candidate_start(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            latch = root / 'trace-spool.json'
            candidate = self.runtime()
            candidate.update(Id='candidate-id', Image='compatible')
            candidate['State']['Running'] = False
            candidate['Config']['Env'] += ['SATELLITE_TRACE_SPOOL_DIR=/data/request-trace-spool',
                                          'SATELLITE_TRACE_SPOOL_ENABLED=true']
            candidate['Config']['Labels']['io.new-api.satellite-rollout'] = str(root / 'enable.json')
            flow = object.__new__(satellite.SatelliteRollout)
            flow.args = argparse.Namespace(state=root / 'enable.json', ready_timeout=1)
            flow.state = {'new': {'id': 'candidate-id', 'name': 'candidate', 'image_id': 'compatible', 'slot': 'green'}}
            flow.item, flow.ready, flow.save = lambda _: candidate, lambda _: True, lambda: None

            def start(*args):
                self.assertEqual(args, ('docker', 'start', 'candidate'))
                self.assertEqual(release.read_json(latch)['encoding'], 'spool_v1')
                self.assertEqual(latch.stat().st_mode & 0o777, 0o600)

            with patch.object(satellite, 'TRACE_SPOOL_LATCH', latch), \
                    patch.object(satellite, 'inspect', return_value=candidate), \
                    patch.object(satellite, 'command', side_effect=start) as command:
                flow.create()
                command.assert_called_once()
                latch.unlink()
                command.reset_mock()
                with patch.object(satellite, 'private_write', side_effect=OSError('disk unavailable')):
                    with self.assertRaises(OSError):
                        flow.create()
                command.assert_not_called()

    def test_satellite_observability_candidate_compose_and_rollback_agree(self):
        for mode in ('preserve', 'new', 'rotate'):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as directory, root_owned_files():
                root = Path(directory)
                old = self.runtime()
                if mode != 'new':
                    old['Config']['Env'].append('METRICS_TOKEN=' + 'old-token-' * 4)
                before = release.environment(old['Config']['Env'])
                original = {'services': {'app': {'environment': before, 'healthcheck': {'test': []},
                                                 'image': 'old', 'container_name': 'old'}}}
                (root / 'app.before.json').write_bytes(release.json_bytes(old))
                (root / 'compose.before.json').write_bytes(release.json_bytes(original))
                path = None
                if mode != 'preserve':
                    path = root / 'observability.env'
                    path.write_text('METRICS_TOKEN=' + 'new-token-' * 4 + '\n')
                    path.chmod(0o600)
                values, binding = release.observability_environment(path)
                flow = object.__new__(satellite.SatelliteRollout)
                flow.private, flow.args = root, argparse.Namespace(state=root / 'state.json', observability_env=path)
                old_target = {'name': 'old', 'id': 'old-id', 'image_id': 'old', 'slot': 'blue', 'version': 'old'}
                new_target = {'name': 'new', 'id': 'new-id', 'image_id': 'new', 'slot': 'green', 'version': 'new'}
                flow.state = {'old': old_target, 'new': new_target, 'observability_env': binding}
                config = satellite.candidate_config(old, 'new', 'green', flow.args.state, flow.observability_values())
                candidate = copy.deepcopy(old)
                candidate.update(Id='new-id', Image='new')
                candidate['Config']['Env'] = config['Env']
                flow.item = lambda target: candidate if target['id'] == 'new-id' else old
                expected = dict(before, PORT='3001', SATELLITE_DIRECT_UPSTREAM='true', **values)
                self.assertEqual(release.environment(config['Env']), expected)
                with patch.object(satellite.edge_switch, 'status', return_value=True), \
                        patch.object(satellite, 'APP_COMPOSE', root / 'compose.active.json'), \
                        patch.object(satellite, 'REGISTRY', root / 'active.json'):
                    self.assertTrue(flow.ready(new_target))
                    flow.record_active(new_target)
                    saved = release.read_json(root / 'compose.active.json')['services']['app']['environment']
                    self.assertEqual(saved, expected)
                    candidate['Config']['Env'] = dict(expected, METRICS_TOKEN='wrong-token-' * 4)
                    with self.assertRaisesRegex(RuntimeError, 'application_configuration_changed'):
                        flow.ready(new_target)
                    self.assertTrue(flow.ready(old_target))
                    flow.record_active(old_target)
                    restored = release.read_json(root / 'compose.active.json')['services']['app']['environment']
                    self.assertEqual(restored, before)
                self.assertEqual(release.read_json(root / 'app.before.json'), old)
                self.assertEqual(release.read_json(root / 'compose.before.json'), original)
                self.assertNotIn('new-token-' * 4, json.dumps(flow.state))

    def test_satellite_sync_transport_is_pinned_and_rollback_preserves_old_urls(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            old = self.runtime()
            old['Config']['Env'].append('SATELLITE_SYNC_URL=http://127.0.0.1:18079')
            before = release.environment(old['Config']['Env'])
            original = {'services': {'app': {'environment': before, 'healthcheck': {'test': []}}}}
            (root / 'app.before.json').write_bytes(release.json_bytes(old))
            (root / 'compose.before.json').write_bytes(release.json_bytes(original))
            flow = object.__new__(satellite.SatelliteRollout)
            flow.private, flow.args = root, argparse.Namespace(
                state=root / 'state.json', sync_url='http://127.0.0.1:18080',
                trace_sync_url='http://127.0.0.1:18081')
            values = satellite.sync_transport_environment(flow.args)
            old_target = {'name': 'old', 'id': 'old-id', 'image_id': 'old', 'slot': 'blue', 'version': 'old'}
            new_target = {'name': 'new', 'id': 'new-id', 'image_id': 'new', 'slot': 'green', 'version': 'new'}
            flow.state = {'old': old_target, 'new': new_target, 'sync_transport': values}
            config = satellite.candidate_config(old, 'new', 'green', flow.args.state,
                                                sync_transport=flow.sync_transport_values())
            candidate = copy.deepcopy(old)
            candidate.update(Id='new-id', Image='new')
            candidate['Config']['Env'] = config['Env']
            flow.item = lambda target: candidate if target['id'] == 'new-id' else old
            expected = dict(before, PORT='3001', SATELLITE_DIRECT_UPSTREAM='true', **values)
            self.assertEqual(release.environment(config['Env']), expected)
            with patch.object(satellite.edge_switch, 'status', return_value=True), \
                    patch.object(satellite, 'APP_COMPOSE', root / 'compose.active.json'), \
                    patch.object(satellite, 'REGISTRY', root / 'active.json'):
                self.assertTrue(flow.ready(new_target))
                flow.record_active(new_target)
                self.assertEqual(release.read_json(root / 'compose.active.json')['services']['app']['environment'], expected)
                flow.args.trace_sync_url = 'http://127.0.0.1:18082'
                with self.assertRaisesRegex(RuntimeError, 'satellite_sync_transport_changed'):
                    flow.sync_transport_values()
                flow.args.trace_sync_url = values['SATELLITE_TRACE_SYNC_URL']
                self.assertTrue(flow.ready(old_target))
                flow.record_active(old_target)
                self.assertEqual(release.read_json(root / 'compose.active.json')['services']['app']['environment'], before)
            self.assertEqual(satellite.sync_transport_environment(argparse.Namespace()), {})
        for value in ('http://example.com', 'http://localhost:18080', 'https://user:pass@example.com',
                      'https://example.com/path', 'https://example.com?x=1', 'https://example.com#fragment',
                      'http://127.0.0.1:70000', 'http://127.0.0.1:0', 'http://127.0.0.1\n', ''):
            with self.subTest(value=value), self.assertRaisesRegex(RuntimeError, 'invalid_satellite_transport_url'):
                satellite.sync_transport_environment(argparse.Namespace(trace_sync_url=value))

    def test_satellite_parallel_release_requires_local_postgresql(self):
        for dsn in ('file:main.db', 'root:secret@tcp(localhost)/main', 'postgres://host.example/main'):
            with self.subTest(dsn=dsn):
                item = self.runtime()
                item['Config']['Env'] = [value if not value.startswith('SQL_DSN=') else 'SQL_DSN=' + dsn
                                         for value in item['Config']['Env']]
                with self.assertRaisesRegex(RuntimeError, 'postgresql_local_database_required'):
                    satellite.validate_runtime(item)

    def test_satellite_readiness_is_a_successful_rollback_wait_probe(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            item = self.runtime()
            (root / 'app.before.json').write_text(json.dumps(item))
            flow = object.__new__(satellite.SatelliteRollout)
            flow.private, flow.state = root, {'new': {'id': 'new-id'}}
            flow.item = lambda _: item
            target = {'id': 'old-id', 'slot': 'blue', 'version': 'old'}
            with patch.object(satellite.edge_switch, 'status', return_value=True):
                satellite.edge_switch.wait_for(lambda: flow.ready(target), .01)

    def test_satellite_switch_changes_marker_without_reloading_caddy(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with patch.object(satellite, 'ROLLOUT', root), patch.object(satellite, 'ACTIVE', root / 'active-blue'), \
                    patch.object(satellite, 'command') as command:
                satellite.route('blue')
                self.assertEqual(satellite.current_slot(), 'blue')
                satellite.route('green')
                self.assertEqual(satellite.current_slot(), 'green')
                command.assert_not_called()

    def test_satellite_candidate_refuses_a_port_with_a_real_listener(self):
        with socket.socket() as listener:
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            listener.bind(('127.0.0.1', 0))
            listener.listen()
            flow = object.__new__(satellite.SatelliteRollout)
            flow.state = {'new': {'name': 'candidate', 'slot': 'green'}}
            with patch.object(satellite, 'PORTS', {'green': listener.getsockname()[1]}), \
                    patch.object(satellite, 'inspect', return_value=None), patch.object(satellite, 'command') as command:
                with self.assertRaises(OSError):
                    flow.create()
                command.assert_not_called()

    def test_satellite_drain_requires_proxy_and_application_both_quiet(self):
        flow = object.__new__(satellite.SatelliteRollout)
        flow.state = {}
        flow.save = lambda **values: flow.state.update(values)
        flow.item = lambda _: self.runtime()
        target = {'id': 'old-id', 'slot': 'blue'}
        with patch.object(satellite, 'caddy_api', return_value=[{'address': '127.0.0.1:3000', 'num_requests': 1}]) as api, \
                patch.object(satellite, 'application_connections', return_value=0) as connections, \
                patch.object(satellite.time, 'time', return_value=10) as clock:
            self.assertFalse(flow.drained(target))
            api.return_value[0]['num_requests'] = 0
            connections.return_value = 1
            self.assertFalse(flow.drained(target))
            connections.return_value = 0
            self.assertFalse(flow.drained(target))
            clock.return_value = 13
            self.assertTrue(flow.drained(target))

    def test_satellite_shutdown_signals_once_and_never_force_kills(self):
        flow = object.__new__(satellite.SatelliteRollout)
        flow.state = {'started_at': 1}
        flow.save = lambda **values: flow.state.update(values)
        item = self.runtime()
        flow.item = lambda _: item
        flow.drained = lambda _: True
        target = {'id': 'old-id', 'name': 'old'}
        with patch.object(satellite, 'command', return_value='') as command:
            self.assertFalse(flow.terminate(target))
            self.assertFalse(flow.terminate(target))
            self.assertEqual(command.call_args_list, [unittest.mock.call('docker', 'kill', '--signal=TERM', 'old')])
            item['State']['Running'] = False
            self.assertTrue(flow.terminate(target))
            self.assertFalse(any('stop' in call.args or '--signal=KILL' in call.args for call in command.call_args_list))

    def test_satellite_stop_rejects_financial_failures_even_after_clean_exit(self):
        flow = object.__new__(satellite.SatelliteRollout)
        flow.state = {'phase': 'drain', 'started_at': 1}
        item = self.runtime()
        item['State']['Running'] = False
        flow.item = lambda _: item
        target = {'id': 'old-id', 'name': 'old'}
        for failure in DRAIN_FAILURE_LOGS:
            with self.subTest(failure=failure), \
                    patch.object(satellite, 'command', return_value=f'[SYS] {failure}\nbatch update finished\nserver exited') as command, \
                    patch.object(flow, 'save') as save:
                for _ in range(2):
                    with self.assertRaisesRegex(RuntimeError, 'application_writes_not_drained'):
                        flow.terminate(target)
                self.assertEqual(command.call_args_list, [unittest.mock.call(
                    'docker', 'logs', '--since', '1', 'old', stderr=True)] * 2)
                save.assert_not_called()
                self.assertEqual(flow.state['phase'], 'drain')

    def test_satellite_stop_accepts_committed_finances_with_projection_warnings(self):
        flow = object.__new__(satellite.SatelliteRollout)
        flow.state = {'started_at': 1}
        item = self.runtime()
        item['State']['Running'] = False
        flow.item = lambda _: item
        with patch.object(satellite, 'command', return_value=DURABLE_PROJECTION_LOGS) as command:
            self.assertTrue(flow.terminate({'id': 'old-id', 'name': 'old'}))
        self.assertEqual(command.call_args_list, [
            unittest.mock.call('docker', 'logs', '--since', '1', 'old', stderr=True),
            unittest.mock.call('docker', 'update', '--restart=no', 'old'),
        ])

    def test_satellite_legacy_bootstrap_does_not_touch_busy_ingress(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            config = root / 'Caddyfile'
            config.write_bytes(b'original')
            (root / 'Caddyfile.before').write_bytes(b'original')
            flow = object.__new__(satellite.SatelliteRollout)
            flow.state = {'phase': 'prepared', 'bootstrap': True, 'old': {}, 'new': {}}
            flow.private, flow.guard = root, lambda: None
            flow.drained = lambda _: False
            with patch.object(satellite, 'CONFIG', config), patch.object(satellite, 'load_caddy') as load:
                self.assertFalse(flow.advance())
                self.assertEqual(flow.state['phase'], 'prepared')
                load.assert_not_called()

    def test_satellite_rejects_a_journal_superseded_by_a_later_release(self):
        with tempfile.TemporaryDirectory() as directory:
            registry = Path(directory) / 'active.json'
            registry.write_text(json.dumps({'id': 'later-green'}))
            flow = object.__new__(satellite.SatelliteRollout)
            flow.args = argparse.Namespace(commit='commit', image='image', version='version')
            flow.state = {'commit': 'commit', 'image': 'image', 'bootstrap': True, 'caddy_id': 'caddy',
                          'old': {'id': 'legacy'}, 'new': {'id': 'first-blue', 'image_id': 'image', 'version': 'version'}}
            with patch.object(satellite, 'REGISTRY', registry), patch.object(satellite, 'inspect',
                    side_effect=lambda name, **_: {'Id': 'image' if name == 'image' else 'caddy'}):
                with self.assertRaisesRegex(RuntimeError, 'superseded_release_journal'):
                    flow.guard()

    def test_satellite_legacy_rollback_refuses_another_running_sync_worker(self):
        flow = object.__new__(satellite.SatelliteRollout)
        flow.state = {'phase': 'complete', 'bootstrap': True, 'old': {'id': 'legacy'}, 'new': {'id': 'blue'}}
        flow.guard = lambda: None
        flow.guard_trace_spool_rollback = lambda: None
        with patch.object(satellite, 'command', return_value='unexpected-green') as command, \
                patch.object(satellite, 'inspect', return_value={'Id': 'unexpected-green'}), \
                patch.object(satellite, 'load_caddy') as load:
            with self.assertRaisesRegex(RuntimeError, 'another_satellite_worker_is_running'):
                flow.rollback()
            self.assertEqual(len(command.call_args_list), 1)
            load.assert_not_called()


class HomeFrontendOperationsTests(unittest.TestCase):
    def test_ready_preserves_exact_existing_mount_and_rejects_drift(self):
        mount = {'Type': 'bind', 'Source': str(frontend.SOCKET_DIR),
                 'Destination': frontend.CONTAINER_SOCKET_DIR, 'Mode': 'ro',
                 'RW': False, 'Propagation': 'rprivate'}
        for existed in (False, True):
            for name in (release.APP, release.BRIDGE):
                for drift in ('none', 'bound-new', 'duplicate', 'writable'):
                    with self.subTest(existed=existed, name=name, drift=drift), tempfile.TemporaryDirectory() as directory:
                        root = Path(directory)
                        dist = root / 'candidate/web/dist'
                        dist.mkdir(parents=True)
                        index = b'<html>same frontend</html>'
                        (dist / 'index.html').write_bytes(index)
                        old = app('old', 'old-id')
                        old['Config']['Env'] = ['NODE_NAME=fixture']
                        if existed:
                            old['Config']['Env'] += [key + '=' + value for key, value in frontend.ENVIRONMENT.items()]
                            old['HostConfig']['Binds'].append(frontend.BIND)
                            old['Mounts'].append(copy.deepcopy(mount))
                        current = copy.deepcopy(old)
                        current.update(Image='new', Id='new-id')
                        values = release.environment(current['Config']['Env'])
                        values.update(frontend.ENVIRONMENT, AUTH_CACHE_LEGACY_FENCE_KEYS='true')
                        if not existed:
                            current['HostConfig']['Binds'].append(frontend.BIND)
                            current['Mounts'].append(copy.deepcopy(mount))
                        if name == release.BRIDGE:
                            values.update(NODE_TYPE='slave', NODE_NAME='fixture-bridge',
                                          DASHBOARD_CONFIG_READ_ONLY='true', DASHBOARD_OBSERVATIONS_ENABLED='false')
                            current['HostConfig']['PortBindings'] = {}
                        current['Config']['Env'] = values
                        current['State']['Health'] = {'Status': 'healthy'}
                        current['NetworkSettings']['Networks'][release.NETWORK]['IPAddress'] = '127.0.0.1'
                        if drift == 'duplicate':
                            current['Mounts'].append(copy.deepcopy(mount))
                        if drift == 'writable':
                            current['Mounts'][-1]['RW'] = True
                        flow = release.Rollout.__new__(release.Rollout)
                        flow.old = old
                        flow.args = argparse.Namespace(release=root / 'release/release.json')
                        flow.state = {'old_version': 'old'}
                        flow.release = {'image_id': 'new', 'version': 'new', 'entry_assets': {},
                                        'index_sha256': hashlib.sha256(index).hexdigest(),
                                        'frontend_operations': {'verified': True}}
                        served = flow.release
                        if drift == 'bound-new':
                            new_dist = root / 'verified-static'
                            new_dist.mkdir()
                            index = b'<html>independently released frontend</html>'
                            (new_dist / 'index.html').write_bytes(index)
                            (root / 'source-manifest.json').write_text('{}')
                            flow.release['frontend_binding'] = {'verified': True}
                            served = dict(flow.release, dist=str(new_dist), index_sha256=hashlib.sha256(index).hexdigest())
                        response = unittest.mock.MagicMock()
                        response.__enter__.return_value = response
                        response.status = 200
                        response.headers = {'X-Accel-Redirect': '/__component_web/usage-logs'}
                        response.read.return_value = b''
                        opener = unittest.mock.Mock()
                        opener.open.return_value = response
                        with patch.object(frontend, 'validate', return_value=mount), \
                             patch.object(release, 'verify_frontend_binding', return_value=served), \
                             patch.object(release, 'inspect', return_value=current), \
                             patch.object(release, 'fetch', side_effect=lambda _item, path:
                                          b'{"success":true,"data":{"version":"new"}}' if path == '/api/status' else index), \
                             patch.object(release.urllib.request, 'build_opener', return_value=opener):
                            if drift in ('none', 'bound-new'):
                                flow.ready(name)
                            else:
                                with self.assertRaisesRegex(RuntimeError, 'application_configuration_changed'):
                                    flow.ready(name)

    def test_prepare_preserves_or_rejects_existing_attachment(self):
        cases = ('absent', 'exact', 'wrong_socket', 'wrong_accel', 'missing_env',
                 'missing_mount', 'writable_mount', 'duplicate_mount', 'foreign_mount')
        for case in cases:
            with self.subTest(case=case), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                values = {'NODE_NAME': 'fixture'}
                mounts = ['/data/fixture:/data']
                if case != 'absent':
                    values.update(frontend.ENVIRONMENT)
                    mounts.append(frontend.BIND)
                if case == 'wrong_socket':
                    values['OPERATIONS_SOCKET'] = '/run/other/socket'
                if case == 'wrong_accel':
                    values['WEB_ACCEL_REDIRECT'] = 'false'
                if case == 'missing_env':
                    del values['OPERATIONS_SOCKET']
                if case == 'missing_mount':
                    mounts.remove(frontend.BIND)
                if case == 'writable_mount':
                    mounts[-1] = frontend.BIND.removesuffix(':ro') + ':rw'
                if case == 'duplicate_mount':
                    mounts.append(frontend.BIND)
                if case == 'foreign_mount':
                    mounts[-1] = '/another:' + frontend.CONTAINER_SOCKET_DIR + ':ro'
                original = {'services': {'new-api': {'image': 'old', 'environment': values,
                                                    'volumes': mounts}}}
                old = {'Config': {'Env': [key + '=' + value for key, value in values.items()]}}
                receipt = {'image': 'new', 'frontend_operations': {'verified': True}}
                compose, env, template = (root / name for name in ('compose', 'env', 'template'))
                compose.write_bytes(release.json_bytes(original))
                env.write_bytes(b'UNCHANGED=fixture\n')
                template.write_bytes(b'unchanged edge')
                args = argparse.Namespace(state=root / 'state.json', release=root / 'release.json',
                                          backup=root / 'backup.json', trusted_https_proxy=None,
                                          allow_http_sub2api_management=False)
                with patch.object(release, 'preflight', return_value=(receipt, compose.read_bytes(), old, {})), \
                     patch.object(release, 'COMPOSE', compose), patch.object(release, 'ENV', env), \
                     patch.object(release, 'EDGE_TEMPLATE', template), patch.object(release, 'command', return_value=''):
                    if case not in ('absent', 'exact'):
                        with self.assertRaisesRegex(RuntimeError, 'frontend_operations_existing_configuration_mismatch'):
                            release.initialize(args)
                        self.assertFalse(args.state.exists())
                    else:
                        release.initialize(args)
                        for filename, service in (('compose.final', 'new-api'), ('compose.bridge', 'new-api-bridge')):
                            saved = release.read_json(args.state.with_suffix('.private') / filename)['services'][service]
                            self.assertEqual(saved['volumes'], ['/data/fixture:/data', frontend.BIND])
                            for key, value in frontend.ENVIRONMENT.items():
                                self.assertEqual(saved['environment'][key], value)
                self.assertEqual(release.read_json(compose), original)
                self.assertEqual(env.read_bytes(), b'UNCHANGED=fixture\n')
                self.assertEqual(template.read_bytes(), b'unchanged edge')

    def test_frontend_handoff_preserves_canary_and_stages_rebound_receipt(self):
        import canary_switch
        base = b'http { upstream gateway { server new-api-ran-app:3000 resolve; }\nserver { listen 8079; location / { proxy_pass http://gateway; } }\nserver { listen 18079 ssl; location / { proxy_pass http://gateway; } }\n# newapi-canary bypass begin\nserver { location / { return 404; } }\n# newapi-canary bypass end\n}\n'
        zero = base.replace(b'http {', b'http {\n# newapi-canary globals begin\nmap x y { default home; }\n# newapi-canary globals end\n')
        one = zero.replace(b'default home;', b'default sampled;')
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            receipt = root / 'old'
            receipt.mkdir()
            config = root / 'active.conf'
            config.write_bytes(zero)
            metadata = config.stat()
            prepared = {'schema': 1, 'origin': canary_switch.ORIGIN, 'config': str(config), 'edge_id': 'edge',
                        'config_identity': {'device': metadata.st_dev, 'inode': metadata.st_ino},
                        'zero_sha256': hashlib.sha256(zero).hexdigest(), 'one_sha256': hashlib.sha256(one).hexdigest()}
            (receipt / 'prepared.json').write_text(json.dumps(prepared))
            (receipt / 'state.json').write_text(json.dumps({'phase': 'active', 'percent': 0}))
            (receipt / 'zero.conf').write_bytes(zero)
            (receipt / 'one.conf').write_bytes(one)
            destination = root / 'next'
            frontend.prepare_canary(receipt, destination)
            self.assertEqual(config.read_bytes(), zero)
            self.assertEqual((receipt / 'one.conf').read_bytes(), one)
            loaded = canary_switch.load_prepared(argparse.Namespace(receipt=destination,
                         prepared_sha256=release.digest(destination / 'prepared.json')))
            self.assertEqual(loaded['previous_receipt'], str(receipt))
            rendered = (destination / 'zero.conf').read_bytes()
            self.assertEqual(rendered.count(b'internal;'), 2)
            self.assertEqual(rendered.replace(frontend.UPSTREAM.encode(), b'').replace(frontend.LOCATION.encode(), b''), zero)
            config.write_bytes(rendered)
            (destination / 'state.json').write_text(json.dumps({'phase': 'active', 'percent': 0}))
            binding = frontend.canary_binding(destination, config, 'edge')
            config.write_bytes(rendered.replace(b'new-api-ran-app:3000', b'new-api-ran-bridge:3000'))
            self.assertEqual(frontend.canary_binding(destination, config, 'edge'), binding)
            config.write_bytes(rendered + b'# external edit')
            with self.assertRaisesRegex(RuntimeError, 'canary_zero_policy_changed'):
                frontend.canary_binding(destination, config, 'edge')
            config.write_bytes(rendered)
            (destination / 'state.json').write_text(json.dumps({'phase': 'active', 'percent': 1}))
            with self.assertRaisesRegex(RuntimeError, 'canary_must_be_paused'):
                frontend.canary_binding(destination, config, 'edge')
            active = (destination / 'one.conf').read_bytes()
            config.write_bytes(active)
            active_state = {'phase': 'active', 'percent': 1, 'watcher': {'pid': 123},
                            'config_sha256': hashlib.sha256(active).hexdigest()}
            (destination / 'state.json').write_text(json.dumps(active_state))
            self.assertEqual(frontend.canary_binding(destination, config, 'edge', allow_active=True), binding)
            with self.assertRaisesRegex(RuntimeError, 'canary_must_be_paused'):
                frontend.canary_binding(destination, config, 'edge')
            active_state['config_sha256'] = 'changed'
            (destination / 'state.json').write_text(json.dumps(active_state))
            with self.assertRaisesRegex(RuntimeError, 'canary_state_changed'):
                frontend.canary_binding(destination, config, 'edge', allow_active=True)
            with self.assertRaisesRegex(RuntimeError, 'home_frontend_already_configured'):
                frontend.render_edge(rendered)

    def test_active_canary_preview_cannot_apply_or_resume_an_existing_journal(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            journal = root / 'state.json'
            argv = ['--release', str(root / 'release.json'), '--backup', str(root / 'backup.json'),
                    '--state', str(journal), '--canary-receipt', str(root / 'canary'), '--active-canary-preflight']
            with patch.object(release, 'preflight') as preflight, patch('builtins.print') as output:
                self.assertEqual(release.main([*argv, '--apply']), 1)
                self.assertEqual(json.loads(output.call_args.args[0])['error_code'],
                                 'active_canary_preflight_requires_new_readonly_operation')
                journal.write_text('{}')
                self.assertEqual(release.main(argv), 1)
                preflight.assert_not_called()

    def test_home_frontend_version_is_bound_to_immutable_web_tree(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            work = root / 'release'
            work.mkdir()
            receipt = {'commit': 'a' * 40, 'frontend_operations': {'web_version': 'ran-web-bbbbbbbbb'}}
            (work / 'release.json').write_text(json.dumps(receipt))
            manifests = [{'web_tree': tree} for tree in (None, 'not-a-tree', 'c' * 40)]
            manifests += [{'web_tree': 'b' * 40, 'frontend_tree': tree}
                          for tree in (None, 'not-a-tree', 'b' * 40, 'c' * 64)]
            for manifest in manifests:
                (root / 'source-manifest.json').write_text(json.dumps(manifest))
                with self.subTest(manifest=manifest), self.assertRaisesRegex(RuntimeError, 'frontend_web_tree_mismatch'):
                    release.verify_release(work / 'release.json')

    def test_frontend_attachment_checks_actual_isolation_registered_version_and_fixed_paths(self):
        import stat
        with tempfile.TemporaryDirectory() as temporary:
            config = Path(temporary) / 'web.conf'
            config.write_bytes(b'tested web config')
            attachment = {'container_name': frontend.CONTAINER, 'image_id': 'sha256:' + 'a' * 64,
                          'web_version': 'ran-web-ccccccccc',
                          'web_root': '/var/lib/new-api-ran-web', 'socket_dir': '/var/lib/new-api-ran-operations/run',
                          'web_config_sha256': release.digest(config), 'artifact_digest': 'b' * 64}
            receipt = {'version': 'next', 'frontend_operations': attachment}
            web = {'Image': attachment['image_id'], 'State': {'Running': True},
                   'HostConfig': {'PortBindings': {}, 'ReadonlyRootfs': True, 'CapDrop': ['ALL'],
                                  'SecurityOpt': ['no-new-privileges:true']},
                   'NetworkSettings': {'Networks': {'new-api-ran': {}}},
                   'Mounts': [{'Type': 'bind', 'Source': str(frontend.WEB_ROOT), 'Destination': '/srv', 'RW': False},
                              {'Type': 'bind', 'Source': str(config), 'Destination': '/etc/nginx/nginx.conf', 'RW': False}]}
            target = {'target_id': 'home-web', 'node_name': 'ran-110', 'component': 'web',
                      'current_version': 'ran-web-ccccccccc', 'active_instance': 'ran-web-ccccccccc:' + 'b' * 64,
                      'capabilities': ['publish', 'rollback']}
            def metadata(path):
                return argparse.Namespace(st_uid=0, st_mode=(stat.S_IFREG | 0o644) if path == config else (stat.S_IFDIR | 0o755))
            with patch.object(Path, 'lstat', metadata), patch.object(frontend, 'targets', return_value=[target]):
                mount = frontend.validate(receipt, lambda _: web)
                self.assertFalse(mount['RW'])
                self.assertEqual(mount['Destination'], '/run/new-api-operations')
                for field, value in [('web_root', '/arbitrary'), ('socket_dir', '/var/run'), ('container_name', 'another'),
                                     ('web_root', '/data/new-api-ran-web'), ('socket_dir', '/data/new-api-ran-operations/run')]:
                    with self.subTest(field=field), self.assertRaisesRegex(RuntimeError, 'invalid_frontend_operations_receipt'):
                        frontend.validate({'version': 'next', 'frontend_operations': attachment | {field: value}}, lambda _: web)
                web['Mounts'].append({'Type': 'bind', 'Source': '/var/run/docker.sock', 'Destination': '/docker.sock', 'RW': False})
                with self.assertRaisesRegex(RuntimeError, 'frontend_operations_mounts_changed'):
                    frontend.validate(receipt, lambda _: web)
                web['Mounts'].pop()
                target['current_version'] = 'previous'
                with self.assertRaisesRegex(RuntimeError, 'frontend_operations_release_unavailable'):
                    frontend.validate(receipt, lambda _: web)
            self.assertIsNone(frontend.validate({}, lambda _: web))


if __name__ == '__main__':
    unittest.main()
