"""Cross-network rollout authorization and rollback contracts; no production access."""
import argparse
import copy
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import edge_switch as edge
import rolling_release as release
from test_rolling_release import app


class NetworkMigration(unittest.TestCase):
    def test_generated_compose_readiness_and_original_rollback_configuration(self):
        for current in (release.NETWORK, release.APPLICATION_NETWORK):
            with self.subTest(current=current), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                old = app('old', 'old-id')
                old['NetworkSettings']['Networks'] = {current: {}}
                old['HostConfig']['NetworkMode'] = current
                old['State']['Health'] = {'Status': 'healthy'}
                old_proxy = '172.17.7.14/32' if current == release.NETWORK else '172.17.8.14/32'
                old['Config']['Env'] += ['NODE_NAME=fixture', 'TRUSTED_PROXIES=' + old_proxy,
                                        'SUB2API_TRUSTED_HTTPS_PROXIES=' + old_proxy]
                logical = 'private' if current == release.NETWORK else 'application'
                original = {'name': 'fixture', 'networks': {logical: {'name': current, 'external': True}},
                            'services': {'new-api': {'image': 'old', 'environment': release.environment(old['Config']['Env']),
                                                    'networks': [logical]}}}
                compose, env, template = (root / name for name in ('compose', 'env', 'template'))
                compose.write_bytes(release.json_bytes(original));env.write_bytes(b'unchanged');template.write_bytes(b'unchanged')
                args = argparse.Namespace(state=root / 'journal.json', release=root / 'release/release.json', backup=root / 'backup.json',
                                          application_network=release.APPLICATION_NETWORK, trusted_https_proxy=None,
                                          allow_http_sub2api_management=False, satellite_sync_env=None, observability_env=None)
                index = b'<html>fixture</html>'
                dist = root / 'candidate/web/dist';dist.mkdir(parents=True);(dist / 'index.html').write_bytes(index)
                receipt = {'image': 'new', 'image_id': 'new', 'runtime_base_id': 'old', 'version': 'new',
                           'entry_assets': {}, 'index_sha256': release.hashlib.sha256(index).hexdigest()}
                args.release.parent.mkdir();args.release.write_bytes(release.json_bytes(receipt))
                initial = {'old_version': 'old', 'current_network': current, 'target_network': release.APPLICATION_NETWORK}
                with patch.object(release, 'preflight', return_value=(receipt, compose.read_bytes(), old, initial)), \
                        patch.object(release, 'COMPOSE', compose), patch.object(release, 'ENV', env), \
                        patch.object(release, 'EDGE_TEMPLATE', template), patch.object(release, 'command', return_value=''):
                    state = release.initialize(args)
                flow = release.Rollout(args, state)
                for filename, service, name in [('compose.final', 'new-api', release.APP), ('compose.bridge', 'new-api-bridge', release.BRIDGE)]:
                    doc = release.read_json(flow.private / filename)
                    self.assertEqual(doc['services'][service]['networks'], ['application'])
                    self.assertEqual(doc['networks']['application'], {'name': release.APPLICATION_NETWORK, 'external': True})
                    values = doc['services'][service]['environment']
                    self.assertEqual(values['TRUSTED_PROXIES'], '172.17.8.14/32')
                    self.assertEqual(values['SUB2API_TRUSTED_HTTPS_PROXIES'], '172.17.8.14/32')
                    candidate = copy.deepcopy(old)
                    candidate['Image'] = 'new';candidate['Config']['Env'] = values
                    candidate['NetworkSettings']['Networks'] = {release.APPLICATION_NETWORK: {}}
                    candidate['HostConfig']['NetworkMode'] = release.APPLICATION_NETWORK
                    if name == release.BRIDGE:candidate['HostConfig']['PortBindings'] = {}
                    with patch.object(release, 'inspect', return_value=candidate), \
                            patch.object(release, 'fetch', side_effect=lambda _, path: b'{"success":true,"data":{"version":"new"}}' if path == '/api/status' else index):
                        flow.ready(name)
                with patch.object(release, 'inspect', return_value=old), \
                        patch.object(release, 'fetch', return_value=b'{"success":true,"data":{"version":"old"}}'):
                    flow.ready(release.APP, old=True)
                self.assertEqual(release.read_json(flow.private / 'compose.before'), original)
                self.assertEqual(release.read_json(compose), original)
                self.assertEqual(env.read_bytes(), b'unchanged')

    def fixture(self):
        network = {'Name': release.APPLICATION_NETWORK, 'Id': 'new-network-id', 'Driver': 'bridge',
                   'Internal': False, 'IPAM': {'Config': [{'Subnet': '172.17.8.0/24', 'Gateway': '172.17.8.1'}]},
                   'Labels': {'io.new-api.home.network': 'v2'},
                   'Containers': {str(i): {'Name': name} for i, name in enumerate(release.NETWORK_DEPENDENCIES)}}
        peers = {}
        for name, (suffix, alias) in release.NETWORK_DEPENDENCIES.items():
            peers[name] = {'Id': name + '-id', 'State': {'Running': True, 'StartedAt': 'unchanged'},
                          'NetworkSettings': {'Networks': {}}}
            for net, prefix, priority in ((release.NETWORK, '172.17.7.', 0),
                                          (release.APPLICATION_NETWORK, '172.17.8.', -1)):
                peers[name]['NetworkSettings']['Networks'][net] = {
                    'NetworkID': net + '-id', 'EndpointID': name + net, 'IPAddress': prefix + str(suffix),
                    'Gateway': prefix + '1', 'GwPriority': priority, 'Aliases': [alias] if alias else []}
        return network, peers

    def test_satellite_telemetry_is_pinned_until_its_route_is_retired(self):
        for node, suffix in (('us1', '11'), ('us1b', '9'), ('us2b', '12')):
            with self.subTest(node=node):
                self.check_satellite_telemetry(node, suffix)

    def check_satellite_telemetry(self, node, suffix):
        network, peers = self.fixture()
        name = f'new-api-{node}-metrics-native'
        network['Containers']['visitor-id'] = {'Name': name}
        peers[name] = {'Id': 'visitor-id', 'State': {'Running': True, 'StartedAt': 'unchanged'},
                       'NetworkSettings': {'Networks': {}}}
        links = peers[name]['NetworkSettings']['Networks']
        for net, prefix, priority in ((release.NETWORK, '172.17.7.', 0),
                                      (release.APPLICATION_NETWORK, '172.17.8.', -1)):
            links[net] = {'NetworkID': net, 'EndpointID': name + net, 'IPAddress': prefix + suffix,
                          'Gateway': prefix + '1', 'GwPriority': priority, 'Aliases': [f'new-api-ran-{node}-metrics']}
        with patch.object(release, 'command', side_effect=lambda *args: json.dumps([network])), \
                patch.object(release, 'inspect', side_effect=lambda name: peers[name]):
            binding = release.migration_network_binding(release.APPLICATION_NETWORK, 2)
            self.assertEqual(binding['peers'][name]['id'], 'visitor-id')
            routes = {'DASHBOARD_METRIC_NODES': json.dumps([{'url': f'https://new-api-ran-{node}-metrics:443'}])}
            release.validate_metric_routes(binding, routes)
            links[release.APPLICATION_NETWORK]['Aliases'] = ['new-api-ran-other-metrics']
            with self.assertRaisesRegex(RuntimeError, 'migration_dependency_endpoint_changed'):
                release.migration_network_binding(release.APPLICATION_NETWORK, 2)
            del network['Containers']['visitor-id'], peers[name]
            retired = release.migration_network_binding(release.APPLICATION_NETWORK, 2)
            self.assertNotIn(name, retired['peers'])
            self.assertNotEqual(binding, retired)
            with self.assertRaisesRegex(RuntimeError, 'configured_metrics_visitor_missing'):
                release.validate_metric_routes(retired, routes)
            release.validate_metric_routes(retired, {
                'DASHBOARD_BUSINESS_SOURCE': json.dumps({'nodes': [f'ran-{node}']}),
                'DASHBOARD_METRIC_NODES': json.dumps([{'url': 'https://172.17.8.1:29549'}]),
            })

    def test_exact_dual_attachment_and_resume_identity(self):
        network, peers = self.fixture()
        with patch.object(release, 'command', return_value=json.dumps([network])), \
                patch.object(release, 'inspect', side_effect=lambda name: peers[name]):
            before = release.migration_network_binding(release.APPLICATION_NETWORK, 2)
            self.assertEqual(set(before['peers']), set(peers))
            self.assertEqual(release.migration_network_binding(release.APPLICATION_NETWORK), before)
            peers[release.DB]['NetworkSettings']['Networks'][release.APPLICATION_NETWORK]['EndpointID'] = 'replaced'
            self.assertNotEqual(release.migration_network_binding(release.APPLICATION_NETWORK), before)

    def test_refuse_wrong_address_alias_gateway_priority_and_capacity(self):
        cases = ['subnet', 'label', 'edge-address', 'priority', 'alias', 'missing-old', 'capacity', 'foreign-container']
        for case in cases:
            with self.subTest(case=case):
                network, peers = self.fixture()
                if case == 'subnet': network['IPAM']['Config'][0]['Subnet'] = '172.17.8.0/28'
                if case == 'label': network['Labels'] = {}
                if case == 'edge-address': peers[release.EDGE]['NetworkSettings']['Networks'][release.APPLICATION_NETWORK]['IPAddress'] = '172.17.8.15'
                if case == 'priority': peers[release.DB]['NetworkSettings']['Networks'][release.APPLICATION_NETWORK]['GwPriority'] = 1
                if case == 'alias': peers[release.DB]['NetworkSettings']['Networks'][release.APPLICATION_NETWORK]['Aliases'] = []
                if case == 'missing-old': peers[release.EDGE]['NetworkSettings']['Networks'].pop(release.NETWORK)
                if case == 'capacity': network['Containers'] = {str(i): {} for i in range(252)}
                if case == 'foreign-container': network['Containers']['foreign'] = {'Name': 'unreviewed'}
                with patch.object(release, 'command', return_value=json.dumps([network])), \
                        patch.object(release, 'inspect', side_effect=lambda name: peers[name]), \
                        self.assertRaises(RuntimeError):
                    release.migration_network_binding(release.APPLICATION_NETWORK, 2)

    def test_registered_management_is_protected_without_consuming_a_legacy_address(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            network, peers = self.fixture()
            identity, image = 'management-id', 'sha256:' + 'a' * 64
            management = app(image, identity)
            management.update(Name='/' + release.MANAGEMENT, Image=image)
            management['State'].update(Running=True, StartedAt='management-start', Health={'Status': 'healthy'})
            env = {'APP_COMPONENT': 'management', 'NODE_TYPE': 'slave', 'SESSION_COOKIE_SECURE': 'true',
                   'SESSION_COOKIE_TRUSTED_URL': 'https://ops.fixture.invalid',
                   'OPERATIONS_SOCKET': '/run/new-api-operations/operations.sock'}
            management['Config'].update(Env=env, Cmd=['--log-dir='], Entrypoint=None,
                                        Labels={'io.new-api.operations': 'management'})
            management['HostConfig'].update(PortBindings={}, Privileged=False, CapDrop=['ALL'],
                                            SecurityOpt=['no-new-privileges:true'])
            management['Mounts'] = [
                {'Type': 'bind', 'Source': str(root / 'run'), 'Destination': '/run/new-api-operations', 'RW': False},
                {'Type': 'bind', 'Source': str(root / 'data'), 'Destination': '/data', 'RW': True}]
            management['NetworkSettings']['Networks'] = {release.APPLICATION_NETWORK: {
                'NetworkID': network['Id'], 'IPAddress': '172.17.8.21', 'EndpointID': 'management-endpoint'}}
            document = {'services': {'management': {'container_name': release.MANAGEMENT, 'image': image,
                'networks': ['private'], 'labels': management['Config']['Labels'], 'environment': env}},
                'networks': {'private': {'name': release.APPLICATION_NETWORK, 'external': True}}}
            config = root / 'compose.json'
            config.write_text(json.dumps(document)); config.chmod(0o600)
            network['Containers'][identity] = {'Name': release.MANAGEMENT}
            peers[release.MANAGEMENT] = management

            def inspect(name, image=False):
                return {'Config': {'Entrypoint': None}} if image else peers[name]

            with patch.object(release, 'MANAGEMENT_ROOT', root), \
                    patch.object(release, 'command', return_value=json.dumps([network])), \
                    patch.object(release, 'inspect', side_effect=inspect):
                before = release.migration_network_binding(release.APPLICATION_NETWORK, 2)
                self.assertEqual(before['peers'][release.MANAGEMENT]['image'], image)
                self.assertEqual(set(before['peers'][release.MANAGEMENT]['endpoints']), {release.APPLICATION_NETWORK})
                self.assertEqual(release.migration_network_binding(release.APPLICATION_NETWORK), before)
                # A model release does not update or restart the independent management service.
                management['State']['StartedAt'] = 'restarted'
                self.assertNotEqual(release.migration_network_binding(release.APPLICATION_NETWORK), before)
                management['State']['StartedAt'] = 'management-start'
                management['HostConfig']['Memory'] = 1024
                self.assertNotEqual(release.migration_network_binding(release.APPLICATION_NETWORK), before)
                original = copy.deepcopy(management)
                for reason in ('image', 'label', 'legacy-network', 'network-id', 'socket-rw', 'wrong-socket',
                               'public-port', 'role', 'cookie', 'command', 'entrypoint', 'unhealthy', 'container-id'):
                    with self.subTest(reason=reason):
                        peers[release.MANAGEMENT] = copy.deepcopy(original)
                        value = peers[release.MANAGEMENT]
                        if reason == 'image': value['Image'] = 'sha256:' + 'b' * 64
                        if reason == 'label': value['Config']['Labels'] = {}
                        if reason == 'legacy-network': value['NetworkSettings']['Networks'][release.NETWORK] = {}
                        if reason == 'network-id': value['NetworkSettings']['Networks'][release.APPLICATION_NETWORK]['NetworkID'] = 'other'
                        if reason == 'socket-rw': value['Mounts'][0]['RW'] = True
                        if reason == 'wrong-socket': value['Mounts'][0]['Source'] = '/var/lib/new-api-ran-operations/run'
                        if reason == 'public-port': value['HostConfig']['PortBindings'] = {'3000/tcp': [{'HostPort': '3000'}]}
                        if reason == 'role': value['Config']['Env']['APP_COMPONENT'] = 'all'
                        if reason == 'cookie': value['Config']['Env']['SESSION_COOKIE_SECURE'] = 'false'
                        if reason == 'command': value['Config']['Cmd'] = ['arbitrary']
                        if reason == 'entrypoint': value['Config']['Entrypoint'] = ['arbitrary']
                        if reason == 'unhealthy': value['State']['Health']['Status'] = 'unhealthy'
                        if reason == 'container-id': value['Id'] = 'replacement'
                        with self.assertRaises(RuntimeError):
                            release.migration_network_binding(release.APPLICATION_NETWORK)
                peers[release.MANAGEMENT] = original
                config.chmod(0o644)
                with self.assertRaisesRegex(RuntimeError, 'unsafe_operations_management_configuration'):
                    release.migration_network_binding(release.APPLICATION_NETWORK)
                config.unlink()
                with self.assertRaises(FileNotFoundError):
                    release.migration_network_binding(release.APPLICATION_NETWORK)

    def test_switch_chooses_each_application_network(self):
        for old, new in [(release.NETWORK, release.NETWORK), (release.NETWORK, release.APPLICATION_NETWORK),
                         (release.APPLICATION_NETWORK, release.APPLICATION_NETWORK),
                         (release.APPLICATION_NETWORK, release.NETWORK)]:
            with self.subTest(old=old, new=new), tempfile.TemporaryDirectory() as directory:
                flow = object.__new__(release.Rollout)
                flow.private, flow.state = Path(directory), {'edges': {}, 'target_network': release.APPLICATION_NETWORK}
                flow.save = lambda: None
                calls = []
                flow.edge = lambda *args, **kwargs: calls.append((args, kwargs))
                peers = {'old': {'NetworkSettings': {'Networks': {old: {}}}},
                         'new': {'NetworkSettings': {'Networks': {new: {}}}}}
                with patch.object(release, 'inspect', side_effect=lambda name: peers[name]):
                    flow.switch('migration', 'old', 'new', 'new-version')
                self.assertEqual(calls[0][1]['network'], new)
                self.assertEqual(calls[0][1]['current-network'], old)

    def test_rollback_uses_original_network_from_receipt(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            config = root / 'nginx.conf';config.write_bytes(b'new')
            (root / 'before.conf').write_bytes(b'old')
            state = {'phase': 'switched', 'config': str(config), 'after_sha256': edge.digest(b'new'),
                     'before_sha256': edge.digest(b'old'), 'current': 'oldapp', 'current_id': 'old-id',
                     'candidate_id': 'new-id', 'current_version': 'old', 'network': release.APPLICATION_NETWORK,
                     'current_network': release.NETWORK, 'edge': 'edge', 'host': 'localhost', 'port': 1}
            (root / 'state.json').write_text(json.dumps(state))
            old = {'Id': 'old-id', 'NetworkSettings': {'Networks': {release.NETWORK: {'IPAddress': '172.17.7.4'}}}}
            probes = []
            with patch.object(edge, 'inspect', return_value=old), \
                    patch.object(edge, 'status', side_effect=lambda *args, **kw: probes.append(args) or True), \
                    patch.object(edge, 'validate'), patch.object(edge, 'workers', side_effect=[{1}, {2}]), \
                    patch.object(edge, 'command'), patch.object(edge, 'report_component_state', return_value='unsupported'):
                result = edge.follow_up(argparse.Namespace(receipt=root, config=config, action='rollback', timeout=1))
            self.assertEqual(result['phase'], 'rolled_back')
            self.assertEqual(probes[0][0], '172.17.7.4')
            self.assertEqual(config.read_bytes(), b'old')


if __name__ == '__main__':
    unittest.main()
