import copy
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

SPEC = importlib.util.spec_from_file_location('container_resources', Path(__file__).parents[1] / 'container_resources.py')
collector = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(collector)


def container(identity='a', name='new-api-us2-blue-4aa3f4353-12345678', running=True):
    return {'Id': identity * 64, 'Name': '/' + name, 'Image': 'sha256:' + 'f' * 64,
            'State': {'Running': running, 'Pid': 123, 'StartedAt': '2026-12-07T00:00:00Z'},
            'Config': {'Labels': {'io.new-api.satellite-rollout': '/data/new-api-us2/rollout/release/state.json'}}}


RULE = {'service': 'gateway', 'name_pattern': r'new-api-us2-(blue|green)-[a-f0-9]{9}-[a-f0-9]{8}',
        'rollout_label': 'io.new-api.satellite-rollout', 'rollout_root': '/data/new-api-us2/rollout', 'max_count': 4}
SAMPLE = {'usage_usec': 1000000, 'monotonic': 10, 'memory_current_bytes': 100, 'memory_working_set_bytes': 70,
          'cgroup_identity': [1, 2]}


class ContainerResourceTests(unittest.TestCase):
    def test_us2b_accepts_versioned_and_legacy_slots_during_rollout(self):
        root = Path(__file__).parents[1]
        rules = json.loads((root / 'container-resources-us2b.json').read_text())['services']
        gateway = next(rule for rule in rules if rule['service'] == 'gateway')
        old = container('a', 'new-api-us2b-green-4aa3f4353-12345678')
        new = container('b', 'new-api-us2b-blue-v1.0.13-066e3388')
        for item in (new, old):
            item['Config']['Labels'] = {'io.new-api.deployment': 'us2b'}
        preview = copy.deepcopy(new)
        preview['Name'] = '/new-api-us2b-blue-v1.0.13-preview-12345678'
        foreign = copy.deepcopy(old)
        foreign['Config']['Labels'] = {'io.new-api.deployment': 'us2'}
        selected = collector.select_containers([old, new, preview, foreign], [gateway])
        self.assertEqual([item['id'] for item in selected], [old['Id'], new['Id']])
        old['State']['Running'] = False
        self.assertEqual(collector.select_containers([old, new], [gateway])[0]['id'], new['Id'])
        rotated = container('c', 'new-api-us2b-blue-v1.0.66-r25')
        rotated['Config']['Labels'] = new['Config']['Labels'].copy()
        self.assertEqual(collector.select_containers([rotated], [gateway])[0]['id'], rotated['Id'])
        new['Name'] = '/new-api-us2b-green-v1.0.78-0f5e3641'
        self.assertEqual({row['id'] for row in collector.select_containers([rotated, new, preview, foreign], [gateway])},
                         {rotated['Id'], new['Id']})
        rotated['Name'] += '-preview'
        with self.assertRaises(ValueError):
            collector.select_containers([old, preview, foreign, rotated], [gateway])

    def test_active_home_scope_after_management_la_and_split_retirement(self):
        root = Path(__file__).parents[1]
        rules = json.loads((root / 'container-resources-110.json').read_text())['services']
        inventory = json.loads((Path(__file__).parent / 'home_inventory_20261211.json').read_text())
        retired = {'new-api-operations-management', 'new-api-la-metrics-prometheus',
                   'new-api-us2-receiver-sync', 'new-api-us2-receiver-trace',
                   'new-api-receiver120-edge-1', 'new-api-receiver120-sync-1', 'new-api-receiver120-trace-1'}
        for item in inventory:
            if item['Name'].removeprefix('/') in retired:
                item['State']['Running'] = False
        primary = next(i for i in inventory if i['Name'] == '/new-api-ran-app')
        labels = primary['Config']['Labels']
        self.assertEqual(labels['com.docker.compose.project'], 'new-api-ran')
        self.assertEqual(labels['com.docker.compose.service'], 'new-api')
        labels.update({'org.opencontainers.image.source': 'https://github.com/AyasukaRan/rApi',
                       'io.new-api.dashboard-stream-drain': 'sigusr2-v1',
                       'io.new-api.satellite-sync-lock': 'postgres-v1',
                       'io.new-api.rollout': '/data/new-api-ran-backups/rapi-v1.0.16.json'})
        edge = next(i for i in inventory if i['Name'] == '/new-api-ran-edge110')
        guard = container('a', 'new-api-metrics-receiver-guard')
        guard['Image'] = edge['Image']
        archive = container('b', 'rapi-trace-store')
        archive['Config']['Labels'] = {'rapi.role': 'trace-archive'}
        receive = container('c', 'ran-trace-receive')
        importer = container('d', 'ran-trace-import')
        for item in (receive, importer):
            item['Config']['Labels'] = {'com.docker.compose.project': 'new-api-us2b-receiver'}
        inventory.extend([guard, archive, receive, importer])
        expected = {i['Name'][1:] for i in inventory if i['State']['Running']} - {'unrelated-web'}
        self.assertEqual({i['container'] for i in collector.select_containers(inventory, rules)}, expected)
        bridge = container('e', 'new-api-ran-bridge')
        bridge['Config']['Labels'] = {**labels, 'com.docker.compose.project': 'new-api-ran-bridge-aaa123456',
                                      'com.docker.compose.service': 'new-api-bridge',
                                      'io.new-api.rollout': '/data/new-api-ran-backups/rapi-v1.0.19.json'}
        inventory.append(bridge)
        self.assertEqual({i['container'] for i in collector.select_containers(inventory, rules)},
                         expected | {'new-api-ran-bridge'})
        primary['State']['Running'] = False
        self.assertEqual({i['container'] for i in collector.select_containers(inventory, rules)},
                         (expected - {'new-api-ran-app'}) | {'new-api-ran-bridge'})
        archive['State']['Running'] = False
        with self.assertRaises(ValueError):
            collector.select_containers(inventory, rules)
        archive['State']['Running'] = True
        bridge['Config']['Labels']['io.new-api.rollout'] = '/data/foreign/state.json'
        with self.assertRaises(ValueError):
            collector.select_containers(inventory, rules)

    def test_home_scope_covers_all_project_components_and_keeps_complete_samples(self):
        root = Path(__file__).parents[1]
        config = json.loads((root / 'container-resources-home.json').read_text())
        inventory = json.loads((Path(__file__).parent / 'home_inventory_20261211.json').read_text())
        selected = collector.select_containers(inventory, config['services'])
        names = {item['container'] for item in selected}
        visitors = {
            'new-api-native-metrics-frp', 'new-api-la-metrics-prometheus',
            'new-api-us2b-metrics-native', 'new-api-us2b-metrics-prometheus',
        }
        self.assertEqual(len(selected), 28)
        expected_names = {item['Name'].removeprefix('/') for item in inventory} - {'unrelated-web'}
        self.assertEqual(names, expected_names)
        self.assertTrue(visitors.issubset(names))
        self.assertFalse({'new-api-ran-metrics-tunnel', 'new-api-node-network-tunnel'} & names)
        samples = {item['id']: SAMPLE for item in selected}
        first, state = collector.render_sample(selected, samples, {}, 10, 100, 'boot')
        self.assertIn('new_api_container_expected_count 28\n', first)
        self.assertIn('new_api_container_observed_count 28\n', first)
        self.assertEqual(first.count('new_api_container_memory_working_set_bytes{'), 28)
        self.assertNotIn('new_api_container_cpu_cores{', first)
        samples = {item['id']: {**SAMPLE, 'monotonic': 20, 'usage_usec': 6000000} for item in selected}
        second, _ = collector.render_sample(selected, samples, state, 20, 110, 'boot')
        self.assertEqual(second.count('new_api_container_cpu_cores{'), 28)
        self.assertEqual(sum(line.startswith('new_api_container_cpu_ready{') and line.endswith(' 1')
                             for line in second.splitlines()), 28)
        by_name = {item['container']: item for item in selected}
        rules = {item['service']: item for item in config['services']}
        for name in sorted(names):
            modes = ('missing', 'wrong_identity', 'duplicate') if name in visitors else ('missing', 'wrong_identity')
            for failure in modes:
                with self.subTest(component=name, failure=failure), tempfile.TemporaryDirectory() as directory:
                    broken = copy.deepcopy(inventory)
                    item = next(item for item in broken if item['Name'] == '/' + name)
                    rule = rules[by_name[name]['service']]
                    if failure == 'missing':
                        broken.remove(item)
                    elif failure == 'duplicate':
                        duplicate = copy.deepcopy(item)
                        duplicate['Id'] = 'f' * 64
                        broken.append(duplicate)
                    elif rule.get('labels'):
                        key = next(iter(rule['labels']))
                        item['Config']['Labels'][key] = 'foreign-project'
                    else:
                        item['Image'] = 'sha256:' + 'f' * 64
                    with self.assertRaises(ValueError):
                        collector.select_containers(broken, config['services'])
                    directory = Path(directory)
                    state_path, output = directory / 'state.json', directory / 'resources.prom'
                    state_path.write_text('{}\n')
                    output.write_text(second)
                    self.assertFalse(collector.collect(config, state_path, output, lambda: broken, lambda _: SAMPLE))
                    self.assertIn('new_api_container_collection_success 0\n', output.read_text())
                    self.assertNotIn('new_api_container_present{', output.read_text())
                    self.assertNotIn('new_api_container_cpu_cores{', output.read_text())
                    self.assertEqual(state_path.read_text(), '{}\n')

    def test_scope_includes_running_drain_and_excludes_preview_or_foreign_identity(self):
        app = container()
        drain = container('b', 'new-api-us2-green-4aa3f4353-12345678')
        preview = container('c', 'new-api-us2-preview')
        stopped = container('d', running=False)
        wrong = container('e')
        wrong['Config']['Labels']['io.new-api.satellite-rollout'] = '/data/foreign/state.json'
        selected = collector.select_containers([app, drain, preview, stopped, wrong], [RULE])
        self.assertEqual([item['id'] for item in selected], ['a' * 64, 'b' * 64])
        with self.assertRaises(ValueError):
            collector.select_containers([preview, wrong], [RULE])

    def test_compose_and_legacy_image_identities_are_required(self):
        item = container(name='new-api-ran-postgres')
        rule = {'service': 'postgres', 'name_pattern': 'new-api-ran-postgres',
                'labels': {'com.docker.compose.project': 'new-api-ran', 'com.docker.compose.service': 'postgres'}}
        with self.assertRaises(ValueError):
            collector.select_containers([item], [rule])
        item['Config']['Labels'].update(rule['labels'])
        self.assertEqual(len(collector.select_containers([item], [rule])), 1)
        rule['image_id'] = 'sha256:' + 'e' * 64
        with self.assertRaises(ValueError):
            collector.select_containers([item], [rule])

    def test_cpu_requires_two_real_samples_and_preserves_true_zero(self):
        items = collector.select_containers([container()], [RULE])
        samples = {'a' * 64: SAMPLE}
        text, state = collector.render_sample(items, samples, {}, 10, 100, 'boot')
        self.assertIn('new_api_container_cpu_ready{', text)
        self.assertNotIn('new_api_container_cpu_cores{', text)
        # Re-reading the published file does not advance state or create a CPU observation.
        duplicate, _ = collector.render_sample(items, samples, state, 10, 100, 'boot')
        self.assertNotIn('new_api_container_cpu_cores{', duplicate)
        samples = {'a' * 64: {**SAMPLE, 'monotonic': 20}}
        text, _ = collector.render_sample(items, samples, state, 20, 110, 'boot')
        self.assertRegex(text, r'new_api_container_cpu_cores\{[^\n]+\} 0\n')
        changed = {'a' * 64: {**SAMPLE, 'monotonic': 20, 'usage_usec': 6000000}}
        # Slow inventory completion cannot change a container's actual sample interval.
        text, _ = collector.render_sample(items, changed, state, 27, 117, 'boot')
        self.assertRegex(text, r'new_api_container_cpu_cores\{[^\n]+\} 0.5\n')
        for now, boot, value in ((45, 'boot', changed), (20, 'reboot', changed),
                                  (20, 'boot', {'a' * 64: {**SAMPLE, 'usage_usec': 0}}),
                                  (20, 'boot', {'a' * 64: {**SAMPLE, 'cgroup_identity': [1, 3]}})):
            with self.subTest(now=now, boot=boot, value=value):
                value = {key: {**sample, 'monotonic': now} for key, sample in value.items()}
                text, _ = collector.render_sample(items, value, state, now, 110, boot)
                self.assertNotIn('new_api_container_cpu_cores{', text)

    def test_stopped_container_is_absent_and_new_container_cpu_is_unknown(self):
        first = collector.select_containers([container()], [RULE])
        _, state = collector.render_sample(first, {'a' * 64: SAMPLE}, {}, 10, 100, 'boot')
        second = collector.select_containers([container(running=False), container('b')], [RULE])
        text, next_state = collector.render_sample(second, {'b' * 64: SAMPLE}, state, 20, 110, 'boot')
        self.assertNotIn('a' * 64, text)
        self.assertNotIn('new_api_container_cpu_cores{', text)
        self.assertEqual(set(next_state['containers']), {'b' * 64})

    def test_cgroup_identity_and_working_set(self):
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            proc, groups = root / 'proc', root / 'cgroup'
            (proc / '123').mkdir(parents=True)
            item = collector.select_containers([container()], [RULE])[0]
            scope = '/system.slice/docker-' + item['id'] + '.scope'
            directory = groups / scope.lstrip('/')
            directory.mkdir(parents=True)
            (proc / '123/cgroup').write_text('0::' + scope + '\n')
            (directory / 'cpu.stat').write_text('usage_usec 123456\nuser_usec 123000\n')
            (directory / 'memory.current').write_text('100\n')
            (directory / 'memory.stat').write_text('anon 60\ninactive_file 30\n')
            result = collector.read_cgroup(item, proc, groups)
            self.assertEqual(result['memory_working_set_bytes'], 70)
            (directory / 'memory.stat').write_text('inactive_file 150\n')
            self.assertEqual(collector.read_cgroup(item, proc, groups)['memory_working_set_bytes'], 0)
            (proc / '123/cgroup').write_text('0::/unrelated.scope\n')
            with self.assertRaises(ValueError):
                collector.read_cgroup(item, proc, groups)

    def test_incomplete_changed_or_unreadable_inventory_never_publishes_partial_sum(self):
        for mode in ('permission', 'restart', 'missing', 'corrupt_state'):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as root:
                root = Path(root)
                state, output = root / 'state.json', root / 'resources.prom'
                original = 'invalid json\n' if mode == 'corrupt_state' else '{}\n'
                state.write_text(original)
                output.write_text('new_api_container_collection_success 1\nold_value 100\n')
                first = container()
                later = copy.deepcopy(first)
                if mode == 'restart':
                    later['State']['StartedAt'] = '2026-12-07T00:00:01Z'
                snapshots = iter([[first], [] if mode == 'missing' else [later]])

                def read(_):
                    if mode == 'permission':
                        raise PermissionError('unreadable cgroup')
                    return SAMPLE

                passed = collector.collect({'services': [RULE]}, state, output, lambda: next(snapshots), read)
                self.assertFalse(passed)
                self.assertNotIn('old_value', output.read_text())
                self.assertNotIn('new_api_container_present', output.read_text())
                self.assertIn('collection_success 0', output.read_text())
                self.assertEqual(state.read_text(), original)


if __name__ == '__main__':
    unittest.main()
