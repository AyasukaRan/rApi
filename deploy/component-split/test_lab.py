import copy
import json
import subprocess
import sys
import tempfile
from pathlib import Path
import unittest

import lab
from publish_web import publish


class LabIsolationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.config = json.loads(subprocess.check_output([
            'docker', 'compose', '--env-file', str(lab.ROOT / 'lab.env'),
            '-f', str(lab.HERE / 'compose.yaml'), '--profile', '*',
            'config', '--format', 'json',
        ], timeout=15))

    def test_actual_compose_is_isolated(self):
        lab.validate(self.config)

    def test_rejects_public_database_port(self):
        config = copy.deepcopy(self.config)
        config['services']['postgres']['ports'] = [{'target': 5432, 'published': '19032'}]
        with self.assertRaises(ValueError):
            lab.validate(config)

    def test_rejects_external_network(self):
        config = copy.deepcopy(self.config)
        config['networks']['lab']['internal'] = False
        with self.assertRaises(ValueError):
            lab.validate(config)

    def test_rejects_production_mount(self):
        config = copy.deepcopy(self.config)
        config['services']['gateway']['volumes'][0]['source'] = '/data/new-api-ran'
        with self.assertRaises(ValueError):
            lab.validate(config)

    def test_rejects_missing_resource_limit(self):
        config = copy.deepcopy(self.config)
        del config['services']['gateway']['mem_limit']
        with self.assertRaises(ValueError):
            lab.validate(config)

    def test_rejects_role_mismatch(self):
        config = copy.deepcopy(self.config)
        config['services']['sync']['environment']['APP_COMPONENT'] = 'all'
        with self.assertRaises(ValueError):
            lab.validate(config)

    def test_metrics_setup_preserves_existing_lab_identities(self):
        env = lab.ROOT / 'lab.env'
        secret = lab.ROOT / 'secrets/metrics-token'
        before = env.read_bytes()
        token = secret.read_bytes()
        subprocess.run([sys.executable, str(lab.HERE / 'lab.py'), 'metrics'],
                       check=True, capture_output=True, timeout=20)
        self.assertEqual(env.read_bytes(), before)
        self.assertEqual(secret.read_bytes(), token)
        self.assertEqual(secret.stat().st_mode & 0o777, 0o600)
        for name in lab.ROLES:
            self.assertEqual(self.config['services'][name]['environment']['METRICS_TOKEN'], token.decode().strip())

    def test_trace_queue_is_shared_only_by_gateway_and_trace(self):
        for name in lab.ROLES:
            service = self.config['services'][name]
            path = service['environment'].get('TRACE_HANDOFF_DIR')
            if name not in {'gateway', 'trace'}:
                self.assertIsNone(path)
                continue
            mounts = [mount for mount in service['volumes'] if mount['target'] == path]
            self.assertEqual(len(mounts), 1)
            self.assertEqual(mounts[0]['source'], str(lab.ROOT / 'trace-handoff'))


class WebPublicationTests(unittest.TestCase):
    def test_publish_retains_old_chunks_and_rollback_preserves_new_chunks(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source, web = root / 'source', root / 'web'
            source.mkdir()
            web.mkdir()
            (source / 'index.html').write_text('old index')
            (source / 'old.hash.js').write_text('old chunk')
            publish(web, source, 'old')
            (source / 'index.html').write_text('new index')
            (source / 'old.hash.js').unlink()
            (source / 'new.hash.js').write_text('new chunk')
            publish(web, source, 'new')
            metadata = json.loads((web / 'current/__web/version.json').read_text())['data']
            self.assertEqual(metadata['version'], 'new')
            self.assertEqual(metadata['previous_version'], 'old')
            self.assertGreater(metadata['published_at'], 0)
            self.assertEqual((web / 'current/index.html').read_text(), 'new index')
            self.assertEqual((web / 'retained/old.hash.js').read_text(), 'old chunk')
            with self.assertRaises(ValueError):
                publish(web, source, 'new')
            with self.assertRaises(ValueError):
                publish(web, None, '../missing')
            with self.assertRaises(ValueError):
                publish(web, None, 'missing')
            self.assertEqual((web / 'current/index.html').read_text(), 'new index')
            publish(web, None, 'old')
            rollback = json.loads((web / 'current/__web/version.json').read_text())['data']
            self.assertEqual(rollback['version'], 'old')
            self.assertEqual(rollback['previous_version'], 'new')
            self.assertGreaterEqual(rollback['published_at'], metadata['published_at'])
            self.assertEqual((web / 'current/index.html').read_text(), 'old index')
            self.assertEqual((web / 'retained/new.hash.js').read_text(), 'new chunk')
            (source / 'link.js').symlink_to('/etc/passwd')
            with self.assertRaises(ValueError):
                publish(web, source, 'bad')
            self.assertEqual((web / 'current/index.html').read_text(), 'old index')


if __name__ == '__main__':
    unittest.main()
