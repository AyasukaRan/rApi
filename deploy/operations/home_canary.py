"""Pause and restore the registered 110 canary around the native rollout."""
from contextlib import contextmanager
import fcntl
import hashlib
import json
from pathlib import Path
import shlex
import subprocess
import sys
import time
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).parents[1] / 'home'))
import canary_switch as canary
import frontend_operations

UNIT = 'new-api-canary120-watch.service'


class Canary:
    def __init__(self, target, release, owner, trusted_path, require):
        self.require = require
        self.owner, self.trusted_path = owner, trusted_path
        policy = target['canary_control']
        require(target['node_name'] == 'ran-110' and target['component'] == 'all'
                and set(policy) == {'receipt', 'prepared_sha256', 'operator', 'operator_sha256',
                                    'edge_switch_sha256', 'unit_files', 'host_pki'},
                'invalid_manifest', 'Operations configuration is invalid.', 503)
        self.policy = policy
        self.receipt = trusted_path(policy['receipt'], owner, directory=True)
        require(release.get('options', {}).get('canary_receipt') == str(self.receipt),
                'invalid_manifest', 'Operations configuration is invalid.', 503)
        for path, digest in ((policy['operator'], policy['operator_sha256']),
                             (str(Path(policy['operator']).with_name('edge_switch.py')), policy['edge_switch_sha256'])):
            require(hashlib.sha256(trusted_path(path, owner).read_bytes()).hexdigest() == digest,
                    'artifact_changed', 'Release artifact changed.', 422)
        # The supervisor and in-process control must use the same audited algorithm.
        require(hashlib.sha256(Path(canary.__file__).read_bytes()).hexdigest() == policy['operator_sha256']
                and hashlib.sha256(Path(canary.edge.__file__).read_bytes()).hexdigest() == policy['edge_switch_sha256'],
                'artifact_changed', 'Release artifact changed.', 422)
        trusted_path(policy['host_pki'], owner, directory=True)
        for name in ('ca.pem', 'client110.pem', 'client110.key'):
            trusted_path(Path(policy['host_pki']) / name, owner)
        for name in ('prepared.json', 'state.json', 'original.conf', 'zero.conf', 'one.conf'):
            trusted_path(self.receipt / name, owner)
        self.args = SimpleNamespace(receipt=self.receipt, prepared_sha256=policy['prepared_sha256'],
                                    host_pki=Path(policy['host_pki']), timeout=30)
        self.prepared = canary.load_prepared(self.args)
        self.config = canary.bound_edge(self.prepared)

    def unit(self):
        properties = ('FragmentPath', 'DropInPaths', 'NeedDaemonReload', 'ActiveState', 'SubState',
                      'MainPID', 'InvocationID', 'TimeoutStopUSec', 'SendSIGKILL', 'KillMode')
        result = subprocess.run(['systemctl', 'show', UNIT, '--property=' + ','.join(properties)],
                                capture_output=True, timeout=5, check=True)
        unit = dict(line.split('=', 1) for line in result.stdout.decode().splitlines() if '=' in line)
        paths = [unit.get('FragmentPath', ''), *shlex.split(unit.get('DropInPaths', ''))]
        self.require(set(paths) == set(self.policy['unit_files']) and unit.get('NeedDaemonReload') == 'no'
                     and unit.get('TimeoutStopUSec') == 'infinity' and unit.get('SendSIGKILL') == 'no'
                     and unit.get('KillMode') == 'process',
                     'configuration_changed', 'Operations target configuration changed.', 409)
        for path in paths:
            raw = self.trusted_path(path, self.owner).read_bytes()
            self.require(hashlib.sha256(raw).hexdigest() == self.policy['unit_files'][path],
                         'configuration_changed', 'Operations target configuration changed.', 409)
        return unit

    def watcher(self, unit, state):
        watcher = state.get('watcher', {})
        pid = int(unit.get('MainPID', '0'))
        if not pid:
            self.require(unit.get('ActiveState') == 'inactive' and not watcher,
                         'reconciliation_blocked', 'Current release does not match the recorded operation.', 409)
            return None
        start = canary.process_identity(pid)
        argv = Path('/proc/' + str(pid) + '/cmdline').read_bytes().rstrip(b'\0').decode().split('\0')
        expected = [self.policy['operator'], 'watch', '--receipt', str(self.receipt),
                    '--prepared-sha256', self.policy['prepared_sha256'], '--host-pki', self.policy['host_pki']]
        self.require(unit.get('ActiveState') == 'active' and start is not None
                     and watcher.get('pid') == pid and watcher.get('start') == start
                     and argv[1:] == expected and Path(argv[0]).name in {'python3', 'python3.13', 'python3.14'},
                     'reconciliation_blocked', 'Current release does not match the recorded operation.', 409)
        return {'pid': pid, 'start': start, 'invocation': unit['InvocationID']}

    def observe(self):
        with canary.configuration_lock(self.config):
            canary.bound_edge(self.prepared)
            state = json.loads((self.receipt / 'state.json').read_bytes())
            unit = self.unit()
            self.require(state.get('phase') == 'active' and type(state.get('percent')) is int
                         and state['percent'] in (0, 1)
                         and canary.edge.digest(self.config.read_bytes()) == state.get('config_sha256')
                         == self.prepared['one_sha256' if state['percent'] else 'zero_sha256'],
                         'configuration_changed', 'Operations target configuration changed.', 409)
            watcher = self.watcher(unit, state)
            self.require(state['percent'] == 0 or watcher is not None,
                         'reconciliation_blocked', 'Current release does not match the recorded operation.', 409)
            return {'phase': 'pausing', 'percent': state['percent'], 'watcher': watcher}

    def pause(self, saved, persist):
        if saved is None:
            saved = self.observe()
            persist(saved)
        unit = self.unit()
        if saved['phase'] == 'paused':
            self.require(unit.get('ActiveState') == 'inactive' and unit.get('MainPID') == '0',
                         'configuration_changed', 'Operations target configuration changed.', 409)
            with canary.configuration_lock(self.config):
                canary.bound_edge(self.prepared)
                frontend_operations.canary_binding(self.receipt, self.config, self.prepared['edge_id'])
            return saved
        # Reconciliation after a crash during restoration first returns to zero.
        with canary.configuration_lock(self.config):
            state = json.loads((self.receipt / 'state.json').read_bytes())
            current = self.watcher(unit, state)
            allowed = saved.get('restored_watcher') or saved.get('watcher')
            self.require(current is None or current == allowed
                         or saved['phase'] == 'starting',
                         'configuration_changed', 'Operations target configuration changed.', 409)
            if current is not None:
                saved['stopping_watcher'] = current
            saved['phase'] = 'pausing'
            persist(saved)
            canary.change(self.args, self.prepared, 0, 'operations_pause')
        # Never hold entry.lock while stopping: finally and ExecStopPost need it.
        subprocess.run(['systemctl', '--no-block', 'stop', UNIT], capture_output=True, timeout=5, check=True)
        deadline = time.monotonic() + 35
        while time.monotonic() < deadline:
            unit = self.unit()
            stopped = saved.get('stopping_watcher')
            if unit.get('ActiveState') == 'inactive' and unit.get('MainPID') == '0':
                self.require(not stopped or canary.process_identity(stopped['pid']) != stopped['start'],
                             'reconciliation_blocked', 'Current release does not match the recorded operation.', 409)
                with canary.configuration_lock(self.config):
                    frontend_operations.canary_binding(self.receipt, self.config, self.prepared['edge_id'])
                saved['phase'] = 'paused'
                persist(saved)
                return saved
            time.sleep(.2)
        self.require(False, 'reconciliation_blocked', 'Current release does not match the recorded operation.', 409)

    def restore(self, saved, persist):
        self.require(saved['phase'] == 'paused', 'reconciliation_blocked',
                     'Current release does not match the recorded operation.', 409)
        unit = self.unit()
        self.require(unit.get('ActiveState') == 'inactive' and unit.get('MainPID') == '0',
                     'configuration_changed', 'Operations target configuration changed.', 409)
        with canary.configuration_lock(self.config):
            canary.bound_edge(self.prepared)
            frontend_operations.canary_binding(self.receipt, self.config, self.prepared['edge_id'])
        if saved['watcher'] is None:
            self.require(saved['percent'] == 0, 'reconciliation_blocked',
                         'Current release does not match the recorded operation.', 409)
            saved['phase'] = 'restored'
            persist(saved)
            return
        saved['phase'] = 'starting'
        persist(saved)
        subprocess.run(['systemctl', '--no-block', 'start', UNIT], capture_output=True, timeout=5, check=True)
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            unit = self.unit()
            state = json.loads((self.receipt / 'state.json').read_bytes())
            if unit.get('ActiveState') == 'active' and state.get('watcher'):
                current = self.watcher(unit, state)
                self.require(current != saved['watcher'], 'configuration_changed',
                             'Operations target configuration changed.', 409)
                if not saved['percent'] or 0 <= time.time() - state['watcher'].get('healthy_at', 0) <= 5:
                    saved.update(phase='enabling', restored_watcher=current)
                    persist(saved)
                    with canary.configuration_lock(self.config):
                        latest = json.loads((self.receipt / 'state.json').read_bytes())
                        self.require(self.watcher(self.unit(), latest) == current,
                                     'configuration_changed', 'Operations target configuration changed.', 409)
                        if saved['percent']:
                            canary.change(self.args, self.prepared, 1, 'operations_restore')
                    saved['phase'] = 'restored'
                    persist(saved)
                    return
            time.sleep(.2)
        self.require(False, 'reconciliation_blocked', 'Current release does not match the recorded operation.', 409)


@contextmanager
def lifecycle_lock(state_dir):
    # Inherit this descriptor into native children so a runner crash cannot
    # permit a second lifecycle while its first rollout is still executing.
    with (state_dir / 'home-runtime.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield lock.fileno()
