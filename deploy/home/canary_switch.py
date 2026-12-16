#!/usr/bin/env python3
"""Prepare a 0/1 percent Chat canary without retiring either gateway.

Use prepare, apply --percent 0, then watch under a supervised service. An
explicit apply --percent 1 requires that watcher and a fresh successful probe.
The watcher never enables sampling; its shutdown and every failed probe disable
it. The service must also run apply --percent 0 in ExecStopPost for SIGKILL.
"""
import argparse
from contextlib import contextmanager
import fcntl
import json
import os
from pathlib import Path
import re
import signal
import stat
import subprocess
import sys
import threading
import time

import edge_switch as edge

ORIGIN = 'https://172.16.0.120:18443'
TLS_NAME = 'satellite120'
CONTAINER_PKI = '/etc/newapi-pki/canary120'
HOST_PKI = Path('/data/new-api-canary120/pki')
EDGE_IP = '172.17.7.14'
BACKHAUL_IP = '172.17.7.11'
LOCATION = re.compile(r'\blocation\s+/\s*\{([^{}]*)\}')
MANAGED = re.compile(r'\n# newapi-canary ([a-z0-9-]+) begin\n.*?\n# newapi-canary \1 end\n', re.S)


def block(name, body):
    return '\n# newapi-canary ' + name + ' begin\n' + body + '\n# newapi-canary ' + name + ' end\n'


def render(original, percent):
    if percent not in (0, 1):
        raise ValueError('only_zero_or_one_percent')
    text = original.decode('utf-8')
    if 'newapi-canary' in text or '$canary_' in text or re.search(r'worker_shutdown_timeout\s+(?!0\s*;)', text):
        raise ValueError('unexpected_existing_canary_or_worker_timeout')
    if re.findall(r'\blisten\s+(\d+)(?:\s+ssl)?\s*;', text) != ['8079', '18079']:
        raise ValueError('unexpected_entry_ports')
    if len(edge.UPSTREAM.findall(text)) != 1 or len(re.findall(r'\blocation\b', text)) != 2:
        raise ValueError('unexpected_gateway_or_locations')
    matches = list(LOCATION.finditer(text))
    if len(matches) != 2:
        raise ValueError('unexpected_root_locations')
    for index, match in reversed(list(enumerate(matches, 1))):
        body = match[1]
        if len(re.findall(r'\bproxy_pass\s+http://gateway\s*;', body)) != 1:
            raise ValueError('unexpected_proxy_pass')
        for directive in ('proxy_buffering off;', 'proxy_request_buffering off;',
                          'proxy_set_header Host $http_host;', 'proxy_set_header X-Forwarded-For $remote_addr;'):
            if directive not in body:
                raise ValueError('unexpected_proxy_headers_or_buffering')
        if re.search(r'\bproxy_(ssl_|next_upstream|set_header\s+X-New-Api-Canary-Hop)', body, re.I):
            raise ValueError('unexpected_existing_canary_policy')
        route = re.sub(r'\bproxy_pass\s+http://gateway\s*;', 'proxy_pass $canary_destination;', body)
        route += ('\n proxy_next_upstream off;\n proxy_connect_timeout 3s;\n proxy_set_header X-New-Api-Canary-Hop "";'
                  '\n proxy_ssl_server_name on;\n proxy_ssl_name ' + TLS_NAME + ';'
                  '\n proxy_ssl_verify on;\n proxy_ssl_verify_depth 2;'
                  '\n proxy_ssl_trusted_certificate ' + CONTAINER_PKI + '/ca.pem;'
                  '\n proxy_ssl_certificate ' + CONTAINER_PKI + '/client110.pem;'
                  '\n proxy_ssl_certificate_key ' + CONTAINER_PKI + '/client110.key;\n')
        addition = block('route-' + str(index), 'location = /v1/chat/completions {' + route + '}')
        text = text[:match.start()] + addition + text[match.start():]
    sample = ' 1% sampled;\n' if percent else ''
    globals_text = ('split_clients "$server_addr$request_id" $canary_bucket {\n' + sample + ' * home;\n}\n'
                    'map "$request_method:$canary_bucket" $canary_destination {\n'
                    ' default http://gateway;\n "POST:sampled" ' + ORIGIN + ';\n}')
    offset = edge.UPSTREAM.search(text).start()
    text = text[:offset] + block('globals', globals_text) + text[offset:]
    # The application trusts this existing edge, not the new mTLS adapter.
    # Keep remote_addr as the adapter for the allow rule; forward its verified
    # client identity without set_real_ip changing the access-control subject.
    bypass = ('server {\n listen ' + EDGE_IP + ':18080;\n allow ' + BACKHAUL_IP + ';\n deny all;'
              '\n client_max_body_size 0;\n location = /v1/chat/completions {'
              '\n  if ($request_method != POST) { return 405; }'
              '\n  proxy_pass http://gateway;\n  proxy_next_upstream off;'
              '\n  proxy_http_version 1.1;\n  proxy_buffering off;\n  proxy_request_buffering off;'
              '\n  proxy_read_timeout 3600s;\n  proxy_send_timeout 3600s;'
              '\n  proxy_set_header Connection "";\n  proxy_set_header Host $http_host;'
              '\n  proxy_set_header X-Real-IP $http_x_real_ip;\n  proxy_set_header X-Forwarded-For $http_x_real_ip;'
              '\n  proxy_set_header X-Forwarded-Proto $http_x_forwarded_proto;'
              '\n  proxy_set_header X-Forwarded-Host "";\n  proxy_set_header Forwarded "";'
              '\n  proxy_set_header CF-Connecting-IP "";\n  proxy_set_header CF-Connecting-IPv6 "";'
              '\n  proxy_set_header True-Client-IP "";\n  proxy_set_header X-New-Api-Canary-Hop "";'
              '\n }\n location / { return 404; }\n}')
    offset = text.rfind('}')
    text = text[:offset] + block('bypass', bypass) + text[offset:]
    if MANAGED.sub('', text).encode() != original:
        raise RuntimeError('unrelated_configuration_changed')
    return text.encode()


def file_identity(path):
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        raise RuntimeError('configuration_must_be_regular_single_link')
    return {'device': info.st_dev, 'inode': info.st_ino}


def process_identity(pid):
    try:
        # Field 22 follows the parenthesized comm, which may itself contain spaces.
        fields = Path('/proc/' + str(pid) + '/stat').read_text().rsplit(')', 1)[1].split()
        if fields[0] == 'Z':
            return None
        return fields[19]
    except (OSError, IndexError):
        return None


@contextmanager
def configuration_lock(path):
    # The existing rollout operator uses entry.lock, not a separate canary lock.
    with (path.parent / 'entry.lock').open('a') as lock:
        deadline = time.monotonic() + 65
        while True:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    raise RuntimeError('entry_lock_unavailable')
                time.sleep(.05)
        yield


def bound_edge(prepared):
    config = Path(prepared['config'])
    if file_identity(config) != prepared['config_identity']:
        raise RuntimeError('configuration_inode_changed')
    info = edge.inspect(prepared['edge_id'])
    if info['Id'] != prepared['edge_id'] or info['State']['StartedAt'] != prepared['edge_started_at']:
        raise RuntimeError('edge_identity_changed')
    mounts = [item for item in info['Mounts'] if item['Destination'] == '/etc/nginx/nginx.conf']
    if len(mounts) != 1 or Path(mounts[0]['Source']).resolve() != config:
        raise RuntimeError('configuration_mount_changed')
    if info['HostConfig']['NetworkMode'] == 'host' or EDGE_IP not in [item.get('IPAddress') for item in info['NetworkSettings']['Networks'].values()]:
        raise RuntimeError('private_edge_address_changed')
    if info['NetworkSettings'].get('Ports', {}).get('18080/tcp'):
        raise RuntimeError('bypass_port_must_not_be_published')
    return config


def load_prepared(args):
    path = args.receipt / 'prepared.json'
    raw = path.read_bytes()
    if edge.digest(raw) != args.prepared_sha256:
        raise RuntimeError('prepared_receipt_changed')
    prepared = json.loads(raw)
    if prepared['schema'] != 1 or prepared['origin'] != ORIGIN:
        raise RuntimeError('unexpected_prepared_contract')
    for name in ('original', 'zero', 'one'):
        if edge.digest((args.receipt / (name + '.conf')).read_bytes()) != prepared[name + '_sha256']:
            raise RuntimeError('prepared_configuration_changed')
    if edge.digest(Path(prepared['backup']).read_bytes()) != prepared['original_sha256']:
        raise RuntimeError('backup_changed')
    return prepared


def healthy(pki):
    # curl's total deadline includes TLS and body reads; no proxy or redirects.
    try:
        result = subprocess.run(['curl', '--silent', '--show-error', '--fail', '--noproxy', '*',
                                 '--proto', '=https', '--max-time', '1', '--max-filesize', '65536',
                                 '--write-out', '\n%{http_code}',
                                 '--cacert', str(pki / 'ca.pem'), '--cert', str(pki / 'client110.pem'),
                                 '--key', str(pki / 'client110.key'), ORIGIN + '/internal/health'],
                                capture_output=True, timeout=2)
        body, separator, status = result.stdout.rpartition(b'\n')
        return result.returncode == 0 and separator and status == b'200' and len(body) <= 65536 and json.loads(body).get('local_ready') is True
    except (OSError, ValueError, AttributeError, subprocess.TimeoutExpired):
        return False


def prepare(args):
    config = args.config.absolute()
    if config.is_symlink() or not config.is_absolute() or not args.backup_dir.is_absolute():
        raise ValueError('absolute_non_symlink_configuration_and_backup_required')
    if args.receipt.exists():
        raise RuntimeError('receipt_already_exists')
    with configuration_lock(config):
        identity = file_identity(config)
        original = config.read_bytes()
        if edge.digest(original) != args.expected_sha256:
            raise RuntimeError('configuration_compare_and_swap_failed')
        info = edge.inspect(args.edge)
        prepared = {'schema': 1, 'config': str(config.resolve()), 'config_identity': identity,
                    'edge_id': info['Id'], 'edge_started_at': info['State']['StartedAt'], 'origin': ORIGIN,
                    'original_sha256': edge.digest(original), 'created_at': time.time()}
        bound_edge(prepared)
        zero, one = render(original, 0), render(original, 1)
        args.backup_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        backup = args.backup_dir / ('canary-entry-' + prepared['original_sha256'] + '.conf')
        if backup.exists():
            if backup.read_bytes() != original:
                raise RuntimeError('backup_conflict')
        else:
            with backup.open('xb') as file:
                file.write(original)
                file.flush()
                os.fsync(file.fileno())
        prepared['backup'] = str(backup.resolve())
        args.receipt.mkdir(parents=True, mode=0o700)
        for name, raw in (('original', original), ('zero', zero), ('one', one)):
            (args.receipt / (name + '.conf')).write_bytes(raw)
            prepared[name + '_sha256'] = edge.digest(raw)
        edge.validate(info['Id'], args.receipt / 'zero.conf')
        edge.validate(info['Id'], args.receipt / 'one.conf')
        if file_identity(config) != identity or config.read_bytes() != original:
            raise RuntimeError('configuration_changed_during_prepare')
        edge.persist_json(args.receipt / 'prepared.json', prepared)
        edge.persist_json(args.receipt / 'state.json', {'phase': 'prepared', 'percent': 0,
                                                      'config_sha256': prepared['original_sha256']})
        return {'phase': 'prepared', 'percent': 0, 'live_configuration_changed': False,
                'prepared_sha256': edge.digest((args.receipt / 'prepared.json').read_bytes())}


def change(args, prepared, percent, reason):
    config = bound_edge(prepared)
    state = json.loads((args.receipt / 'state.json').read_bytes())
    current = edge.digest(config.read_bytes())
    known = {prepared[name + '_sha256'] for name in ('original', 'zero', 'one')}
    if current not in known or percent and current != state['config_sha256']:
        raise RuntimeError('configuration_compare_and_swap_failed')
    if percent:
        watcher = state.get('watcher', {})
        stamp = watcher.get('healthy_at', 0)
        if not watcher.get('pid') or process_identity(watcher['pid']) != watcher.get('start') or not 0 <= time.time() - stamp <= 5:
            raise RuntimeError('healthy_live_watchdog_required')
    path = args.receipt / ('one.conf' if percent else 'zero.conf')
    candidate = path.read_bytes()
    zero = (args.receipt / 'zero.conf').read_bytes()
    if edge.digest(candidate) != prepared['one_sha256' if percent else 'zero_sha256'] or edge.digest(zero) != prepared['zero_sha256']:
        raise RuntimeError('prepared_configuration_changed')
    edge.validate(prepared['edge_id'], path)
    if path.read_bytes() != candidate or edge.digest(config.read_bytes()) != current or file_identity(config) != prepared['config_identity']:
        raise RuntimeError('configuration_changed_during_validation')
    old_workers = edge.workers(prepared['edge_id'])
    if not old_workers:
        raise RuntimeError('no_nginx_workers')
    if percent and (process_identity(watcher['pid']) != watcher.get('start') or not 0 <= time.time() - stamp <= 5 or not healthy(args.host_pki)):
        raise RuntimeError('watchdog_or_candidate_unhealthy_before_enable')
    state.update({'phase': 'switching', 'requested_percent': percent, 'reason': reason})
    edge.persist_json(args.receipt / 'state.json', state)
    try:
        edge.write_bound_file(config, candidate)
        edge.command('docker', 'kill', '--signal', 'HUP', prepared['edge_id'])
        new_workers = edge.wait_for(lambda: edge.workers(prepared['edge_id']) - old_workers, args.timeout)
    except BaseException:
        # Never restore sampling after an uncertain transition. All variants
        # retain the same original local gateway and all existing workers.
        edge.write_bound_file(config, zero)
        edge.command('docker', 'kill', '--signal', 'HUP', prepared['edge_id'])
        state.update({'phase': 'disable_unconfirmed', 'percent': 0, 'config_sha256': prepared['zero_sha256']})
        edge.persist_json(args.receipt / 'state.json', state)
        raise
    state.update({'phase': 'active', 'percent': percent,
                  'config_sha256': prepared['one_sha256' if percent else 'zero_sha256'],
                  'changed_at': time.time(), 'old_workers': sorted(old_workers), 'new_workers': sorted(new_workers)})
    edge.persist_json(args.receipt / 'state.json', state)
    return {'phase': 'active', 'percent': percent, 'old_workers_retained': True, 'gateway_signaled': False}


def watch(args, prepared):
    stopped = threading.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stopped.set())
    pid, start = os.getpid(), process_identity(os.getpid())
    if start is None:
        raise RuntimeError('watchdog_requires_linux_process_identity')
    path = Path(prepared['config'])
    with configuration_lock(path):
        state = json.loads((args.receipt / 'state.json').read_bytes())
        previous = state.get('watcher', {})
        if previous.get('pid') and process_identity(previous['pid']) == previous.get('start'):
            raise RuntimeError('watchdog_already_running')
        change(args, prepared, 0, 'watchdog_start')
        state = json.loads((args.receipt / 'state.json').read_bytes())
        state['watcher'] = {'pid': pid, 'start': start, 'healthy_at': 0}
        edge.persist_json(args.receipt / 'state.json', state)
    try:
        while not stopped.is_set():
            tick = time.monotonic()
            ok = healthy(args.host_pki)
            observed_at = time.time()
            with configuration_lock(path):
                state = json.loads((args.receipt / 'state.json').read_bytes())
                if not ok and (state.get('percent') != 0 or state.get('phase') != 'active'):
                    change(args, prepared, 0, 'watchdog_unhealthy')
                    state = json.loads((args.receipt / 'state.json').read_bytes())
                state['watcher'] = {'pid': pid, 'start': start, 'healthy_at': observed_at if ok else 0}
                edge.persist_json(args.receipt / 'state.json', state)
            stopped.wait(max(0, tick + 2 - time.monotonic()))
    finally:
        with configuration_lock(path):
            change(args, prepared, 0, 'watchdog_exit')
            state = json.loads((args.receipt / 'state.json').read_bytes())
            state.pop('watcher', None)
            edge.persist_json(args.receipt / 'state.json', state)


def self_test():
    location = ('location / { proxy_pass http://gateway; proxy_buffering off; proxy_request_buffering off;'
                ' proxy_set_header Host $http_host; proxy_set_header X-Forwarded-For $remote_addr;'
                ' proxy_set_header X-Forwarded-Proto $scheme; }')
    original = ('http { upstream gateway { server unchanged:3000 resolve; }\n'
                'server { listen 8079; ' + location + ' }\nserver { listen 18079 ssl; ' + location + ' }\n}').encode()
    zero, one = render(original, 0), render(original, 1)
    for rendered in (zero, one):
        assert MANAGED.sub('', rendered.decode()).encode() == original
        assert rendered.count(b'location = /v1/chat/completions') == 3
        assert rendered.count(b'proxy_next_upstream off;') == 3
        assert rendered.count(b'proxy_connect_timeout 3s;') == 2
        assert rendered.count(b'proxy_ssl_verify on;') == 2
        assert rendered.count(b'proxy_set_header X-New-Api-Canary-Hop "";') == 3
        assert b'"POST:sampled" https://172.16.0.120:18443;' in rendered
        assert b'default http://gateway;' in rendered
        assert b'$http_x_new_api_canary_hop' not in rendered
        assert b'unchanged:3000' in rendered
        assert b'listen 172.17.7.14:18080;' in rendered
        assert b'allow 172.17.7.11;\n deny all;' in rendered
        bypass = rendered.decode().split('# newapi-canary bypass begin\n', 1)[1].split('# newapi-canary bypass end', 1)[0]
        assert 'set_real_ip' not in bypass and '$canary_' not in bypass
        assert 'proxy_set_header X-Forwarded-For $http_x_real_ip;' in bypass
        assert 'proxy_set_header X-Forwarded-Proto $http_x_forwarded_proto;' in bypass
        assert 'if ($request_method != POST) { return 405; }' in bypass
    assert b'1% sampled' not in zero and b'1% sampled' in one
    assert zero == render(original, 0)
    from unittest.mock import patch
    for code, return_code, expected in ((b'200', 0, True), (b'302', 0, False),
                                         (b'307', 0, False), (b'500', 22, False)):
        result = subprocess.CompletedProcess([], return_code, b'{"local_ready":true}\n' + code)
        with patch.object(subprocess, 'run', return_value=result):
            assert bool(healthy(HOST_PKI)) is expected
    for source, percent in ((original, 2), (original, -1), (one, 0),
                            (original.replace(b'listen 8079;', b'listen 8080;'), 1),
                            (original.replace(b'proxy_buffering off;', b'proxy_buffering on;'), 1)):
        try:
            render(source, percent)
        except (ValueError, RuntimeError):
            continue
        raise AssertionError('unsafe_render_accepted')
    return {'passed': True, 'scope': 'pure rendering, preserved original directives, POST-only 0/1 percent, TLS and no retry; no live nginx'}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', nargs='?', choices=('prepare', 'apply', 'watch'))
    parser.add_argument('--self-test', action='store_true')
    parser.add_argument('--receipt', type=Path)
    parser.add_argument('--edge', default='new-api-ran-edge110')
    parser.add_argument('--config', type=Path, default=Path('/data/new-api-ran-edge/target.current.conf'))
    parser.add_argument('--backup-dir', type=Path)
    parser.add_argument('--expected-sha256')
    parser.add_argument('--prepared-sha256')
    parser.add_argument('--percent', type=int, choices=(0, 1), default=0)
    parser.add_argument('--host-pki', type=Path, default=HOST_PKI)
    parser.add_argument('--timeout', type=float, default=20)
    args = parser.parse_args()
    if args.self_test:
        print(json.dumps(self_test()))
        return 0
    if not args.action or args.receipt is None or not args.receipt.is_absolute() or not 0 < args.timeout <= 60:
        parser.error('action, absolute receipt and bounded timeout required')
    if args.action == 'prepare':
        if args.backup_dir is None or not re.fullmatch(r'[0-9a-f]{64}', args.expected_sha256 or ''):
            parser.error('prepare requires backup directory and exact current SHA256')
    elif not re.fullmatch(r'[0-9a-f]{64}', args.prepared_sha256 or ''):
        parser.error('prepared SHA256 required')
    os.umask(0o077)
    try:
        if args.action == 'prepare':
            result = prepare(args)
        else:
            prepared = load_prepared(args)
            if args.action == 'watch':
                watch(args, prepared)
                result = {'phase': 'watchdog_stopped', 'percent': 0}
            else:
                with configuration_lock(Path(prepared['config'])):
                    result = change(args, prepared, args.percent, 'explicit_operator')
    except BaseException as error:
        print(json.dumps({'result': 'failed', 'error_type': type(error).__name__}), flush=True)
        return 1
    print(json.dumps(result), flush=True)
    return 0


if __name__ == '__main__':
    sys.exit(main())
