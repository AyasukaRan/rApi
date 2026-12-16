#!/usr/bin/env python3
"""Private host-120 protocol fixture. Seeds only the isolated component database."""
import argparse
import base64
import concurrent.futures
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import socket
import stat
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

from mock_upstream import MODEL, read_frame, send_frame

ROOT = Path('/data/new-api-component-split')
HERE = Path(__file__).resolve().parent
NETWORK = 'new-api-component-split'
LABEL = 'io.new-api.experiment=component-split-120'
FIXTURE_ID = 960001
INITIAL_QUOTA = 1_000_000_000
# Built-in gpt-4o-mini: 1000 * .075 + 100 * .075 * 4 = 105 quota.
EXPECTED_QUOTA = 105
MODES = ('sse', 'json', 'ws')
TARGETS = ('edge:8080', 'gateway:3000', 'all:3000')


def private_json(path, value):
    path.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
    temporary = path.with_name(path.name + '.' + secrets.token_hex(5) + '.tmp')
    fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, 'w') as output:
        json.dump(value, output, sort_keys=True)
    temporary.replace(path)


def docker(arguments, text_input=None, timeout=30):
    result = subprocess.run(['docker', *arguments], input=text_input, capture_output=True,
                            text=True, timeout=timeout, check=False)
    if result.returncode:
        # SQL errors may contain statements with synthetic credentials. Keep even
        # fixture tokens out of shared output and preserve only the failing stage.
        raise RuntimeError('isolated Docker operation failed: ' + arguments[0])
    return result.stdout.strip()


class Lab:
    def __init__(self):
        if os.geteuid() != 0 or socket.gethostname() != 'nec8':
            raise RuntimeError('operator is restricted to root on host nec8')
        if ROOT.is_symlink() or not HERE.is_relative_to(ROOT / 'source'):
            raise RuntimeError('operator must run from the isolated source copy')
        env_path = ROOT / 'lab.env'
        if env_path.is_symlink() or not stat.S_ISREG(env_path.stat().st_mode) or env_path.stat().st_mode & 0o077:
            raise RuntimeError('lab.env must remain a private regular file')
        self.env = dict(line.split('=', 1) for line in env_path.read_text().splitlines() if line)
        image = self.env['LAB_PYTHON_IMAGE']
        if not re.fullmatch(r'sha256:[0-9a-f]{64}', image):
            raise RuntimeError('Python image must be pinned to a verified local ID')
        self.image = image
        network = json.loads(docker(['network', 'inspect', NETWORK]))[0]
        if not network.get('Internal') or network.get('Labels', {}).get('io.new-api.experiment') != 'component-split-120':
            raise RuntimeError('expected private, owned experimental network')
        self.config_path = ROOT / 'secrets' / 'protocol-fixture.json'
        if self.config_path.exists():
            if self.config_path.is_symlink() or self.config_path.stat().st_mode & 0o077:
                raise RuntimeError('fixture credentials must remain private')
            self.config = json.loads(self.config_path.read_text())
        else:
            self.config = {'api_key': secrets.token_hex(24), 'upstream_token': secrets.token_hex(32),
                           'control_token': secrets.token_hex(32), 'fixture_id': FIXTURE_ID}
            private_json(self.config_path, self.config)
        self.output = ROOT / 'evidence' / 'protocol'
        self.output.mkdir(parents=True, mode=0o700, exist_ok=True)

    def container(self, service):
        ids = docker(['ps', '-q', '--filter', 'label=' + LABEL,
                      '--filter', 'label=com.docker.compose.project=' + NETWORK,
                      '--filter', 'label=com.docker.compose.service=' + service]).splitlines()
        if len(ids) != 1:
            raise RuntimeError('expected one running isolated ' + service)
        inspected = json.loads(docker(['inspect', ids[0]]))[0]
        if inspected['HostConfig'].get('PortBindings') or set(inspected['NetworkSettings']['Networks']) != {NETWORK}:
            raise RuntimeError('isolated service has unexpected network exposure')
        return ids[0]

    def sql(self, query, log=False):
        return docker(['exec', '-i', self.container('postgres'), 'psql', '-X', '-A', '-t', '-q',
                       '-U', 'component', '-d', 'component_logs' if log else 'component',
                       '-v', 'ON_ERROR_STOP=1'], query)

    def query(self, query, log=False):
        return json.loads(self.sql('SELECT COALESCE(json_agg(row_to_json(q)),\'[]\'::json) FROM (' + query + ') q;', log))

    def python(self, arguments, detached=None):
        command = ['run', '--rm', '--network', NETWORK, '--label', LABEL, '--cpus', '0.5',
                   '--memory', '256m', '--memory-swap', '256m', '--pids-limit', '32', '--read-only',
                   '--cap-drop', 'ALL', '--security-opt', 'no-new-privileges:true', '--tmpfs', '/tmp:size=16m',
                   '--log-opt', 'max-size=1m', '--log-opt', 'max-file=2',
                   '-e', 'PYTHONDONTWRITEBYTECODE=1', '-v', str(HERE) + ':/fixture:ro',
                   '-v', str(self.config_path) + ':/private/config.json:ro',
                   '-v', str(self.output) + ':/results']
        if detached:
            command += ['-d', '--name', 'component-protocol-' + detached]
            if detached == 'upstream':
                command += ['--network-alias', 'protocol-upstream']
        command += [self.image, 'python', *arguments]
        return docker(command)

    def control(self, action, run):
        return json.loads(self.python(['/fixture/integration.py', '_control', '--action', action,
                                      '--run', run, '--config', '/private/config.json']))

    def balances(self):
        return self.query(f'''SELECT u.quota, u.used_quota, u.request_count,
            t.remain_quota AS token_remain, t.used_quota AS token_used, c.used_quota AS channel_used
            FROM users u JOIN tokens t ON t.user_id=u.id JOIN channels c ON c.id={FIXTURE_ID}
            WHERE u.id={FIXTURE_ID} AND t.id={FIXTURE_ID}''')[0]

    def seed(self):
        existing = self.query(f'SELECT id, username FROM users WHERE id={FIXTURE_ID}')
        if existing:
            identities = self.query(f'''SELECT u.username, t.name AS token_name, c.name AS channel_name,
                t.key={sql_quote(self.config['api_key'])} AS token_matches,
                c.key={sql_quote(self.config['upstream_token'])} AS upstream_matches
                FROM users u JOIN tokens t ON t.user_id=u.id JOIN channels c ON c.id={FIXTURE_ID}
                WHERE u.id={FIXTURE_ID} AND t.id={FIXTURE_ID}''')
            if len(identities) != 1 or identities[0] != {'username': 'split-protocol', 'token_name': 'protocol-fixture',
                    'channel_name': 'protocol-fixture', 'token_matches': True, 'upstream_matches': True}:
                raise RuntimeError('fixture identity collision; nothing changed')
            return {'seeded': False, 'preserved_existing_balances': True}
        # PostgreSQL-specific operator deliberately seeds ONLY the isolated lab;
        # product database compatibility is verified separately on all three engines.
        api_key, upstream = sql_quote(self.config['api_key']), sql_quote(self.config['upstream_token'])
        now = int(time.time())
        self.sql(f'''BEGIN;
            INSERT INTO users (id,username,password,display_name,role,status,quota,used_quota,request_count,
                "group",aff_code,setting,auth_version,created_at)
            VALUES ({FIXTURE_ID},'split-protocol','!fixture-no-password-login','Protocol fixture',1,1,{INITIAL_QUOTA},0,0,
                'default','split-protocol','{{"billing_preference":"wallet_only"}}',1,{now});
            INSERT INTO tokens (id,user_id,key,status,name,created_time,accessed_time,expired_time,remain_quota,
                unlimited_quota,model_limits_enabled,model_limits,used_quota,"group",cross_group_retry,auto_groups)
            VALUES ({FIXTURE_ID},{FIXTURE_ID},{api_key},1,'protocol-fixture',{now},{now},-1,{INITIAL_QUOTA},false,false,'',0,'default',false,'');
            INSERT INTO channels (id,type,key,status,name,base_url,models,"group",used_quota,priority,weight,auto_ban,channel_info,setting,settings,other)
            VALUES ({FIXTURE_ID},1,{upstream},1,'protocol-fixture','http://protocol-upstream:8081','{MODEL}',
                'default',0,0,1,0,'{{}}','{{"responses_websocket_enabled":true}}','{{}}','');
            INSERT INTO abilities ("group",model,channel_id,enabled,priority,weight)
            VALUES ('default','{MODEL}',{FIXTURE_ID},true,0,1);
            INSERT INTO options (key,value) VALUES ('RequestTraceEnabled','true'),('LogConsumeEnabled','true')
            ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value;
            COMMIT;''')
        return {'seeded': True, 'fixture_id': FIXTURE_ID, 'expected_quota_per_request': EXPECTED_QUOTA,
                'load_fixture_before_starting_gateway': True}


def sql_quote(value):
    return "'" + value.replace("'", "''") + "'"


def control_request(config, action, gate=''):
    path = action + ('/' + gate if gate else '')
    request = urllib.request.Request('http://protocol-upstream:8081/control/' + path,
                                    method='GET' if action == 'status' else 'POST',
                                    headers={'Authorization': 'Bearer ' + config['control_token']})
    with urllib.request.urlopen(request, timeout=5) as response:
        return json.load(response)


def websocket_probe(target, config, gate, progress):
    host, port = target.split(':')
    with socket.create_connection((host, int(port)), timeout=1800) as connection:
        with connection.makefile('rwb', buffering=0) as stream:
            key = base64.b64encode(secrets.token_bytes(16)).decode()
            stream.write((f'GET /v1/responses HTTP/1.1\r\nHost: {target}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n'
                          f'Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n'
                          'Authorization: Bearer sk-' + config['api_key'] + '\r\n\r\n').encode())
            status = stream.readline().decode().strip()
            if ' 101 ' not in status:
                raise RuntimeError('WebSocket upgrade did not return 101')
            headers = {}
            while True:
                line = stream.readline()
                if line == b'\r\n':
                    break
                if not line:
                    raise EOFError('WebSocket upgrade incomplete')
                name, value = line.decode().split(':', 1)
                headers[name.lower()] = value.strip()
            expected = base64.b64encode(hashlib.sha1((key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').encode()).digest()).decode()
            if headers.get('sec-websocket-accept') != expected:
                raise RuntimeError('WebSocket accept mismatch')
            send_frame(stream, json.dumps({'type': 'response.create', 'model': MODEL, 'input': 'split-fixture:' + gate}), masked=True)
            content = ''
            while True:
                opcode, payload = read_frame(stream)
                if opcode == 9:
                    send_frame(stream, payload, 10, masked=True)
                    continue
                if opcode != 1:
                    raise RuntimeError('WebSocket closed before terminal response')
                event = json.loads(payload)
                if event.get('type') == 'response.output_text.delta':
                    content += event.get('delta', '')
                    progress('first_output')
                if event.get('type') == 'response.completed':
                    usage = event['response']['usage']
                    if content != 'fixture complete' or (usage['input_tokens'], usage['output_tokens']) != (1000, 100):
                        raise RuntimeError('WebSocket content or usage mismatch')
                    send_frame(stream, b'\x03\xe8', 8, masked=True)
                    return {'terminal': True, 'input_tokens': 1000, 'output_tokens': 100}
                if event.get('type') == 'error':
                    raise RuntimeError('WebSocket returned protocol error')


def http_probe(mode, target, config, gate, progress):
    body = {'model': MODEL, 'messages': [{'role': 'user', 'content': 'split-fixture:' + gate}], 'stream': mode == 'sse'}
    if mode == 'sse':
        body['stream_options'] = {'include_usage': True}
    request = urllib.request.Request('http://' + target + '/v1/chat/completions', data=json.dumps(body).encode(),
                                    headers={'Content-Type': 'application/json', 'Authorization': 'Bearer sk-' + config['api_key']})
    with urllib.request.urlopen(request, timeout=1800) as response:
        request_id = response.headers.get('X-Oneapi-Request-Id', '')
        if mode == 'json':
            body = json.load(response)
            usage = body['usage']
            content = body['choices'][0]['message']['content']
            done = True
        else:
            content, usage, done = '', {}, False
            for line in response:
                if not line.startswith(b'data:'):
                    continue
                payload = line[5:].strip()
                if payload == b'[DONE]':
                    done = True
                    break
                event = json.loads(payload)
                for choice in event.get('choices', []):
                    delta = choice.get('delta', {}).get('content', '')
                    content += delta
                    if delta:
                        progress('first_output')
                if event.get('usage'):
                    usage = event['usage']
        if not done or content != 'fixture complete' or (usage.get('prompt_tokens'), usage.get('completion_tokens')) != (1000, 100):
            raise RuntimeError('HTTP content, terminal event, or usage mismatch')
        return {'terminal': True, 'input_tokens': 1000, 'output_tokens': 100, 'request_id': request_id}


def worker(args, config):
    output = Path('/results') / (args.run + '.json')
    state = {'run': args.run, 'target': args.target, 'started_at': int(time.time()), 'modes': {}, 'finished': False}
    lock = threading.Lock()

    def probe(mode):
        def progress(stage):
            with lock:
                state['modes'][mode] = {'stage': stage}
                private_json(output, state)
        progress('connecting')
        try:
            gate = args.run + '-' + mode
            result = websocket_probe(args.target, config, gate, progress) if mode == 'ws' else http_probe(mode, args.target, config, gate, progress)
            result.update(stage='complete', ok=True)
        except Exception as error:
            result = {'stage': 'failed', 'ok': False, 'error_type': type(error).__name__}
        with lock:
            state['modes'][mode] = result
            private_json(output, state)
    with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
        list(pool.map(probe, MODES))
    state['finished'] = True
    state['finished_at'] = int(time.time())
    private_json(output, state)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['seed', 'start-mock', 'start', 'status', 'release', 'assert', '_control', '_worker'])
    parser.add_argument('--run', default='roll-one')
    parser.add_argument('--target', choices=TARGETS, default='edge:8080')
    parser.add_argument('--config')
    parser.add_argument('--action', dest='control_action', choices=['hold', 'release', 'status'])
    parser.add_argument('--without-traces', action='store_true')
    args = parser.parse_args()
    if not re.fullmatch(r'[a-z0-9_-]{1,60}', args.run):
        raise ValueError('run must have 1-60 lowercase safe characters')
    if args.action.startswith('_'):
        config = json.loads(Path(args.config).read_text())
        if args.action == '_worker':
            worker(args, config)
        elif args.control_action == 'status':
            all_gates = control_request(config, 'status')
            print(json.dumps({mode: all_gates.get(args.run + '-' + mode) for mode in MODES}))
        else:
            for mode in MODES:
                control_request(config, args.control_action, args.run + '-' + mode)
            print(json.dumps({'ok': True}))
        return
    lab = Lab()
    baseline_path = lab.output / (args.run + '.baseline.json')
    result_path = lab.output / (args.run + '.json')
    if args.action == 'seed':
        print(json.dumps(lab.seed()))
    elif args.action == 'start-mock':
        lab.python(['/fixture/mock_upstream.py', '--config', '/private/config.json'], detached='upstream')
        print(json.dumps({'started': 'protocol-upstream', 'network': NETWORK, 'public_ports': []}))
    elif args.action == 'start':
        if baseline_path.exists() or result_path.exists():
            raise RuntimeError('run already exists; use a new run name, never reset accounting')
        for previous in lab.output.glob('*.baseline.json'):
            previous_result = previous.with_name(previous.name.removesuffix('.baseline.json') + '.json')
            if not previous_result.exists() or not json.loads(previous_result.read_text()).get('finished'):
                raise RuntimeError('finish the preceding held run before starting another accounting interval')
        baseline = {'balances': lab.balances(), 'log_id': lab.query('SELECT COALESCE(MAX(id),0) AS id FROM logs', True)[0]['id']}
        private_json(baseline_path, baseline)
        lab.control('hold', args.run)
        lab.python(['/fixture/integration.py', '_worker', '--run', args.run, '--target', args.target,
                    '--config', '/private/config.json'], detached=args.run)
        print(json.dumps({'started': args.run, 'expected_requests': 3, 'expected_quota': 3 * EXPECTED_QUOTA}))
    elif args.action in {'status', 'release'}:
        gates = lab.control('status' if args.action == 'status' else 'release', args.run)
        client = json.loads(result_path.read_text()) if result_path.exists() else None
        print(json.dumps({'upstream': gates, 'client': client}, sort_keys=True))
    else:
        baseline = json.loads(baseline_path.read_text())
        result = json.loads(result_path.read_text())
        if not result.get('finished') or not all(result['modes'].get(mode, {}).get('ok') for mode in MODES):
            raise RuntimeError('protocol probes have not completed successfully; inspect status')
        gates = lab.control('status', args.run)
        if not all(gate and gate['completed'] and not gate['failed'] and gate['calls'] == 1 for gate in gates.values()):
            raise RuntimeError('upstream request count or completion mismatch')
        logs = lab.query(f'''SELECT id,type,quota,prompt_tokens,completion_tokens,other,request_id FROM logs
                            WHERE token_id={FIXTURE_ID} AND id>{int(baseline['log_id'])} ORDER BY id''', True)
        if len(logs) != 3 or any((row['type'], row['quota'], row['prompt_tokens'], row['completion_tokens']) != (2, EXPECTED_QUOTA, 1000, 100) for row in logs):
            raise RuntimeError('expected exactly three correctly charged consume logs and no error/refund records')
        before, after = baseline['balances'], lab.balances()
        delta = {key: after[key] - before[key] for key in before}
        charge = len(MODES) * EXPECTED_QUOTA
        expected = {'quota': -charge, 'used_quota': charge, 'request_count': len(MODES),
                    'token_remain': -charge, 'token_used': charge, 'channel_used': charge}
        if delta != expected:
            raise RuntimeError('accounting delta mismatch: ' + json.dumps(delta, sort_keys=True))
        http_request_ids = {result['modes'][mode]['request_id'] for mode in ('sse', 'json')}
        if len(http_request_ids) != 2 or not all(http_request_ids):
            raise RuntimeError('HTTP probes must retain two distinct gateway request IDs')
        http_logs = [row for row in logs if row['request_id'] in http_request_ids]
        if len(http_logs) != 2:
            raise RuntimeError('HTTP request IDs must each resolve to exactly one consume log')
        # Existing Responses WebSocket handling settles each response.create but
        # does not enter the HTTP request-trace collector. Preserve and expose
        # that baseline boundary instead of pretending to verify WS body capture.
        trace_ids = [json.loads(row['other']).get('admin_info', {}).get('trace_id', '') for row in http_logs]
        traces = []
        if not args.without_traces:
            if len(set(trace_ids)) != 2 or not all(trace_ids):
                raise RuntimeError('HTTP consume logs must reference two distinct request traces')
            quoted = ','.join(sql_quote(value) for value in trace_ids)
            traces = lab.query(f'''SELECT trace_id, direction, count(*) AS rows FROM request_traces
                                  WHERE trace_id IN ({quoted}) GROUP BY trace_id,direction''', True)
            for trace_id in trace_ids:
                directions = {row['direction'] for row in traces if row['trace_id'] == trace_id}
                if directions != {'client_request', 'upstream_request', 'upstream_response', 'client_response'} or any(
                        row['rows'] != 1 for row in traces if row['trace_id'] == trace_id):
                    raise RuntimeError('request trace has not drained all four directions')
        report = {'run': args.run, 'pass': True, 'checked_at': int(time.time()), 'requests': 3,
                  'quota_delta': delta, 'logs': [row['id'] for row in logs], 'trace_rows': len(traces),
                  'traces_required': not args.without_traces, 'websocket_body_trace': 'not_collected_by_existing_relay'}
        private_json(lab.output / (args.run + '.assertion.json'), report)
        print(json.dumps(report, sort_keys=True))


if __name__ == '__main__':
    try:
        main()
    except Exception as error:
        if isinstance(error, RuntimeError):
            print(str(error), file=sys.stderr)
        else:
            print('private fixture failed: ' + type(error).__name__, file=sys.stderr)
        raise SystemExit(1)
