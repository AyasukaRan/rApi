#!/usr/bin/env python3
"""Real candidate synchronization checks, restricted to disposable host-120 stores."""
import argparse
import base64
import gzip
import hashlib
import hmac
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import secrets
import socket
import stat
import threading
import time

from integration import ROOT, HERE, NETWORK, LABEL, docker, private_json, sql_quote

PREFIX = 'component-sync-fixture'
PEER = 'sync-fixture-sat'
USER = 970001
PATH = '/internal/satellite/sync'
STORES = {'receiver': 'component_sync_fixture', 'sender': 'component_sync_source'}
REDIS = {'receiver': 6, 'sender': 7}


def signature(secret, purpose, endpoint, timestamp, nonce, body):
    message = '\n'.join((purpose, endpoint, PEER, timestamp, nonce, hashlib.sha256(body).hexdigest()))
    return hmac.new(secret.encode(), message.encode(), hashlib.sha256).hexdigest()


def local_request(path, body=None, headers=None, port=3002):
    connection = http.client.HTTPConnection('127.0.0.1', port, timeout=10)
    try:
        connection.request('POST' if body is not None else 'GET', path, body=body, headers=headers or {})
        response = connection.getresponse()
        return response.status, dict(response.getheaders()), response.read()
    finally:
        connection.close()


class AckProxy(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, config):
        super().__init__(('127.0.0.1', 3002), ProxyHandler)
        self.config = config
        self.condition = threading.Condition()
        self.state = {'hold': False, 'drop': 0, 'held': 0, 'forwarded': 0, 'dropped': 0,
                      'delivered': 0, 'last_mode': '', 'last_status': 0}

    def handle_error(self, request, client_address):
        pass


class ProxyHandler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def log_message(self, *_):
        pass

    def respond(self, status, body, headers=None):
        self.send_response(status)
        for key, value in (headers or {}).items():
            if key.lower() not in {'content-length', 'transfer-encoding', 'connection'}:
                self.send_header(key, value)
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)
        self.wfile.flush()

    def do_GET(self):
        self.do_POST()

    def do_POST(self):
        size = int(self.headers.get('Content-Length', 0))
        if size > 2**20:
            self.respond(413, b'')
            return
        body = self.rfile.read(size)
        if self.path == '/__fixture/control':
            if not hmac.compare_digest(self.headers.get('Authorization', ''), 'Bearer ' + self.server.config['control']):
                self.respond(401, b'')
                return
            with self.server.condition:
                if body:
                    change = json.loads(body)
                    self.server.state['hold'] = bool(change.get('hold', False))
                    self.server.state['drop'] = int(change.get('drop', 0))
                    self.server.condition.notify_all()
                data = json.dumps(self.server.state).encode()
            self.respond(200, data, {'Content-Type': 'application/json'})
            return
        if self.path != PATH:
            self.respond(404, b'')
            return
        forwarded = {key: value for key, value in self.headers.items() if key.lower() not in {'host', 'connection', 'content-length'}}
        status, headers, response = local_request(PATH, body, forwarded, 3000)
        decoded = gzip.decompress(body) if self.headers.get('Content-Encoding') == 'gzip' else body
        mode = json.loads(decoded).get('mode', '')
        with self.server.condition:
            state = self.server.state
            state.update(forwarded=state['forwarded'] + 1, last_mode=mode, last_status=status)
            if status == 200 and state['hold']:
                state['held'] += 1
                self.server.condition.notify_all()
                deadline = time.monotonic() + 45
                while state['hold'] and time.monotonic() < deadline:
                    self.server.condition.wait(deadline - time.monotonic())
                state['held'] -= 1
            drop = status == 200 and state['drop'] > 0
            if drop:
                state['drop'] -= 1
                state['dropped'] += 1
            elif status == 200:
                state['delivered'] += 1
        if drop:
            self.close_connection = True
            return
        self.respond(status, response, headers)


class Fixture:
    def __init__(self):
        if socket.gethostname() != 'nec8' or os.geteuid() != 0 or not HERE.is_relative_to(ROOT / 'source') or ROOT.is_symlink():
            raise RuntimeError('sync experiment is restricted to the isolated source on host nec8')
        env_path = ROOT / 'lab.env'
        if env_path.is_symlink() or not stat.S_ISREG(env_path.stat().st_mode) or env_path.stat().st_mode & 0o077:
            raise RuntimeError('lab.env must remain private')
        self.env = dict(line.split('=', 1) for line in env_path.read_text().splitlines() if line)
        network = json.loads(docker(['network', 'inspect', NETWORK]))[0]
        if not network.get('Internal') or network.get('Labels', {}).get('io.new-api.experiment') != 'component-split-120':
            raise RuntimeError('expected owned private lab network')
        self.pg = self.dependency('postgres')
        self.redis = self.dependency('redis')
        self.directory = ROOT / 'sync-fixture'
        self.directory.mkdir(mode=0o700, exist_ok=True)
        self.config_path = self.directory / 'private.json'
        if not self.config_path.exists():
            private_json(self.config_path, {key: secrets.token_hex(32) for key in ('sync_secret', 'session', 'crypto', 'control')})
        if self.config_path.is_symlink() or self.config_path.stat().st_mode & 0o077:
            raise RuntimeError('sync fixture credentials must remain private')
        self.config = json.loads(self.config_path.read_text())
        image = json.loads(docker(['image', 'inspect', 'new-api:component-split-r1']))[0]
        self.image = image['Id']
        self.report = {'started_at': int(time.time()), 'image': self.image, 'checks': [], 'stores': STORES, 'redis': REDIS}

    def dependency(self, service):
        ids = docker(['ps', '-q', '--filter', 'label=' + LABEL,
                      '--filter', 'label=com.docker.compose.project=' + NETWORK,
                      '--filter', 'label=com.docker.compose.service=' + service]).splitlines()
        if len(ids) != 1:
            raise RuntimeError('expected one owned isolated ' + service)
        item = json.loads(docker(['inspect', ids[0]]))[0]
        if item['HostConfig'].get('PortBindings') or set(item['NetworkSettings']['Networks']) != {NETWORK}:
            raise RuntimeError('isolated dependency network mismatch')
        return ids[0]

    def sql(self, role, statement, log=False):
        database = STORES[role] + ('_logs' if log else '')
        return docker(['exec', '-i', self.pg, 'psql', '-X', '-A', '-t', '-q', '-U', 'component',
                       '-d', database, '-v', 'ON_ERROR_STOP=1'], statement)

    def query(self, role, query, log=False):
        return json.loads(self.sql(role, "SELECT COALESCE(json_agg(row_to_json(q)),'[]'::json) FROM (" + query + ') q;', log))

    def check(self, name, **details):
        self.report['checks'].append({'check': name, 'pass': True, **details})
        private_json(self.directory / 'report.json', self.report)
        print(json.dumps({'check': name, 'pass': True}), flush=True)

    def app_env(self, role, component, lane=''):
        values = {'SQL_DSN': 'postgres://component:' + self.env['LAB_DB_PASSWORD'] + '@postgres:5432/' + STORES[role] + '?sslmode=disable',
                  'LOG_SQL_DSN': 'postgres://component:' + self.env['LAB_DB_PASSWORD'] + '@postgres:5432/' + STORES[role] + '_logs?sslmode=disable',
                  'REDIS_CONN_STRING': 'redis://redis:6379/' + str(REDIS[role]), 'APP_COMPONENT': component,
                  'SYNC_LANE': lane, 'BATCH_UPDATE_ENABLED': 'false', 'MEMORY_CACHE_ENABLED': 'true',
                  'SESSION_SECRET': self.config['session'], 'CRYPTO_SECRET': self.config['crypto'],
                  'NODE_NAME': PEER if role == 'sender' else 'sync-fixture-primary', 'GOMAXPROCS': '1',
                  'GOMEMLIMIT': '256MiB', 'PORT': '3001' if role == 'sender' else '3000', 'DEFAULT_LANGUAGE': 'en',
                  'TRACE_HANDOFF_DIR': '/data/trace-handoff',
                  'ERROR_LOG_ENABLED': 'true', 'SATELLITE_SYNC_NODES': json.dumps({PEER: self.config['sync_secret']})}
        if role == 'sender' and component != 'migrate':
            values.update(SATELLITE_ROLE='satellite', SATELLITE_NODE_ID=PEER, SATELLITE_SYNC_SECRET=self.config['sync_secret'],
                          SATELLITE_SYNC_URL='http://127.0.0.1:3002', SATELLITE_TRACE_SYNC_URL='http://127.0.0.1:3002')
        path = self.directory / (role + '.env')
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, 'w') as output:
            output.write(''.join(key + '=' + value + '\n' for key, value in values.items()))
        return path

    def stop(self, role):
        name = PREFIX + '-' + role
        found = docker(['ps', '-aq', '--filter', 'name=^/' + name + '$']).splitlines()
        if not found:
            return
        item = json.loads(docker(['inspect', name]))[0]
        if item['Config'].get('Labels', {}).get('io.new-api.sync-fixture') != PREFIX:
            raise RuntimeError('refusing to operate an unowned container')
        if item['State']['Running']:
            docker(['kill', '--signal', 'TERM', name])
            self.wait(lambda: not json.loads(docker(['inspect', name]))[0]['State']['Running'], role + ' graceful exit', 60)
        item = json.loads(docker(['inspect', name]))[0]
        if item['State']['ExitCode'] != 0:
            raise RuntimeError('isolated ' + role + ' exited unsuccessfully; inspect its private logs')
        docker(['rm', name])

    def app(self, role, component, lane='', wait_ready=True):
        name = PREFIX + '-' + role
        directory = self.directory / role
        directory.mkdir(mode=0o700, exist_ok=True)
        arguments = ['run', '-d', '--name', name, '--label', LABEL, '--label', 'io.new-api.sync-fixture=' + PREFIX,
                     '--cpus', '0.5', '--memory', '512m', '--memory-swap', '512m', '--pids-limit', '128',
                     '--security-opt', 'no-new-privileges:true', '--cap-drop', 'ALL', '--log-opt', 'max-size=2m',
                     '--log-opt', 'max-file=2', '--network', NETWORK if component == 'migrate' else 'container:' + PREFIX + '-proxy',
                     '--env-file', str(self.app_env(role, component, lane)), '-v', str(directory) + ':/data', self.image, '--log-dir=']
        docker(arguments)
        if component == 'migrate':
            self.wait(lambda: not json.loads(docker(['inspect', name]))[0]['State']['Running'], role + ' migration', 120)
            self.stop(role)
        elif wait_ready:
            self.wait(lambda: self.client({'action': 'health', 'port': 3001 if role == 'sender' else 3000})['status'] == 200,
                      role + ' readiness', 60)

    def client(self, command):
        path = self.directory / ('command-' + secrets.token_hex(4) + '.json')
        private_json(path, command)
        try:
            return json.loads(docker(['exec', PREFIX + '-proxy', 'python', '/fixture/sync_integration.py', '_client',
                                      '--command', '/state/' + path.name], timeout=15))
        finally:
            path.unlink(missing_ok=True)

    def control(self, **changes):
        return self.client({'action': 'control', 'changes': changes if changes else None})

    def wait(self, condition, description, timeout=25):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                if condition():
                    return
            except (RuntimeError, ValueError, KeyError, IndexError):
                pass
            time.sleep(0.25)
        raise RuntimeError('timed out waiting for ' + description)

    def signed(self, payload, **options):
        # The private command writer sorts object keys. Keep the wire JSON as
        # a string so receipt replay retains the exact original event bytes.
        return self.client({'action': 'signed', 'body_json': json.dumps(payload, separators=(',', ':')), **options})

    def count(self, role, table, where='true', log=False):
        return self.query(role, 'SELECT count(*) AS n FROM ' + table + ' WHERE ' + where, log)[0]['n']

    def prepare(self):
        if self.count_database_tables():
            raise RuntimeError('sync fixture stores are not empty; preserve previous evidence rather than reset them')
        for index in REDIS.values():
            if docker(['exec', self.redis, 'redis-cli', '-n', str(index), 'DBSIZE']) != '0':
                raise RuntimeError('reserved sync Redis database is not empty')
        for role in STORES:
            self.app(role, 'migrate')
        self.sql('receiver', f'''INSERT INTO users (id,username,password,display_name,role,status,quota,used_quota,request_count,"group",aff_code,setting,auth_version)
          VALUES ({USER},'sync-fixture','!fixture-no-login','Sync fixture',1,1,100000,0,0,'default','sync-fixture','{{}}',1);
          INSERT INTO options (key,value) VALUES ('SystemName','sync-fixture-one') ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value;''')
        self.check('four_separate_stores_migrated', redis_databases=[6, 7])

    def count_database_tables(self):
        return sum(self.query(role, "SELECT count(*) AS n FROM information_schema.tables WHERE table_schema='public'", log)[0]['n']
                   for role in STORES for log in (False, True))

    def start_proxy(self):
        docker(['run', '-d', '--name', PREFIX + '-proxy', '--label', LABEL, '--label', 'io.new-api.sync-fixture=' + PREFIX,
                '--network', NETWORK, '--cpus', '0.25', '--memory', '128m', '--memory-swap', '128m', '--pids-limit', '32',
                '--read-only', '--cap-drop', 'ALL', '--security-opt', 'no-new-privileges:true', '--tmpfs', '/tmp:size=16m',
                '--log-opt', 'max-size=1m', '--log-opt', 'max-file=2', '-e', 'PYTHONDONTWRITEBYTECODE=1',
                '-v', str(HERE) + ':/fixture:ro', '-v', str(self.directory) + ':/state', self.env['LAB_PYTHON_IMAGE'],
                'python', '/fixture/sync_integration.py', '_proxy'])
        self.wait(lambda: 'forwarded' in self.control(), 'ACK proxy', 10)

    def security(self, lane):
        # Signed empty messages avoid creating unrelated rows while checking
        # the receiver boundary. A durable nonce is reused exactly once.
        payload = {'version': 1, 'mode': lane}
        nonce, timestamp = secrets.token_hex(24), str(int(time.time()))
        first = self.signed(payload, nonce=nonce, timestamp=timestamp)
        if first['status'] != 200 or not first.get('verified'):
            raise RuntimeError(lane + ' signed response verification failed')
        if self.signed(payload, nonce=nonce, timestamp=timestamp)['status'] != 409:
            raise RuntimeError(lane + ' nonce replay was accepted')
        if self.signed(payload, bad_signature=True)['status'] != 401:
            raise RuntimeError(lane + ' invalid signature was accepted')
        if self.signed(payload, timestamp=str(int(time.time()) - 120))['status'] != 401:
            raise RuntimeError(lane + ' expired signature was accepted')
        for wrong in ({'config', 'logs', 'traces'} - {lane}):
            if self.signed({'version': 1, 'mode': wrong})['status'] != 400:
                raise RuntimeError(lane + ' accepted another lane')
        self.check(lane + '_signed_response_wrong_lane_expiry_and_durable_replay')

    def config_cycle(self):
        self.app('receiver', 'sync', 'config')
        self.security('config')
        self.app('sender', 'sync', 'config')
        self.wait(lambda: self.query('sender', "SELECT value FROM options WHERE key='SystemName'")[0]['value'] == 'sync-fixture-one', 'initial real config apply')
        self.stop('sender')
        delta = {'entity': 'user', 'entity_id': USER, 'generation': 0, 'revision': 1,
                 'quota_delta': -105, 'used_quota_delta': 105, 'request_count_delta': 1}
        payload = {'version': 1, 'mode': 'config', 'accounting': [delta]}
        self.control(hold=True, drop=1)
        # Seed the durable result of a synthetic local charge, not a relay call.
        # The real sender must transmit this existing journal and reconcile ACKs.
        self.sql('sender', f'''BEGIN;
            UPDATE users SET quota=quota-105,used_quota=used_quota+105,request_count=request_count+1 WHERE id={USER};
            UPDATE satellite_accounting_states SET revision=1,quota_delta=-105,used_quota_delta=105,request_count_delta=1
            WHERE node_id='{PEER}' AND entity='user' AND entity_id={USER} AND generation=0;
            COMMIT;''')
        self.sql('receiver', "UPDATE options SET value='sync-fixture-two' WHERE key='SystemName';")
        self.app('sender', 'sync', 'config', wait_ready=False)
        self.wait(lambda: self.control()['held'] == 1, 'config response held', 20)
        wallet = self.query('receiver', f'SELECT quota,used_quota,request_count FROM users WHERE id={USER}')[0]
        if wallet != {'quota': 99895, 'used_quota': 105, 'request_count': 1}:
            raise RuntimeError('cumulative accounting did not commit exactly once before ACK')
        if self.query('sender', "SELECT value FROM options WHERE key='SystemName'")[0]['value'] != 'sync-fixture-one':
            raise RuntimeError('sender applied a config before receiving its response')
        self.control(hold=False, drop=1)
        self.wait(lambda: self.query('sender', "SELECT value FROM options WHERE key='SystemName'")[0]['value'] == 'sync-fixture-two', 'config retry commits snapshot', 25)
        if self.control()['dropped'] != 1:
            raise RuntimeError('config ACK loss was not exercised')
        if self.query('receiver', f'SELECT quota,used_quota,request_count FROM users WHERE id={USER}')[0] != wallet:
            raise RuntimeError('config reload changed already acknowledged accounting')
        for _ in range(2):
            answer = self.signed(payload)
            if answer['status'] != 200 or not answer.get('verified'):
                raise RuntimeError('signed accounting replay failed')
        if self.query('sender', f'SELECT quota,used_quota,request_count FROM users WHERE id={USER}')[0] != wallet:
            raise RuntimeError('sender config reconciliation changed its local charge')
        self.check('real_config_sender_retries_lost_response_and_commits_once', wallet=wallet)
        self.stop('sender')
        self.stop('receiver')

    def event_cycle(self, lane, resume=False):
        kind, source_id = ('log', 101) if lane == 'logs' else ('trace', 201)
        now = int(time.time())
        if resume:
            if lane != 'logs':
                raise RuntimeError('only the retained first log assertion can be resumed')
            retained = self.query('receiver', "SELECT created_at FROM logs WHERE request_id='sync-fixture-log'", True)
            if len(retained) != 1 or self.count('sender', 'satellite_log_outboxes', 'id=101', True) != 0:
                raise RuntimeError('retained log state does not match the completed sender retry')
            now = retained[0]['created_at']
        if kind == 'log':
            payload = {'id': source_id, 'user_id': USER, 'created_at': now, 'type': 2, 'quota': 105,
                       'prompt_tokens': 1000, 'completion_tokens': 100, 'username': 'sync-fixture', 'model_name': 'synthetic',
                       'group': 'default', 'request_id': 'sync-fixture-log', 'other': '{}'}
            if not resume:
                self.sql('sender', f'''INSERT INTO logs(id,user_id,created_at,type,quota,prompt_tokens,completion_tokens,username,model_name,"group",request_id,other)
                    VALUES(101,{USER},{now},2,105,1000,100,'sync-fixture','synthetic','default','sync-fixture-log','{{}}');''', True)
        else:
            trace_body = 'private synthetic trace content\n' * 512
            payload = {'id': source_id, 'trace_id': 'sync-fixture-trace', 'seq': 0, 'attempt': 0, 'direction': 'client_request',
                       'created_at': now, 'request_id': 'sync-fixture-log', 'format': 'openai', 'method': 'POST',
                       'url': '/v1/chat/completions', 'status': 200, 'headers': '{}', 'body': trace_body,
                       'body_size': len(trace_body.encode()), 'body_encoding': '', 'payload_user_id': USER}
            self.sql('sender', f'''INSERT INTO request_traces(id,trace_id,seq,attempt,direction,created_at,request_id,format,method,url,status,headers,body,body_size,body_encoding)
                VALUES(201,'sync-fixture-trace',0,0,'client_request',{now},'sync-fixture-log','openai','POST','/v1/chat/completions',200,'{{}}',{sql_quote(trace_body)},{len(trace_body.encode())},'');''', True)
        encoded = json.dumps(payload, separators=(',', ':'))
        if not resume:
            self.sql('sender', f'''INSERT INTO satellite_log_outboxes(id,kind,source_id,payload,created_at,priority)
                     VALUES({source_id},{sql_quote(kind)},{sql_quote(str(source_id))},{sql_quote(encoded)},{now},-1);''', True)
        component = 'trace' if lane == 'traces' else 'sync'
        self.app('receiver', component, '' if lane == 'traces' else lane)
        where = "source_node='" + PEER + "' AND kind='" + kind + "' AND source_id='" + str(source_id) + "'"
        if not resume:
            self.security(lane)
            before = self.control()
            self.control(hold=True, drop=1)
            self.app('sender', component, '' if lane == 'traces' else lane)
            self.wait(lambda: self.control()['held'] == 1, lane + ' response held')
            if self.count('receiver', 'satellite_log_receipts', where, True) != 1:
                raise RuntimeError(lane + ' receiver did not commit its receipt before ACK')
            if self.count('sender', 'satellite_log_outboxes', 'id=' + str(source_id), True) != 1:
                raise RuntimeError(lane + ' sender removed its outbox without ACK')
            # Stop while ACK is withheld, then restart the actual sender from
            # the same databases. Durable outbox must survive that boundary.
            self.stop('sender')
            self.control(hold=False, drop=1)
            self.app('sender', component, '' if lane == 'traces' else lane)
            self.wait(lambda: self.count('sender', 'satellite_log_outboxes', 'id=' + str(source_id), True) == 0, lane + ' valid ACK cleanup')
            state = self.control()
            if state['dropped'] <= before['dropped'] or state['forwarded'] < before['forwarded'] + 2:
                raise RuntimeError(lane + ' uncertain-response retry was not observed')
            self.check(lane + '_real_sender_restart_and_lost_ack_before_manual_replay',
                       forwarded=state['forwarded'] - before['forwarded'], dropped=state['dropped'] - before['dropped'])
        if self.count('receiver', 'satellite_log_receipts', where, True) != 1:
            raise RuntimeError(lane + ' replay duplicated its receipt')
        # Re-send the same event with a new transport nonce, then a conflicting
        # payload under the same source identity. Only the first content survives.
        event = {'id': source_id, 'kind': kind, 'source_id': str(source_id), 'payload': payload}
        answer = self.signed({'version': 1, 'mode': lane, 'events': [event]})
        if answer['status'] != 200 or answer.get('acknowledged') != [source_id]:
            raise RuntimeError(lane + ' idempotent event replay was not acknowledged')
        changed = dict(payload)
        changed['quota' if kind == 'log' else 'body'] = 106 if kind == 'log' else 'conflicting content'
        conflict = {**event, 'payload': changed}
        if self.signed({'version': 1, 'mode': lane, 'events': [conflict]})['status'] != 409:
            raise RuntimeError(lane + ' conflicting identity was accepted')
        if kind == 'log':
            rows = self.query('receiver', "SELECT quota,prompt_tokens,completion_tokens FROM logs WHERE request_id='sync-fixture-log'", True)
            if rows != [{'quota': 105, 'prompt_tokens': 1000, 'completion_tokens': 100}]:
                raise RuntimeError('log replay changed quantity or duplicated the row')
            projection = self.query('receiver', f'SELECT SUM(count) AS n,SUM(quota) AS quota FROM quota_data WHERE user_id={USER}')
            if projection != [{'n': 1, 'quota': 105}]:
                raise RuntimeError('separate log/main projection duplicated consumption')
        else:
            if self.count('sender', 'request_traces', 'id=' + str(source_id), True) != 0:
                raise RuntimeError('acknowledged successful source trace was not removed')
            rows = self.query('receiver', "SELECT body,body_encoding,body_size FROM request_traces WHERE trace_id='sync-fixture-trace'", True)
            if len(rows) != 1:
                raise RuntimeError('trace replay duplicated its row')
            row = rows[0]
            body = row['body'].encode()
            if row['body_encoding'] == 'chunks_v1':
                manifest = json.loads(row['body'])
                chunks = self.query('receiver', 'SELECT digest,data FROM request_trace_payload_chunks WHERE owner=' + sql_quote(manifest['owner']) + ' AND bucket=' + str(manifest['bucket']), True)
                by_digest = {chunk['digest']: gzip.decompress(base64.b64decode(chunk['data'])) for chunk in chunks}
                body = b''.join(by_digest[digest] for digest in manifest['chunks'])
                if hashlib.sha256(body).hexdigest() != manifest['digest']:
                    raise RuntimeError('trace manifest digest mismatch')
            if body != trace_body.encode() or row['body_size'] != len(body):
                raise RuntimeError('trace reconstruction differs from its original content')
        wallet = self.query('receiver', f'SELECT quota,used_quota,request_count FROM users WHERE id={USER}')[0]
        if wallet != {'quota': 99895, 'used_quota': 105, 'request_count': 1}:
            raise RuntimeError('model log/trace delivery charged accounting a second time')
        self.check(lane + '_real_sender_restart_lost_ack_exact_receipt_and_source_queue_cleanup')
        self.stop('sender')
        self.stop('receiver')

    def run(self, resume_logs=False):
        if resume_logs:
            retained = json.loads((self.directory / 'report.json').read_text())
            expected = ['four_separate_stores_migrated', 'config_signed_response_wrong_lane_expiry_and_durable_replay',
                        'real_config_sender_retries_lost_response_and_commits_once',
                        'logs_signed_response_wrong_lane_expiry_and_durable_replay']
            if [item['check'] for item in retained.get('checks', [])] != expected or retained.get('image') != self.image:
                raise RuntimeError('retained report is not the precise interrupted first-round fixture')
            self.report = retained
            self.report['resumed_at'] = int(time.time())
            self.report['resumed_reason'] = 'preserve original log payload bytes across private command serialization'
        else:
            self.prepare()
        self.start_proxy()
        try:
            if not resume_logs:
                self.config_cycle()
            self.event_cycle('logs', resume=resume_logs)
            self.event_cycle('traces')
            self.report.update(pass_=True, finished_at=int(time.time()))
            self.check('all_candidate_sync_checks_complete_no_public_ports')
        finally:
            try:
                self.control(hold=False, drop=0)
            except RuntimeError:
                pass
            for role in ('sender', 'receiver'):
                self.stop(role)
            # Python's default SIGTERM is an intentional signal exit; remove
            # only this labeled fixture after all candidate apps have exited.
            name = PREFIX + '-proxy'
            item = json.loads(docker(['inspect', name]))[0]
            if item['Config'].get('Labels', {}).get('io.new-api.sync-fixture') != PREFIX:
                raise RuntimeError('ACK proxy ownership mismatch')
            docker(['stop', '-t', '5', name])
            docker(['rm', name])


def client(command, config):
    if command['action'] == 'health':
        try:
            status, _, _ = local_request('/internal/health', port=command['port'])
        except OSError:
            status = 0
        return {'status': status}
    if command['action'] == 'control':
        change = command.get('changes')
        status, _, body = local_request('/__fixture/control', json.dumps(change).encode() if change is not None else None,
                                       {'Authorization': 'Bearer ' + config['control']})
        if status != 200:
            raise RuntimeError('ACK proxy control failed')
        return json.loads(body)
    body = command['body_json'].encode()
    timestamp, nonce = command.get('timestamp', str(int(time.time()))), command.get('nonce', secrets.token_hex(24))
    headers = {'X-Satellite-Node': PEER, 'X-Satellite-Time': timestamp, 'X-Satellite-Nonce': nonce,
               'Content-Type': 'application/json', 'Content-Encoding': 'gzip', 'Accept-Encoding': 'gzip',
               'X-Satellite-Authorization': signature(config['sync_secret'], 'admission', PATH, timestamp, nonce, b''),
               'X-Satellite-Signature': signature(config['sync_secret'], 'request', PATH, timestamp, nonce, body)}
    if command.get('bad_signature'):
        headers['X-Satellite-Signature'] = '0' * 64
    status, response_headers, response_body = local_request(PATH, gzip.compress(body, mtime=0), headers, 3000)
    if status != 200:
        return {'status': status}
    lower = {key.lower(): value for key, value in response_headers.items()}
    if lower.get('content-encoding') == 'gzip':
        response_body = gzip.decompress(response_body)
    expected = signature(config['sync_secret'], 'response', PATH, timestamp, nonce, response_body)
    verified = hmac.compare_digest(expected, lower.get('x-satellite-signature', ''))
    decoded = json.loads(response_body)
    return {'status': status, 'verified': verified, 'acknowledged': decoded.get('acknowledged'),
            'config_digest': (decoded.get('config') or {}).get('digest', '')}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['run', 'resume-logs', '_proxy', '_client'])
    parser.add_argument('--command')
    args = parser.parse_args()
    if args.action in {'run', 'resume-logs'}:
        Fixture().run(resume_logs=args.action == 'resume-logs')
        return
    config = json.loads(Path('/state/private.json').read_text())
    if args.action == '_proxy':
        AckProxy(config).serve_forever()
    else:
        print(json.dumps(client(json.loads(Path(args.command).read_text()), config), sort_keys=True))


if __name__ == '__main__':
    try:
        main()
    except Exception as error:
        # Avoid echoing credentials, signed config snapshots or SQL statements.
        print(str(error) if isinstance(error, RuntimeError) else 'sync fixture failed: ' + type(error).__name__, flush=True)
        raise SystemExit(1)
