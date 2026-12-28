#!/usr/bin/env python3
"""Home app-only rolling release. Default: read-only preflight; --apply resumes a private journal."""
import argparse
import copy
import datetime
import fcntl
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import sys
import time
import urllib.request
import urllib.parse

import frontend_operations

PROJECT = Path('/data/new-api-ran')
COMPOSE, ENV = PROJECT / 'compose.yaml', PROJECT / '.env'
EDGE_CONFIG = Path('/data/new-api-ran-edge/target.current.conf')
EDGE_TEMPLATE = Path('/data/new-api-ran-edge/conf/target-active.conf')
APP, BRIDGE = 'new-api-ran-app', 'new-api-ran-bridge'
DB, CACHE, EDGE = 'new-api-ran-postgres', 'new-api-ran-redis', 'new-api-ran-edge110'
NETWORK = 'new-api-ran'
APPLICATION_NETWORK = 'new-api-ran-v2'
MANAGEMENT = 'new-api-operations-management'
MANAGEMENT_ROOT = Path('/var/lib/new-api-independent-operations')
NETWORK_DEPENDENCIES = {
    DB: (3, 'postgres'), CACHE: (2, 'redis'), EDGE: (14, None),
    'new-api-ran-prometheus': (5, 'new-api-ran-prometheus'),
    'new-api-ran-grafana': (6, 'new-api-ran-grafana'),
    'new-api-native-metrics-frp': (7, 'new-api-ran-native-metrics'),
}
SATELLITE_METRICS = {
    'new-api-us1-metrics-native': (11, 'new-api-ran-us1-metrics'),
    'new-api-us1b-metrics-native': (9, 'new-api-ran-us1b-metrics'),
    'new-api-us2b-metrics-native': (12, 'new-api-ran-us2b-metrics'),
}
EDGE_TOOL = Path(__file__).with_name('edge_switch.py')
REQUIRED_CHECKS = {'backend', 'standalone', 'typecheck', 'lint', 'frontend-tests', 'frontend-build', 'binary', 'image'}
# These failures can be logged before a clean process exit, including at SYS
# level. Absence is not proof that older binaries tracked every financial job.
WRITE_FAILURES = (
    'pending quota updates did not finish',
    'request trace writes did not finish',
    'failed to persist performance metrics during shutdown',
    'server forced to shutdown',
    '服务未能正常关闭，已强制退出',
    'error refunding billing source:',
    '退还资金来源出错:',
    'error refunding subscription extra reserved quota:',
    '退还订阅额外预扣的额度出错:',
    'error refunding token quota:',
    '退还令牌额度出错:',
    'error adjusting token quota after funding settled (',
    '资金来源已结算，调整令牌额度时出错 (',
    'terminal financial intent is not confirmed durable; reservation retained; operator reconciliation required:',
    '请求终态计费记录尚未确认持久化；保留预扣额度，需人工核对：',
)


def application_network(item):
    networks = set(item['NetworkSettings']['Networks'])
    check(len(networks) == 1 and networks <= {NETWORK, APPLICATION_NETWORK}, 'unexpected_application_network')
    return next(iter(networks))


def migration_network_binding(target, required_slots=0):
    if target == NETWORK:
        return None
    check(target == APPLICATION_NETWORK, 'unexpected_application_network')
    network = json.loads(command('docker', 'network', 'inspect', target))[0]
    check(network['Name'] == target and network['Driver'] == 'bridge' and not network['Internal']
          and network['IPAM']['Config'] == [{'Subnet': '172.17.8.0/24', 'Gateway': '172.17.8.1'}]
          and (network.get('Labels') or {}).get('io.new-api.home.network') == 'v2', 'unapproved_application_network')
    check(253 - len(network.get('Containers') or {}) >= required_slots, 'application_network_capacity_exhausted')
    dependencies = NETWORK_DEPENDENCIES.copy()
    attached = {item.get('Name') for item in (network.get('Containers') or {}).values()}
    for name, binding in SATELLITE_METRICS.items():
        if name in attached:
            dependencies[name] = binding
    check(all(item.get('Name') in {*dependencies, APP, BRIDGE, MANAGEMENT}
              for item in (network.get('Containers') or {}).values()), 'unexpected_application_network_member')
    peers = {}
    for name, (suffix, alias) in dependencies.items():
        item = inspect(name)
        endpoints = item['NetworkSettings']['Networks']
        check(item['State']['Running'] and set(endpoints) == {NETWORK, target}, 'migration_dependency_networks_changed')
        old, new = endpoints[NETWORK], endpoints[target]
        check(old['IPAddress'] == '172.17.7.' + str(suffix) and old['Gateway'] == '172.17.7.1'
              and old.get('GwPriority', 0) == 0 and new['IPAddress'] == '172.17.8.' + str(suffix)
              and new['Gateway'] == '172.17.8.1' and new.get('GwPriority') == -1
              and (alias is None or alias in (new.get('Aliases') or [])), 'migration_dependency_endpoint_changed')
        peers[name] = {'id': item['Id'], 'started_at': item['State']['StartedAt'],
                       'endpoints': {key: {field: value.get(field) for field in
                           ('NetworkID', 'EndpointID', 'IPAddress', 'Gateway', 'GwPriority', 'Aliases')}
                           for key, value in endpoints.items()}}
    management = [(identity, item) for identity, item in (network.get('Containers') or {}).items()
                  if item.get('Name') == MANAGEMENT]
    check(len(management) <= 1, 'duplicate_operations_management')
    if management:
        peers[MANAGEMENT] = management_network_binding(network['Id'], management[0][0])
    return {'id': network['Id'], 'peers': peers}


def validate_metric_routes(binding, environment):
    # A retired node can still own historical data. Only live dashboard URLs
    # require a visitor. An attached visitor remains pinned during each rollout.
    if binding is None or not environment.get('DASHBOARD_METRIC_NODES'):
        return
    hosts = {urllib.parse.urlsplit(peer['url']).hostname for peer in json.loads(environment['DASHBOARD_METRIC_NODES'])}
    for name, (_, alias) in SATELLITE_METRICS.items():
        check(alias not in hosts or name in binding['peers'], 'configured_metrics_visitor_missing')


def management_network_binding(network_id, container_id):
    # Pin the independent service without tying its version to the app being replaced.
    directory = MANAGEMENT_ROOT.lstat()
    check(stat.S_ISDIR(directory.st_mode) and directory.st_uid == 0
          and not directory.st_mode & 0o022, 'unsafe_operations_management_directory')
    descriptor = os.open(MANAGEMENT_ROOT / 'compose.json', os.O_RDONLY | os.O_NOFOLLOW)
    with os.fdopen(descriptor, 'rb') as stream:
        metadata = os.fstat(stream.fileno())
        check(stat.S_ISREG(metadata.st_mode) and metadata.st_uid == 0
              and stat.S_IMODE(metadata.st_mode) == 0o600, 'unsafe_operations_management_configuration')
        raw = stream.read(65537)
    check(len(raw) <= 65536, 'operations_management_configuration_too_large')
    document = json.loads(raw)
    check(set(document['services']) == {'management'}
          and document['networks'] == {'private': {'name': APPLICATION_NETWORK, 'external': True}},
          'unapproved_operations_management_configuration')
    service = document['services']['management']
    check(service['container_name'] == MANAGEMENT and service['networks'] == ['private']
          and re.fullmatch(r'sha256:[a-f0-9]{64}', service['image'])
          and service['labels'] == {'io.new-api.operations': 'management'},
          'unapproved_operations_management_configuration')
    item = inspect(MANAGEMENT)
    env = environment(item['Config']['Env'])
    endpoints = item['NetworkSettings']['Networks']
    check(item['Id'] == container_id and item['Name'] == '/' + MANAGEMENT
          and item['State']['Running'] and item['State'].get('Health', {}).get('Status') == 'healthy'
          and item['Image'] == service['image']
          and (item['Config'].get('Labels') or {}).get('io.new-api.operations') == 'management'
          and set(endpoints) == {APPLICATION_NETWORK}
          and endpoints[APPLICATION_NETWORK]['NetworkID'] == network_id,
          'operations_management_identity_changed')
    check(env == service['environment'] and env.get('APP_COMPONENT') == 'management'
          and env.get('NODE_TYPE') == 'slave' and env.get('SESSION_COOKIE_SECURE') == 'true'
          and env.get('OPERATIONS_SOCKET') == '/run/new-api-operations/operations.sock'
          and env.get('SESSION_COOKIE_TRUSTED_URL', '').startswith('https://')
          and item['Config']['Cmd'] == ['--log-dir=']
          and item['Config'].get('Entrypoint') == inspect(service['image'], image=True)['Config'].get('Entrypoint'),
          'operations_management_configuration_changed')
    mounts = {mount['Destination']: (mount['Type'], mount['Source'], mount['RW']) for mount in item['Mounts']}
    check(len(item['Mounts']) == 2 and mounts == {
          '/run/new-api-operations': ('bind', str(MANAGEMENT_ROOT / 'run'), False),
          '/data': ('bind', str(MANAGEMENT_ROOT / 'data'), True)}
          and not item['HostConfig'].get('PortBindings') and not item['HostConfig'].get('Privileged')
          and item['HostConfig'].get('CapDrop') == ['ALL']
          and 'no-new-privileges:true' in (item['HostConfig'].get('SecurityOpt') or []),
          'operations_management_isolation_changed')
    return {'id': item['Id'], 'image': item['Image'], 'started_at': item['State']['StartedAt'],
            'runtime': runtime_fingerprint(item), 'labels': item['Config']['Labels'],
            'configuration_sha256': hashlib.sha256(raw).hexdigest(), 'endpoints': endpoints}


def idle_application(item):
    env = environment(item['Config']['Env'])
    address = item['NetworkSettings']['Networks'][application_network(item)]['IPAddress']
    request = urllib.request.Request('http://' + address + ':3000/internal/metrics',
                                     headers={'Authorization': 'Bearer ' + env['METRICS_TOKEN'],
                                              'Connection': 'close'})
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open(request, timeout=4) as response:
        raw = response.read(4 * 1024 * 1024 + 1)
    check(len(raw) <= 4 * 1024 * 1024, 'metrics_response_too_large')
    matches = re.findall(rb'^new_api_requests_active ([0-9.eE+-]+)$', raw, re.M)
    check(len(matches) == 1, 'active_request_metric_missing')
    active = float(matches[0])
    check(active >= 0 and active < float('inf'), 'invalid_active_request_metric')
    node = env['NODE_NAME']
    check(re.fullmatch(r'[A-Za-z0-9_-]{1,128}', node), 'invalid_task_owner')
    sql = "SELECT json_build_object('locks',(SELECT count(*) FROM system_task_locks WHERE locked_until>extract(epoch from now()) AND locked_by LIKE '" + node + "-%'),'tasks',(SELECT count(*) FROM system_tasks WHERE status='running' AND locked_by LIKE '" + node + "-%'));"
    counts = json.loads(command('docker', 'exec', '-i', '-e',
                               'PGOPTIONS=-c default_transaction_read_only=on -c statement_timeout=3000 -c lock_timeout=500',
                               DB, 'sh', '-ec', 'exec psql -XqAt -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"',
                               input=sql, timeout=5))
    return {'active_requests': active, 'active_task_locks': counts['locks'], 'running_tasks': counts['tasks']}


def check(condition, reason):
    if not condition:
        raise RuntimeError(reason)


def read_json(path):
    return json.loads(path.read_bytes())


def digest(path):
    result = hashlib.sha256()
    with path.open('rb') as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b''):
            result.update(block)
    return result.hexdigest()


def command(*args, input=None, stderr=False, timeout=180):
    result = subprocess.run(args, input=input, text=True, capture_output=True, timeout=timeout)
    check(result.returncode == 0, 'command_failed')
    return (result.stdout + (result.stderr if stderr else '')).strip()


def inspect(name, image=False, optional=False):
    args = ['docker', *(['image', 'inspect'] if image else ['inspect']), name]
    result = subprocess.run(args, capture_output=True, text=True, timeout=30)
    if optional and result.returncode and re.fullmatch(
            r'(?:error(?: response from daemon)?:[ \t]*)?no such (?:object|container|image):[ \t]*' + re.escape(name),
            result.stderr.strip(), re.IGNORECASE):
        return None
    check(result.returncode == 0, 'inspect_failed')
    return json.loads(result.stdout)[0]


def environment(values):
    if isinstance(values, dict):
        check(all(isinstance(k, str) and isinstance(v, str) for k, v in values.items()), 'invalid_environment')
        return dict(values)
    result = {}
    for entry in values or []:
        key, separator, value = entry.partition('=')
        check(separator and key and key not in result, 'duplicate_or_invalid_environment')
        result[key] = value
    return result


def drain_dashboard_streams(name, identity):
    item = inspect(name)
    check(item['Id'] == identity, 'dashboard_drain_identity_changed')
    if not item['State']['Running']:
        return False
    labels = inspect(item['Image'], image=True)['Config'].get('Labels') or {}
    if labels.get('io.new-api.dashboard-stream-drain') != 'sigusr2-v1':
        return False
    # Use the immutable container ID so a concurrent replacement cannot receive
    # a signal intended for the retired application. Model handlers are untouched.
    command('docker', 'kill', '--signal=USR2', identity)
    return True


def satellite_sync_environment(path):
    if path is None:
        return {}, None
    path = Path(path).absolute()
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    with os.fdopen(descriptor, 'rb') as stream:
        metadata = os.fstat(stream.fileno())
        check(stat.S_ISREG(metadata.st_mode) and stat.S_IMODE(metadata.st_mode) == 0o600
              and metadata.st_uid == os.geteuid(), 'unsafe_satellite_sync_environment_file')
        raw = stream.read(16385)
    check(len(raw) <= 16384, 'satellite_sync_environment_too_large')
    lines = raw.decode('utf-8').splitlines()
    check(len(lines) == 1, 'invalid_satellite_sync_environment')
    key, separator, value = lines[0].partition('=')
    check(separator and key == 'SATELLITE_SYNC_NODES' and value.lstrip().startswith('{'),
          'invalid_satellite_sync_environment')
    pairs = json.loads(value, object_pairs_hook=list)
    check(isinstance(pairs, list) and pairs, 'invalid_satellite_sync_nodes')
    peers = {}
    for node, secret in pairs:
        check(isinstance(node, str) and re.fullmatch(r'[A-Za-z0-9_-]{1,48}', node)
              and node not in peers and isinstance(secret, str)
              and len(secret.encode('utf-8')) >= 32 and not any(c in secret for c in '\r\n\0'),
              'invalid_satellite_sync_nodes')
        peers[node] = secret
    return {'SATELLITE_SYNC_NODES': json.dumps(peers, sort_keys=True, separators=(',', ':'))}, {
        'path': str(path), 'sha256': hashlib.sha256(raw).hexdigest()}


def validate_dashboard_business_source(source):
    identifier = r'[A-Za-z0-9][A-Za-z0-9._-]{0,127}'
    check(isinstance(source, dict) and set(source) <= {'id', 'nodes', 'log_local_node'}
          and isinstance(source.get('id'), str) and re.fullmatch(identifier, source['id']),
          'invalid_dashboard_business_source')
    nodes = source.get('nodes')
    check(isinstance(nodes, list) and 0 < len(nodes) <= 16
          and all(isinstance(node, str) and re.fullmatch(identifier, node) for node in nodes)
          and len(set(nodes)) == len(nodes), 'invalid_dashboard_business_source')
    local = source.get('log_local_node', '')
    check(isinstance(local, str) and (not local or local in nodes), 'invalid_dashboard_business_source')


def observability_environment(path, allow_grafana=False):
    if path is None:
        return {}, None
    path = Path(path).absolute()
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(descriptor, 'rb') as stream:
        metadata = os.fstat(stream.fileno())
        check(stat.S_ISREG(metadata.st_mode) and stat.S_IMODE(metadata.st_mode) == 0o600
              and metadata.st_uid == 0, 'unsafe_observability_environment_file')
        raw = stream.read(16385)
    check(len(raw) <= 16384, 'observability_environment_too_large')
    text = raw.decode('ascii')
    check(all(char == '\n' or 32 <= ord(char) < 127 for char in text),
          'invalid_observability_environment')
    values = {}
    allowed = {'METRICS_TOKEN', 'DASHBOARD_OBSERVATIONS_ENABLED', 'DASHBOARD_BUSINESS_SOURCE', 'DASHBOARD_METRIC_NODES'}
    if allow_grafana:
        allowed |= {'GRAFANA_UPSTREAM_URL', 'PROMETHEUS_QUERY_URL'}
    for line in text.splitlines():
        key, separator, value = line.partition('=')
        check(separator and key in allowed and key not in values, 'invalid_observability_environment')
        values[key] = value
    # Common random-token encodings also avoid Compose's dollar interpolation.
    check(re.fullmatch(r'[A-Za-z0-9_+/=-]{32,}', values.get('METRICS_TOKEN', '')),
          'invalid_metrics_token')
    if 'DASHBOARD_OBSERVATIONS_ENABLED' in values:
        check(values['DASHBOARD_OBSERVATIONS_ENABLED'] in ('true', 'false'), 'invalid_dashboard_observation_flag')
    if 'DASHBOARD_BUSINESS_SOURCE' in values:
        source_raw = values['DASHBOARD_BUSINESS_SOURCE']
        check(len(source_raw) <= 4096 and '$' not in source_raw, 'invalid_dashboard_business_source')
        validate_dashboard_business_source(json.loads(source_raw))
    if 'DASHBOARD_METRIC_NODES' in values:
        peers_raw = values['DASHBOARD_METRIC_NODES']
        check('$' not in peers_raw, 'invalid_dashboard_metric_nodes')
        peers = json.loads(peers_raw)
        check(isinstance(peers, list) and len(peers) <= 16, 'invalid_dashboard_metric_nodes')
        seen = set()
        for peer in peers:
            check(isinstance(peer, dict) and set(peer) <= {'node', 'url', 'token', 'business', 'tls_server_name'}
                  and isinstance(peer.get('node'), str)
                  and re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9._-]{0,127}', peer['node'])
                  and peer['node'] not in seen and isinstance(peer.get('url'), str)
                  and isinstance(peer.get('token'), str)
                  and re.fullmatch(r'[A-Za-z0-9_+/=-]{32,256}', peer['token']), 'invalid_dashboard_metric_nodes')
            seen.add(peer['node'])
            endpoint = urllib.parse.urlsplit(peer['url'])
            try:
                loopback = ipaddress.ip_address(endpoint.hostname or '').is_loopback
            except ValueError:
                loopback = False
            check(endpoint.hostname and endpoint.username is None and endpoint.password is None
                  and endpoint.path in ('', '/') and not endpoint.query and not endpoint.fragment
                  and '?' not in peer['url'] and '#' not in peer['url']
                  and (endpoint.port is None or 0 < endpoint.port <= 65535)
                  and (endpoint.scheme == 'https' or endpoint.scheme == 'http' and loopback),
                  'invalid_dashboard_metric_url')
            if 'tls_server_name' in peer:
                name = peer['tls_server_name']
                check(endpoint.scheme == 'https' and isinstance(name, str) and 0 < len(name) <= 253
                      and all(re.fullmatch(r'[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?', label)
                              for label in name.split('.')), 'invalid_dashboard_metric_tls_server_name')
                try:
                    ipaddress.ip_address(name)
                except ValueError:
                    pass
                else:
                    raise RuntimeError('invalid_dashboard_metric_tls_server_name')
            if 'business' in peer:
                validate_dashboard_business_source(peer['business'])
    if 'GRAFANA_UPSTREAM_URL' in values:
        check(values['GRAFANA_UPSTREAM_URL'] == 'http://new-api-ran-grafana:3000',
              'invalid_grafana_upstream')
    if 'PROMETHEUS_QUERY_URL' in values:
        check(values['PROMETHEUS_QUERY_URL'] == 'http://new-api-ran-prometheus:9090',
              'invalid_prometheus_upstream')
    return values, {'path': str(path), 'sha256': hashlib.sha256(raw).hexdigest()}


def runtime_fingerprint(info):
    config_keys = ('Env', 'Entrypoint', 'Cmd', 'WorkingDir', 'User', 'ExposedPorts', 'Healthcheck', 'StopSignal')
    host_keys = ('Binds', 'PortBindings', 'RestartPolicy', 'NetworkMode', 'LogConfig', 'NanoCpus',
                 'Memory', 'MemorySwap', 'PidsLimit', 'Init', 'Privileged', 'ReadonlyRootfs',
                 'SecurityOpt', 'CapAdd', 'CapDrop', 'Devices', 'GroupAdd', 'Dns', 'ExtraHosts')
    config = {key: info['Config'].get(key) for key in config_keys}
    config['Env'] = environment(config['Env'])
    host = {key: info['HostConfig'].get(key) for key in host_keys}
    for key in ('Binds', 'SecurityOpt', 'CapAdd', 'CapDrop', 'Devices', 'GroupAdd', 'ExtraHosts'):
        if host[key] is not None:
            host[key] = sorted(host[key], key=lambda value: json.dumps(value, sort_keys=True))
    if host['PortBindings'] is not None:
        host['PortBindings'] = {key: sorted(value, key=lambda item: json.dumps(item, sort_keys=True))
                                if value is not None else None for key, value in host['PortBindings'].items()}
    # DNS priority, command arguments and healthcheck commands are ordered.
    values = {'config': config, 'host': host,
              'mounts': sorted(info['Mounts'], key=lambda value: json.dumps(value, sort_keys=True)),
              'networks': sorted(info['NetworkSettings']['Networks'])}
    return hashlib.sha256(json.dumps(values, sort_keys=True).encode()).hexdigest()




def prepare_relay_file_schema(database_container=None, database_name=None):
    # Additive only: old and new processes may overlap while streams drain.
    # Keep this separate from startup so a slave never serves a missing column.
    sql = """BEGIN;
SET LOCAL lock_timeout='5s'; SET LOCAL statement_timeout='20s';
ALTER TABLE relay_files
 ADD COLUMN IF NOT EXISTS provider varchar(32),
 ADD COLUMN IF NOT EXISTS upstream_file_id varchar(191),
 ADD COLUMN IF NOT EXISTS key_identity varchar(64),
 ADD COLUMN IF NOT EXISTS expires_at bigint;
DO $migration$
BEGIN
 IF (SELECT count(*) FROM information_schema.columns WHERE table_schema=current_schema() AND table_name='relay_files' AND
    ((column_name='provider' AND data_type='character varying' AND character_maximum_length=32) OR
     (column_name='upstream_file_id' AND data_type='character varying' AND character_maximum_length=191) OR
     (column_name='key_identity' AND data_type='character varying' AND character_maximum_length=64) OR
     (column_name='expires_at' AND data_type='bigint'))) <> 4
 THEN RAISE EXCEPTION 'unexpected relay file schema'; END IF;
END $migration$;
COMMIT;
"""
    args = ['docker', 'exec', '-i']
    if database_name is not None:
        check(re.fullmatch(r'[a-zA-Z0-9_-]+', database_name), 'invalid_migration_database')
        args += ['-e', 'PGDATABASE=' + database_name]
    args += [database_container or DB, 'sh', '-ec',
             'exec psql -XqAt -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "${PGDATABASE:-$POSTGRES_DB}"']
    command(*args, input=sql, timeout=40)


def prepare_sub2api_shared_schema(database_container=None, database_name=None):
    # The new slave starts before the new master runs AutoMigrate.
    sql = """BEGIN;
SET LOCAL lock_timeout='5s'; SET LOCAL statement_timeout='20s';
ALTER TABLE sub2_api_accounts
 ADD COLUMN IF NOT EXISTS shared_identity char(64),
 ADD COLUMN IF NOT EXISTS proxy_credential text,
 ADD COLUMN IF NOT EXISTS inventory_json text,
 ADD COLUMN IF NOT EXISTS sync_state_json text;
CREATE UNIQUE INDEX IF NOT EXISTS idx_sub2_api_accounts_shared_identity
 ON sub2_api_accounts (shared_identity);
DO $migration$
BEGIN
 IF (SELECT count(*) FROM information_schema.columns WHERE table_schema=current_schema() AND table_name='sub2_api_accounts'
     AND is_nullable='YES' AND column_default IS NULL AND
     ((column_name='shared_identity' AND data_type='character' AND character_maximum_length=64) OR
      (column_name IN ('proxy_credential', 'inventory_json', 'sync_state_json') AND data_type='text'))) <> 4
 THEN RAISE EXCEPTION 'unexpected shared Sub2API account columns'; END IF;
 IF NOT EXISTS (SELECT 1 FROM pg_index i JOIN pg_class x ON x.oid=i.indexrelid
     JOIN pg_class t ON t.oid=i.indrelid JOIN pg_namespace n ON n.oid=t.relnamespace
     JOIN pg_attribute a ON a.attrelid=t.oid AND a.attnum=i.indkey[0]
     JOIN pg_am m ON m.oid=x.relam
     WHERE n.nspname=current_schema() AND t.relname='sub2_api_accounts'
       AND x.relname='idx_sub2_api_accounts_shared_identity' AND a.attname='shared_identity'
       AND i.indisunique AND i.indisvalid AND i.indisready AND i.indnatts=1
       AND i.indpred IS NULL AND i.indexprs IS NULL AND m.amname='btree')
 THEN RAISE EXCEPTION 'unexpected shared Sub2API account index'; END IF;
END $migration$;
COMMIT;
"""
    args = ['docker', 'exec', '-i']
    if database_name is not None:
        check(re.fullmatch(r'[a-zA-Z0-9_-]+', database_name), 'invalid_migration_database')
        args += ['-e', 'PGDATABASE=' + database_name]
    args += [database_container or DB, 'sh', '-ec',
             'exec psql -XqAt -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "${PGDATABASE:-$POSTGRES_DB}"']
    command(*args, input=sql, timeout=40)


def document_pages_mount(receipt):
    config = receipt.get('document_pages')
    if config is None:
        return None
    check(set(config) == {'container_name', 'image_id', 'volume_name'} and
          config['container_name'] == 'new-api-document-pages' and
          config['volume_name'] == 'new-api-document-pages-socket' and
          re.fullmatch(r'sha256:[a-f0-9]{64}', config['image_id']), 'invalid_document_pages_receipt')
    worker = inspect(config['container_name'])
    host = worker['HostConfig']
    check(worker['Image'] == config['image_id'] and worker['State'].get('Health', {}).get('Status') == 'healthy',
          'document_pages_worker_unavailable')
    check(host['NetworkMode'] == 'none' and host['ReadonlyRootfs'] and not host['Privileged'] and
          'ALL' in host.get('CapDrop', []) and 'no-new-privileges:true' in host.get('SecurityOpt', []) and
          worker['Config']['User'] == '65532:65532' and 0 < host['Memory'] <= 2 * 1024 ** 3,
          'document_pages_isolation_changed')
    mounts = worker['Mounts']
    allowed = [m for m in mounts if m['Type'] == 'volume' and m.get('Name') == config['volume_name']
               and m['Destination'] == '/run/document-pages']
    check(len(allowed) == 1 and all(m in allowed or m['Type'] == 'tmpfs' and
          m['Destination'] in ('/work', '/tmp') for m in mounts), 'document_pages_mounts_changed')
    mount = copy.deepcopy(allowed[0])
    mount.update(Mode='ro', RW=False)
    return mount


def dependencies():
    result = {}
    for name in (DB, CACHE, EDGE):
        item = inspect(name)
        check(item['State']['Running'], 'dependency_not_running')
        if name != EDGE:
            check(item['State'].get('Health', {}).get('Status') == 'healthy', 'dependency_unhealthy')
        result[name] = {'id': item['Id'], 'image': item['Image'], 'started_at': item['State']['StartedAt'],
                        'runtime': runtime_fingerprint(item)}
    return result


def log_bounds():
    sql = "SELECT json_build_object('min_id',min(id),'max_id',max(id)) FROM logs;"
    return json.loads(command('docker', 'exec', '-i', '-e',
                             'PGOPTIONS=-c default_transaction_read_only=on -c statement_timeout=15000',
                             DB, 'sh', '-ec', 'exec psql -XqAt -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"', input=sql))


def preserve_logs(before, after):
    if before['min_id'] is not None:
        check(after['min_id'] == before['min_id'] and after['max_id'] is not None
              and after['max_id'] >= before['max_id'], 'log_history_regressed')


def private_write(path, content, metadata=None):
    temporary = path.with_name(path.name + '.tmp')
    with temporary.open('wb') as stream:
        os.fchmod(stream.fileno(), 0o600)
        stream.write(content)
        stream.flush()
        os.fsync(stream.fileno())
    if metadata:
        os.chmod(temporary, metadata['mode'])
        os.chown(temporary, metadata['uid'], metadata['gid'])
    os.replace(temporary, path)
    descriptor = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def json_bytes(value):
    return (json.dumps(value, indent=2, ensure_ascii=False) + '\n').encode()


def fetch(info, path):
    check(path.startswith('/') and not path.startswith('//'), 'invalid_asset_path')
    address = info['NetworkSettings']['Networks'][application_network(info)]['IPAddress']
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open('http://' + address + ':3000' + path, timeout=4) as response:
        return response.read()


def verified_document(reference, evidence_root=None, *, raw=False):
    check(isinstance(reference, dict) and set(reference) == {'path', 'sha256'}
          and isinstance(reference['path'], str) and re.fullmatch(r'[a-f0-9]{64}', reference.get('sha256', '')),
          'invalid_frontend_binding_evidence')
    path = Path(reference['path'])
    check(path.is_absolute() and '..' not in path.parts, 'unsafe_frontend_binding_evidence')
    if evidence_root is not None:
        mirror = Path(evidence_root)
        check(mirror.is_absolute() and '..' not in mirror.parts, 'unsafe_frontend_binding_evidence')
        path = mirror / path.relative_to('/')
    for entry in (path, *path.parents):
        metadata = entry.lstat()
        sticky_root = stat.S_ISDIR(metadata.st_mode) and metadata.st_mode & stat.S_ISVTX
        check(metadata.st_uid == 0 and not stat.S_ISLNK(metadata.st_mode)
              and (not metadata.st_mode & 0o022 or sticky_root), 'unsafe_frontend_binding_evidence')
    check(path.is_file(), 'unsafe_frontend_binding_evidence')
    content = path.read_bytes()
    check(hashlib.sha256(content).hexdigest() == reference['sha256'], 'frontend_binding_evidence_changed')
    return content if raw else json.loads(content)


def verify_frontend_binding(receipt, manifest, root):
    binding = verified_document(receipt['frontend_binding'])
    check(set(binding) == {'schema', 'binding_only_no_test_execution', 'original_receipt', 'original_gates', 'frontend_release', 'evidence_root'}
          and binding['schema'] == 1 and binding['binding_only_no_test_execution'] is True,
          'invalid_frontend_binding')
    evidence_root = binding['evidence_root']
    check(isinstance(evidence_root, str), 'invalid_frontend_binding')
    original = verified_document(binding['original_receipt'])
    original_gates = verified_document(binding['original_gates'])
    check('frontend_binding' not in original and original.get('frontend_operations'), 'invalid_frontend_binding_origin')
    # Runtime baseline changes remain governed by the existing reverse/startup gates.
    expected = dict(original, runtime_base=receipt['runtime_base'], runtime_base_id=receipt['runtime_base_id'],
                    frontend_operations=receipt['frontend_operations'], frontend_binding=receipt['frontend_binding'])
    check(receipt == expected, 'frontend_binding_runtime_changed')
    old_attachment, attachment = original['frontend_operations'], receipt['frontend_operations']
    check(attachment == dict(old_attachment, web_version=attachment['web_version'], artifact_digest=attachment['artifact_digest']),
          'frontend_binding_configuration_changed')
    original_tree = manifest.get('frontend_tree', manifest.get('web_tree'))
    check(old_attachment['web_version'] == 'ran-web-' + original_tree[:9], 'frontend_binding_origin_tree_mismatch')
    gates = read_json(root / ('release-' + receipt['version']) / 'gates.json')
    check(original_gates.get('passed') is True and original_gates.get('commit') == receipt['commit']
          and original_gates.get('manifest_sha256') == receipt['manifest_sha256']
          and set(original_gates['checks']) <= set(gates['checks'])
          and all(item in gates['evidence'] for item in original_gates['evidence'])
          and all(item in gates['evidence'] for item in (binding['original_receipt'], binding['original_gates'], receipt['frontend_binding'])),
          'frontend_binding_gates_changed')
    frontend = verified_document(binding['frontend_release'])
    source = Path(frontend['source'])
    frontend_manifest = verified_document({'path': str(source.parent / 'source-manifest.json'), 'sha256': frontend['manifest_sha256']}, evidence_root)
    verification = verified_document({'path': frontend['verification_path'], 'sha256': frontend['verification_sha256']}, evidence_root)
    tree = frontend_manifest.get('frontend_tree')
    check(frontend.get('result') == 'passed' and frontend.get('base_path', '/') == '/'
          and isinstance(tree, str) and re.fullmatch(r'[a-f0-9]{64}', tree)
          and frontend.get('frontend_tree') == tree and frontend.get('commit') == frontend_manifest.get('commit')
          and frontend.get('version') == frontend.get('web_version') == attachment['web_version'] == 'ran-web-' + tree[:9]
          and frontend.get('artifact_digest') == attachment['artifact_digest']
          and frontend.get('archive_sha256') == frontend_manifest.get('archive_sha256')
          and frontend.get('dist') == str(source / 'web/dist')
          and re.fullmatch(r'[a-f0-9]{64}', frontend.get('index_sha256', ''))
          and frontend.get('entry_assets')
          and all(frontend.get('assets', {}).get(name) == value for name, value in frontend['entry_assets'].items()),
          'frontend_binding_release_mismatch')
    check(verification.get('passed') is True and verification.get('full_source_manifest_verified') is True
          and verification.get('source_hashes_unchanged') is True
          and verification.get('commit') == frontend['commit']
          and verification.get('manifest_sha256') == frontend['manifest_sha256']
          and verification.get('archive_sha256') == frontend['archive_sha256']
          and verification.get('artifact_digest') == frontend['artifact_digest'],
          'frontend_binding_validation_failed')
    required = {'focused', 'typecheck', 'lint', 'owned-format-check', 'build', 'source-integrity', 'bun-version', 'node-version'}
    stages = verification.get('stages', [])
    stage_names = {item.get('name') for item in stages}
    check(set(verification.get('required_stages', [])) == required
          and len(stages) == len(stage_names) and required <= stage_names <= required | {'format-check', 'versions'}
          and all(item.get('exit_code') == 0 for item in stages if item['name'] in required),
          'frontend_binding_validation_failed')
    logs = {}
    for stage in verification['stages']:
        logs[stage['name']] = verified_document({'path': stage['log'], 'sha256': stage['log_sha256']}, evidence_root, raw=True)
    format_failure = next((item for item in stages if item['name'] == 'format-check' and item['exit_code'] != 0), None)
    check(not format_failure or verification.get('baseline_diagnostics'), 'frontend_binding_baseline_missing')
    if verification.get('baseline_diagnostics'):
        diagnostic = verified_document(verification['baseline_diagnostics'], evidence_root)
        baseline = verified_document({'path': diagnostic['baseline_manifest_path'], 'sha256': diagnostic['baseline_manifest_sha256']}, evidence_root)
        check(format_failure and diagnostic.get('format_log_sha256') == format_failure['log_sha256']
              and diagnostic.get('unchanged') is True and diagnostic.get('all_unchanged') is True
              and diagnostic.get('baseline') == baseline.get('commit')
              and diagnostic.get('candidate') == frontend['commit']
              and diagnostic.get('baseline_archive_sha256') == baseline.get('archive_sha256')
              and diagnostic.get('format_exit_code') == 1 and diagnostic.get('files')
              and len({item['file'] for item in diagnostic['files']}) == len(diagnostic['files'])
              and all(item.get('unchanged_from_baseline') is True
                      and item['baseline_sha256'] == item['candidate_sha256']
                      == baseline['files'].get(item['file']) == frontend_manifest['files'].get(item['file'])
                      for item in diagnostic['files']), 'frontend_binding_baseline_changed')
        failed_files = {'web/' + match[1] for match in re.finditer(r'^(.+) \(\d+ms\)$', logs['format-check'].decode('utf-8'), re.MULTILINE)}
        check(failed_files == {item['file'] for item in diagnostic['files']}, 'frontend_binding_baseline_incomplete')
    for name, expected in {'/index.html': frontend['index_sha256'], **frontend['entry_assets']}.items():
        check(isinstance(name, str) and name.startswith('/') and '..' not in Path(name).parts, 'unsafe_frontend_binding_evidence')
        verified_document({'path': str(Path(frontend['dist']) / name.lstrip('/')), 'sha256': expected}, evidence_root, raw=True)
    return dict(frontend, dist=str(Path(evidence_root) / Path(frontend['dist']).relative_to('/')))


def valid_image_version(version, commit):
    # Older immutable receipts stay usable for rollback. Numbered images
    # are also bound to a full revision by their OCI labels and digest.
    return bool(isinstance(version, str) and isinstance(commit, str) and re.fullmatch(r'[0-9a-f]{40}', commit) and
                (version == 'ran-' + commit[:9] or
                 re.fullmatch(r'v(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)', version)))


def verify_release(path):
    receipt, root = read_json(path), path.parent.parent
    manifest_path = root / 'source-manifest.json'
    manifest = read_json(manifest_path)
    commit = receipt['commit']
    check('frontend_binding' not in receipt or receipt.get('frontend_operations'), 'invalid_frontend_binding')
    if receipt.get('frontend_operations'):
        frontend_tree = manifest.get('frontend_tree', manifest.get('web_tree'))
        tree_pattern = r'[a-f0-9]{64}' if 'frontend_tree' in manifest else r'[a-f0-9]{40}'
        check(isinstance(manifest.get('web_tree'), str) and re.fullmatch(r'[a-f0-9]{40}', manifest['web_tree'])
              and isinstance(frontend_tree, str) and re.fullmatch(tree_pattern, frontend_tree),
              'frontend_web_tree_mismatch')
        if 'frontend_binding' in receipt:
            frontend_tree = verify_frontend_binding(receipt, manifest, root)['frontend_tree']
        check(receipt['frontend_operations'].get('web_version') == 'ran-web-' + frontend_tree[:9], 'frontend_web_tree_mismatch')
    check(receipt['result'] == 'passed' and manifest['commit'] == commit and len(commit) == 40, 'invalid_release')
    check(receipt['version'] == manifest.get('version', 'ran-' + commit[:9])
          and valid_image_version(receipt['version'], commit) and receipt['image'] == 'new-api:' + receipt['version']
          and receipt['base_path'] == '/', 'release_identity_mismatch')
    check(digest(manifest_path) == receipt['manifest_sha256']
          and digest(path.parent / 'new-api') == receipt['binary_sha256']
          and digest(root / 'source.tar.gz') == manifest['archive_sha256'], 'artifact_hash_mismatch')
    for name, expected in manifest['files'].items():
        source = (root / 'candidate' / name).resolve()
        check(source.is_relative_to((root / 'candidate').resolve()) and digest(source) == expected, 'source_hash_mismatch')
    for name, expected in receipt['assets'].items():
        asset = (root / 'candidate/web/dist' / name.lstrip('/')).resolve()
        check(asset.is_relative_to((root / 'candidate/web/dist').resolve()) and digest(asset) == expected, 'asset_hash_mismatch')
    check(receipt['entry_assets'] and all(receipt['assets'].get(k) == v for k, v in receipt['entry_assets'].items()), 'entry_asset_mismatch')
    gates = read_json(path.parent / 'gates.json')
    check(gates.get('passed') and gates.get('commit') == commit
          and gates.get('manifest_sha256') == receipt['manifest_sha256'], 'validation_gate_identity_mismatch')
    check(REQUIRED_CHECKS | {'database-matrix', 'startup-matrix'} <= set(gates['checks']), 'missing_validation_gates')
    check(gates['evidence'], 'missing_gate_evidence')
    for evidence in gates['evidence']:
        check(Path(evidence['path']).is_absolute() and digest(Path(evidence['path'])) == evidence['sha256'], 'gate_evidence_changed')
    startup = [read_json(item) for item in root.glob('startup-*/result.json')]
    check(any(item.get('passed') and item.get('commit') == commit and item.get('new_image_id') == receipt['image_id']
              and item.get('old_image_id') == receipt['runtime_base_id'] and item.get('mixed_version_bridge', {}).get('passed')
              and not item.get('remaining_containers') for item in startup), 'missing_startup_matrix')
    target = inspect(receipt['image'], image=True)
    check(target['Id'] == receipt['image_id'] and inspect(receipt['runtime_base'], image=True)['Id'] == receipt['runtime_base_id'], 'image_tag_changed')
    labels = target['Config']['Labels']
    for key, value in {'org.opencontainers.image.revision': commit, 'org.opencontainers.image.version': receipt['version'],
                       'io.new-api.source-manifest-sha256': receipt['manifest_sha256'], 'io.new-api.frontend-base-path': '/'}.items():
        check(labels.get(key) == value, 'image_label_mismatch')
    return receipt


def preflight(release_path, backup_path, target_network=None):
    release = verify_release(release_path)
    document_pages_mount(release)
    frontend_operations.validate(release, inspect)
    original = COMPOSE.read_bytes()
    compose, app, backup = json.loads(original), inspect(APP), read_json(backup_path)
    check(app['Image'] == release['runtime_base_id'] and app['Config']['Image'] == release['runtime_base'], 'base_image_mismatch')
    check(app['State'].get('Health', {}).get('Status') == 'healthy', 'base_unhealthy')
    check(inspect(BRIDGE, optional=True) is None, 'bridge_already_exists')
    service = compose['services']['new-api']
    check(service['image'] == release['runtime_base'] and service['container_name'] == APP, 'unexpected_compose')
    current_network = application_network(app)
    target_network = target_network or current_network
    check(target_network in {NETWORK, APPLICATION_NETWORK}
          and not (current_network == APPLICATION_NETWORK and target_network == NETWORK), 'unsupported_network_transition')
    logical = 'private' if current_network == NETWORK else 'application'
    check(not service.get('env_file') and service['networks'] == [logical]
          and compose['networks'][logical] == {'name': current_network, 'external': True}, 'unexpected_compose_network_or_env')
    network_binding = migration_network_binding(target_network, 2 if current_network != target_network else 1)
    env = environment(app['Config']['Env'])
    validate_metric_routes(network_binding, env)
    check(env.get('NODE_TYPE', 'master') != 'slave' and env.get('NODE_NAME'), 'unexpected_master_role')
    check(not env.get('LOG_SQL_DSN') or env.get('LOG_SQL_DSN') == env.get('SQL_DSN'), 'separate_log_database_needs_guard')
    check(not env.get('UMAMI_WEBSITE_ID') and not env.get('GOOGLE_ANALYTICS_ID'), 'analytics_rendering_needs_review')
    check(backup.get('passed') and backup.get('toc_verified') and backup.get('payload_verified')
          and 0 <= time.time() - backup['finished_epoch'] <= 86400, 'backup_not_fresh_and_verified')
    dump = Path(backup['path'])
    check(dump.stat().st_size == backup['bytes'] and digest(dump) == backup['sha256'], 'backup_hash_mismatch')
    for name in (DB, CACHE):
        actual, saved = inspect(name), backup['containers'][name]
        check(actual['Id'] == saved['id'] and actual['Image'] == saved['image']
              and actual['State']['StartedAt'] == saved['started_at'], 'backup_base_changed')
    # These receipts and snapshots never print credentials or request data.
    state = {'phase': 'prepared', 'release': str(release_path), 'release_sha256': digest(release_path),
             'backup': str(backup_path), 'backup_sha256': digest(backup_path), 'commit': release['commit'],
             'gates_sha256': digest(release_path.parent / 'gates.json'), 'edge_tool_sha256': digest(EDGE_TOOL),
             'old_id': app['Id'], 'old_version': release['runtime_base'].split(':', 1)[1],
             'old_runtime_sha256': runtime_fingerprint(app),
             'compose_sha256': digest(COMPOSE), 'env_sha256': digest(ENV), 'dependencies': dependencies(),
             'logs_before': log_bounds(), 'edges': {}, 'current_network': current_network,
             'target_network': target_network, 'network_binding': network_binding,
             'started_at': datetime.datetime.now(datetime.timezone.utc).isoformat()}
    return release, original, app, state


class Rollout:
    def __init__(self, args, state):
        self.args, self.state = args, state
        self.private = args.state.with_suffix('.private')
        self.release = read_json(args.release)
        self.old = read_json(self.private / 'app.before.json')
        self.original = (self.private / 'compose.before').read_bytes()
        self.final = (self.private / 'compose.final').read_bytes()

    def save(self, phase=None, **values):
        if phase:
            self.state['phase'] = phase
        self.state.update(values)
        private_write(self.args.state, json_bytes(self.state))

    def guard(self):
        target_network = self.state.get('target_network', NETWORK)
        check((getattr(self.args, 'application_network', None) or self.state.get('current_network', NETWORK)) == target_network,
              'application_network_option_changed')
        check(migration_network_binding(target_network) == self.state.get('network_binding'), 'migration_network_changed')
        if target_network == APPLICATION_NETWORK:
            check(self.args.trusted_https_proxy in (None, '172.17.8.14/32'), 'untrusted_https_proxy')
        check(self.state.get('trusted_https_proxy') == self.args.trusted_https_proxy,
              'trusted_https_proxy_changed')
        check(self.state.get('allow_http_sub2api_management', False) == self.args.allow_http_sub2api_management,
              'http_sub2api_management_changed')
        _, sync_binding = satellite_sync_environment(getattr(self.args, 'satellite_sync_env', None))
        check(self.state.get('satellite_sync_env') == sync_binding, 'satellite_sync_environment_changed')
        _, observability_binding = observability_environment(getattr(self.args, 'observability_env', None), allow_grafana=True)
        check(self.state.get('observability_env') == observability_binding, 'observability_environment_changed')
        binding = None
        if getattr(self.args, 'canary_receipt', None) is not None:
            binding = frontend_operations.canary_binding(self.args.canary_receipt, EDGE_CONFIG, inspect(EDGE)['Id'])
        check(binding == self.state.get('canary_receipt'), 'canary_receipt_changed')
        frontend_operations.validate(self.release, inspect)
        check(digest(self.args.release) == self.state['release_sha256']
              and digest(self.args.backup) == self.state['backup_sha256'], 'receipt_changed')
        check(digest(self.args.release.parent / 'gates.json') == self.state['gates_sha256']
              and digest(EDGE_TOOL) == self.state['edge_tool_sha256'], 'validation_or_edge_tool_changed')
        check(hashlib.sha256(self.original).hexdigest() == self.state['compose_sha256']
              and runtime_fingerprint(self.old) == self.state['old_runtime_sha256'], 'baseline_snapshot_changed')
        check(digest(self.private / 'compose.final') == self.state['final_sha256']
              and digest(self.private / 'compose.bridge') == self.state['bridge_sha256'], 'candidate_snapshot_changed')
        check(digest(ENV) == self.state['env_sha256'], 'environment_file_changed')
        check(COMPOSE.read_bytes() in (self.original, self.final), 'compose_changed_externally')
        check(dependencies() == self.state['dependencies'], 'dependency_changed')
        for tag, identity in ((self.release['image'], self.release['image_id']),
                              (self.release['runtime_base'], self.release['runtime_base_id'])):
            check(inspect(tag, image=True)['Id'] == identity, 'image_tag_changed')
        preserve_logs(self.state['logs_before'], log_bounds())

    def compose_up(self, bridge=False):
        if not bridge and self.state.get('retired_restart_policies') and COMPOSE.read_bytes() == self.original:
            item = inspect(APP, optional=True)
            if item is not None and item['Id'] == self.state['old_id']:
                policy = self.state.get('retired_restart_policies', {}).get(item['Id'])
                if policy is not None:
                    check(not item['State']['Running'] and policy == self.old['HostConfig']['RestartPolicy']
                          and policy == {'Name': 'unless-stopped', 'MaximumRetryCount': 0},
                          'old_restart_policy_restore_refused')
                    command('docker', 'update', '--restart=unless-stopped', item['Id'])
                    restored = inspect(APP)
                    check(restored['Id'] == item['Id'] and not restored['State']['Running']
                          and runtime_fingerprint(restored) == self.state['old_runtime_sha256'],
                          'old_restart_policy_restore_failed')
        path = self.private / 'compose.bridge' if bridge else COMPOSE
        service = 'new-api-bridge' if bridge else 'new-api'
        project = json.loads(self.original)['name']
        if bridge:
            project += '-bridge-' + self.state['commit'][:9]
        command('docker', 'compose', '--project-directory', str(PROJECT), '-p', project,
                '-f', str(path), 'up', '-d', '--no-deps', '--no-build', '--pull', 'never', service)

    def replace_compose(self, content):
        check(COMPOSE.read_bytes() in (self.original, self.final), 'compose_changed_externally')
        private_write(COMPOSE, content, self.state['compose_metadata'])

    def ready(self, name, old=False):
        expected = copy.deepcopy(self.old)
        values = environment(expected['Config']['Env'])
        if not old:
            target_network = self.state.get('target_network', NETWORK)
            if target_network == APPLICATION_NETWORK:
                expected['HostConfig']['NetworkMode'] = target_network
                expected['NetworkSettings']['Networks'] = {target_network: {}}
                values['TRUSTED_PROXIES'] = '172.17.8.14/32'
                values['SUB2API_TRUSTED_HTTPS_PROXIES'] = '172.17.8.14/32'
            values['AUTH_CACHE_LEGACY_FENCE_KEYS'] = 'true'
            sync_values, sync_binding = satellite_sync_environment(getattr(self.args, 'satellite_sync_env', None))
            check(self.state.get('satellite_sync_env') == sync_binding, 'satellite_sync_environment_changed')
            values.update(sync_values)
            observability_values, observability_binding = observability_environment(
                getattr(self.args, 'observability_env', None), allow_grafana=True)
            check(self.state.get('observability_env') == observability_binding, 'observability_environment_changed')
            values.update(observability_values)
            if self.state.get('trusted_https_proxy'):
                values['SUB2API_TRUSTED_HTTPS_PROXIES'] = self.state['trusted_https_proxy']
            if self.state.get('allow_http_sub2api_management'):
                values['SUB2API_ALLOW_HTTP_MANAGEMENT'] = 'true'
            mount = document_pages_mount(self.release)
            if mount is not None:
                values['DEEPSEEK_DOCUMENT_PAGES_SOCKET'] = '/run/document-pages/pages.sock'
                expected['HostConfig']['Binds'] = list(expected['HostConfig'].get('Binds') or []) + [
                    'new-api-document-pages-socket:/run/document-pages:ro']
                expected['Mounts'].append(mount)
            mount = frontend_operations.validate(self.release, inspect)
            if mount is not None:
                binds = list(expected['HostConfig'].get('Binds') or [])
                existing_binds = [bind for bind in binds if frontend_operations.CONTAINER_SOCKET_DIR in bind]
                existing_mounts = [item for item in expected['Mounts']
                                   if item.get('Destination') == frontend_operations.CONTAINER_SOCKET_DIR]
                if existing_binds or existing_mounts:
                    check(existing_binds == [frontend_operations.BIND] and existing_mounts == [mount]
                          and all(values.get(key) == value for key, value in frontend_operations.ENVIRONMENT.items()),
                          'frontend_operations_existing_configuration_mismatch')
                else:
                    expected['HostConfig']['Binds'] = binds + [frontend_operations.BIND]
                    expected['Mounts'].append(mount)
                values.update(frontend_operations.ENVIRONMENT)
        if name == BRIDGE:
            values.update(NODE_TYPE='slave', NODE_NAME=values['NODE_NAME'] + '-bridge')
            if not old:
                values['DASHBOARD_CONFIG_READ_ONLY'] = 'true'
                values['DASHBOARD_OBSERVATIONS_ENABLED'] = 'false'
            expected['HostConfig']['PortBindings'] = {}
        expected['Config']['Env'] = values
        identity = self.release['runtime_base_id'] if old else self.release['image_id']
        version = self.state['old_version'] if old else self.release['version']
        deadline = time.monotonic() + 90
        while True:
            item = inspect(name)
            check(item['Image'] == identity, 'application_image_mismatch')
            if name == BRIDGE:
                check('new-api' not in (item['NetworkSettings']['Networks'][application_network(item)].get('Aliases') or []), 'bridge_owns_master_alias')
            check(runtime_fingerprint(item) == runtime_fingerprint(expected), 'application_configuration_changed')
            try:
                status = json.loads(fetch(item, '/api/status'))
                if item['State'].get('Health', {}).get('Status') == 'healthy' and status.get('success') and status['data']['version'] == version:
                    break
            except (OSError, ValueError, KeyError):
                pass
            check(time.monotonic() < deadline, 'application_readiness_timeout')
            time.sleep(.5)
        if not old:
            served_release = self.release
            frontend_root = self.args.release.parent.parent / 'candidate/web/dist'
            if 'frontend_binding' in self.release:
                root = self.args.release.parent.parent
                served_release = verify_frontend_binding(self.release, read_json(root / 'source-manifest.json'), root)
                frontend_root = Path(served_release['dist'])
            raw_index = (frontend_root / 'index.html').read_bytes()
            check(hashlib.sha256(raw_index).hexdigest() == served_release['index_sha256'], 'index_artifact_changed')
            expected_index = raw_index.replace(b'<!--umami-->\n', b'<!--Umami QuantumNous-->\n').replace(
                b'<!--Google Analytics-->\n', b'<!--Google Analytics QuantumNous-->\n')
            frontend = item
            if self.release.get('frontend_operations'):
                frontend = inspect(frontend_operations.CONTAINER)
                expected_index = raw_index
                address = item['NetworkSettings']['Networks'][application_network(item)]['IPAddress']
                opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
                for path in ('/usage-logs', *served_release['entry_assets']):
                    with opener.open('http://' + address + ':3000' + path, timeout=4) as response:
                        check(response.status == 200 and response.headers.get('X-Accel-Redirect') == '/__component_web' + path
                              and response.read(1) == b'', 'frontend_handoff_unavailable')
            check(fetch(frontend, '/usage-logs') == expected_index, 'served_index_mismatch')
            for path, expected_hash in served_release['entry_assets'].items():
                check(hashlib.sha256(fetch(frontend, path)).hexdigest() == expected_hash, 'served_asset_mismatch')

    def edge(self, action, receipt, **kwargs):
        args = [sys.executable, str(EDGE_TOOL), action, '--receipt', str(receipt), '--timeout', str(self.args.drain_timeout)]
        for key, value in kwargs.items():
            args.extend(['--' + key, value])
        # Switch can include readiness, reload, route verification and an automatic rollback.
        timeout = self.args.drain_timeout + 60 if action == 'drain' else 300 + 6 * self.args.drain_timeout
        return json.loads(command(*args, timeout=timeout))

    def switch(self, key, current, candidate, version):
        receipts = self.state['edges'].setdefault(key, [])
        if receipts:
            path = self.private / receipts[-1]
            edge_state = read_json(path / 'state.json') if (path / 'state.json').exists() else None
            if edge_state and edge_state['phase'] in ('switched', 'drained'):
                check(digest(EDGE_CONFIG) == edge_state['after_sha256'], 'edge_configuration_changed')
                return
            if edge_state and edge_state['phase'] in ('prepared', 'switching'):
                self.edge('rollback', path)
            elif edge_state:
                check(edge_state['phase'] == 'rolled_back', 'unknown_edge_phase')
            else:
                check(not path.exists(), 'incomplete_edge_receipt')
        path = self.private / (key + '-' + str(len(receipts) + 1))
        receipts.append(path.name)
        self.save()
        networks = {}
        if self.state.get('target_network', NETWORK) == APPLICATION_NETWORK:
            networks = {'network': application_network(inspect(candidate)),
                        'current-network': application_network(inspect(current))}
        self.edge('switch', path, current=current, candidate=candidate, version=version, **networks)

    def drained(self, key):
        path = self.private / self.state['edges'][key][-1]
        route = read_json(path / 'state.json')
        check(route['phase'] in ('switched', 'drained')
              and digest(EDGE_CONFIG) == route['after_sha256']
              and inspect(route['candidate'])['Id'] == route['candidate_id'], 'serving_route_changed')
        # Repeat on each resume: a request accepted before the switch may finish
        # authentication and subscribe after the preceding drain signal.
        if drain_dashboard_streams(route['current'], route['current_id']):
            self.save(dashboard_drain_signals=self.state.get('dashboard_drain_signals', 0) + 1)
        return self.edge('drain', path)['phase'] == 'drained'

    def require_route(self, key, target, old=False, victim=None):
        receipt = read_json(self.private / self.state['edges'][key][-1] / 'state.json')
        check(receipt['phase'] == 'drained' and digest(EDGE_CONFIG) == receipt['after_sha256']
              and receipt['candidate'] == target and inspect(target)['Id'] == receipt['candidate_id'], 'serving_route_changed')
        if victim:
            check(inspect(victim)['Id'] == receipt['current_id'], 'drained_application_replaced')
        self.ready(target, old=old)

    def stop(self, name, unserved=False):
        item = inspect(name)
        running = item['State']['Running']
        if running:
            previous = self.state.get('term_intents', {}).get(item['Id'])
            if previous is not None:
                check(item['State']['StartedAt'] == previous['started_at']
                      and item['State'].get('Pid') == previous['pid'], 'term_target_restarted')
                return False
            # Edge worker drain does not prove that the application finished its
            # handlers: disconnected streams can remain in CLOSE_WAIT.
            pid = item['State'].get('Pid')
            check(isinstance(pid, int) and pid > 0, 'application_process_unavailable')
            pending = 0
            for protocol in ('tcp', 'tcp6'):
                lines = Path(f'/proc/{pid}/net/{protocol}').read_text().splitlines()
                check(lines and 'local_address' in lines[0], 'application_connections_unreadable')
                for line in lines[1:]:
                    fields = line.split()
                    check(len(fields) >= 10 and re.fullmatch(r'[0-9A-Fa-f]+:[0-9A-Fa-f]{4}', fields[1])
                          and re.fullmatch(r'[0-9A-Fa-f]{2}', fields[3]), 'application_connections_unreadable')
                    if int(fields[1].rsplit(':', 1)[1], 16) == 3000 and fields[3] in ('01', '08'):
                        pending += 1
            current = inspect(name)
            check(current['Id'] == item['Id'] and current['State'].get('Pid') == pid
                  and current['State']['Running'], 'application_process_changed')
            self.save(application_connections_pending=pending)
            if pending:
                return False
            idle = idle_application(item)
            self.save(stop_readiness=idle)
            if any(idle.values()):
                return False
            current = inspect(name)
            check(current['Id'] == item['Id'] and current['State']['Pid'] == pid
                  and current['State']['StartedAt'] == item['State']['StartedAt'], 'term_target_changed')
            policies = dict(self.state.get('retired_restart_policies', {}))
            original_policy = policies.get(item['Id'], self.old['HostConfig']['RestartPolicy'])
            check(current['HostConfig']['RestartPolicy'] in (original_policy,
                  {'Name': 'no', 'MaximumRetryCount': 0}), 'retired_restart_policy_changed')
            policies[item['Id']] = original_policy
            self.save(retired_restart_policies=policies)
            if current['HostConfig']['RestartPolicy']['Name'] != 'no':
                command('docker', 'update', '--restart=no', item['Id'])
            current = inspect(name)
            check(current['Id'] == item['Id'] and current['State']['Pid'] == pid
                  and current['State']['StartedAt'] == item['State']['StartedAt']
                  and current['HostConfig']['RestartPolicy'] == {'Name': 'no', 'MaximumRetryCount': 0},
                  'retired_restart_policy_not_disabled')
            intents = dict(self.state.get('term_intents', {}))
            intents[item['Id']] = {'pid': pid, 'started_at': item['State']['StartedAt'],
                                   'intent_at': time.time()}
            self.save(term_intents=intents)
            # A crash between durable intent and signal needs manual read-only diagnosis;
            # resume never repeats TERM and never escalates to KILL.
            command('docker', 'kill', '--signal=TERM', item['Id'])
            return False
        item = inspect(name)
        # An unserved candidate may have exited during startup. Never accept a killed or OOM process.
        permitted_exit = item['State']['ExitCode'] == 0 or (unserved and not running
            and item['Id'] not in self.state.get('term_intents', {}) and item['State']['ExitCode'] in (1, 2))
        check(not item['State']['Running'] and permitted_exit and not item['State']['OOMKilled'], 'application_not_cleanly_stopped')
        logs = command('docker', 'logs', '--since', self.state['started_at'], name, stderr=True).lower()
        check(not any(text in logs for text in WRITE_FAILURES), 'application_writes_not_drained')
        after = log_bounds()
        preserve_logs(self.state.get('logs_drained', self.state['logs_before']), after)
        self.save(logs_drained=after)
        return True

    def finish(self, phase):
        self.guard()
        if getattr(self.args, 'canary_receipt', None) is not None:
            frontend_operations.canary_binding(self.args.canary_receipt, EDGE_CONFIG, inspect(EDGE)['Id'], bridge='__no_bridge__')
        self.require_route('to-main' if phase == 'complete' else 'restore-route', APP, old=phase == 'rolled_back')
        check(COMPOSE.read_bytes() == (self.final if phase == 'complete' else self.original), 'final_compose_mismatch')
        current = EDGE_CONFIG.read_bytes()
        check((APP + ':3000').encode() in current, 'final_edge_target_mismatch')
        check(EDGE_TEMPLATE.read_bytes() in ((self.private / 'edge-template.before').read_bytes(), current), 'edge_template_changed')
        private_write(EDGE_TEMPLATE, current, self.state['template_metadata'])
        self.save(phase, finished_at=datetime.datetime.now(datetime.timezone.utc).isoformat())

    def cleanup_bridge(self):
        phase = self.state['phase']
        check(phase in ('complete', 'rolled_back'), 'release_not_complete')
        key = 'to-main' if phase == 'complete' else 'restore-route'
        self.require_route(key, APP, old=phase == 'rolled_back')
        item = inspect(BRIDGE, optional=True)
        if item is not None:
            receipt = read_json(self.private / self.state['edges'][key][-1] / 'state.json')
            check(item['Id'] == receipt['current_id'] and item['Image'] == self.release['image_id']
                  and item['Config'].get('Labels', {}).get('io.new-api.rollout') == str(self.args.state), 'unowned_bridge')
            check(not item['State']['Running'] and item['State']['ExitCode'] == 0
                  and not item['State']['OOMKilled'], 'bridge_not_cleanly_stopped')
            command('docker', 'rm', item['Id'])
            check(inspect(BRIDGE, optional=True) is None, 'bridge_cleanup_incomplete')
        self.save(bridge_removed=True)

    def run(self):
        self.guard()
        while True:
            phase = self.state['phase']
            if phase in ('complete', 'rolled_back'):
                # Completion is durable before removal; resume also finishes interrupted cleanup.
                self.cleanup_bridge()
                return phase
            if phase == 'prepared':
                if self.release.get('relay_file_schema') and not self.state.get('relay_file_schema_prepared'):
                    prepare_relay_file_schema()
                    self.save(relay_file_schema_prepared=True)
                if self.release.get('shared_sub2api_schema') and not self.state.get('shared_sub2api_schema_prepared'):
                    prepare_sub2api_shared_schema()
                    self.save(shared_sub2api_schema_prepared=True)
                item = inspect(BRIDGE, optional=True)
                if item:
                    check(item['Config'].get('Labels', {}).get('io.new-api.rollout') == str(self.args.state), 'unowned_bridge')
                self.compose_up(bridge=True)
                self.ready(BRIDGE)
                self.save('bridge_ready')
            elif phase == 'bridge_ready':
                self.switch('to-bridge', APP, BRIDGE, self.release['version'])
                self.save('drain_old')
            elif phase == 'drain_old':
                if not self.drained('to-bridge'):
                    return 'pending'
                self.save('stop_old')
            elif phase == 'stop_old':
                self.guard()
                self.require_route('to-bridge', BRIDGE)
                check(inspect(APP)['Id'] == self.state['old_id'], 'old_application_replaced')
                if not self.stop(APP):
                    return 'pending'
                self.save('start_main')
            elif phase == 'start_main':
                self.guard()
                self.require_route('to-bridge', BRIDGE)
                try:
                    item = inspect(APP, optional=True)
                    check(not item or not item['State']['Running'] or item['Image'] == self.release['image_id'], 'old_master_still_running')
                    self.replace_compose(self.final)
                    self.compose_up()
                    self.ready(APP)
                    self.save('main_ready')
                except Exception as error:
                    # B remains the ingress target throughout restoration of A.
                    self.save('restore_old', failure_type=type(error).__name__,
                              failure_code=str(error) if type(error) is RuntimeError else None)
            elif phase == 'main_ready':
                self.guard()
                self.ready(APP)
                self.switch('to-main', BRIDGE, APP, self.release['version'])
                self.save('drain_bridge')
            elif phase == 'drain_bridge':
                if not self.drained('to-main'):
                    return 'pending'
                self.save('stop_bridge')
            elif phase == 'stop_bridge':
                self.require_route('to-main', APP, victim=BRIDGE)
                if not self.stop(BRIDGE):
                    return 'pending'
                self.finish('complete')
            elif phase == 'restore_old':
                self.require_route('to-bridge', BRIDGE)
                item = inspect(APP, optional=True)
                if item and item['Image'] != self.release['runtime_base_id']:
                    check(item['Image'] == self.release['image_id'], 'unknown_master_image')
                    if not self.stop(APP, unserved=True):
                        return 'pending'
                self.replace_compose(self.original)
                self.compose_up()
                self.ready(APP, old=True)
                self.save('old_restored')
            elif phase == 'old_restored':
                self.switch('restore-route', BRIDGE, APP, self.state['old_version'])
                self.save('drain_rollback_bridge')
            elif phase == 'drain_rollback_bridge':
                if not self.drained('restore-route'):
                    return 'pending'
                self.save('stop_rollback_bridge')
            elif phase == 'stop_rollback_bridge':
                self.require_route('restore-route', APP, old=True, victim=BRIDGE)
                if not self.stop(BRIDGE):
                    return 'pending'
                self.finish('rolled_back')
            else:
                raise RuntimeError('unknown_journal_phase')


def initialize(args):
    sync_values, sync_binding = satellite_sync_environment(getattr(args, 'satellite_sync_env', None))
    observability_values, observability_binding = observability_environment(
        getattr(args, 'observability_env', None), allow_grafana=True)
    release, original, app, state = preflight(args.release, args.backup, getattr(args, 'application_network', None))
    validate_metric_routes(state.get('network_binding'), environment(app['Config']['Env']) | observability_values)
    if state.get('target_network', NETWORK) == APPLICATION_NETWORK:
        check(args.trusted_https_proxy in (None, '172.17.8.14/32'), 'untrusted_https_proxy')
    state['canary_receipt'] = None
    if getattr(args, 'canary_receipt', None) is not None:
        state['canary_receipt'] = frontend_operations.canary_binding(args.canary_receipt, EDGE_CONFIG, inspect(EDGE)['Id'], bridge='__no_bridge__')
    state['trusted_https_proxy'] = args.trusted_https_proxy
    state['allow_http_sub2api_management'] = args.allow_http_sub2api_management
    state['satellite_sync_env'] = sync_binding
    state['observability_env'] = observability_binding
    private = args.state.with_suffix('.private')
    private.mkdir(mode=0o700)
    for name, content in {'compose.before': original, 'env.before': ENV.read_bytes(), 'app.before.json': json_bytes(app),
                           'edge-template.before': EDGE_TEMPLATE.read_bytes()}.items():
        private_write(private / name, content)
    for name, path in (('compose_metadata', COMPOSE), ('template_metadata', EDGE_TEMPLATE)):
        metadata = path.stat()
        state[name] = {'mode': metadata.st_mode & 0o777, 'uid': metadata.st_uid, 'gid': metadata.st_gid}
    final = json.loads(original)
    service = final['services']['new-api']
    values = environment(service['environment'])
    if state.get('target_network', NETWORK) == APPLICATION_NETWORK:
        final['networks']['application'] = {'name': APPLICATION_NETWORK, 'external': True}
        service['networks'] = ['application']
        values['TRUSTED_PROXIES'] = '172.17.8.14/32'
        values['SUB2API_TRUSTED_HTTPS_PROXIES'] = '172.17.8.14/32'
    values['AUTH_CACHE_LEGACY_FENCE_KEYS'] = 'true'
    values.update(sync_values)
    values.update(observability_values)
    if args.trusted_https_proxy:
        values['SUB2API_TRUSTED_HTTPS_PROXIES'] = args.trusted_https_proxy
    if args.allow_http_sub2api_management:
        values['SUB2API_ALLOW_HTTP_MANAGEMENT'] = 'true'
    if document_pages_mount(release) is not None:
        check('DEEPSEEK_DOCUMENT_PAGES_SOCKET' not in values and not any(
              '/run/document-pages' in str(v) for v in service.get('volumes', [])), 'document_pages_already_configured')
        values['DEEPSEEK_DOCUMENT_PAGES_SOCKET'] = '/run/document-pages/pages.sock'
        service.setdefault('volumes', []).append('new-api-document-pages-socket:/run/document-pages:ro')
        final.setdefault('volumes', {})['new-api-document-pages-socket'] = {
            'name': 'new-api-document-pages-socket', 'external': True}
    if release.get('frontend_operations'):
        existing_mounts = [volume for volume in service.get('volumes', [])
                           if frontend_operations.CONTAINER_SOCKET_DIR in str(volume)]
        if any(key in values for key in frontend_operations.ENVIRONMENT) or existing_mounts:
            check(all(values.get(key) == value for key, value in frontend_operations.ENVIRONMENT.items())
                  and existing_mounts == [frontend_operations.BIND],
                  'frontend_operations_existing_configuration_mismatch')
        else:
            values.update(frontend_operations.ENVIRONMENT)
            service.setdefault('volumes', []).append(frontend_operations.BIND)
    service.update(image=release['image'], environment=values)
    bridge = copy.deepcopy(final)
    service = bridge['services']['new-api']
    service.update(container_name=BRIDGE, ports=[], depends_on={})
    service['environment'].update(NODE_TYPE='slave', NODE_NAME=environment(app['Config']['Env'])['NODE_NAME'] + '-bridge',
                                  DASHBOARD_CONFIG_READ_ONLY='true', DASHBOARD_OBSERVATIONS_ENABLED='false')
    labels = service.setdefault('labels', {})
    check(isinstance(labels, dict), 'unexpected_compose_labels')
    labels['io.new-api.rollout'] = str(args.state)
    bridge['services'] = {'new-api-bridge': service}
    private_write(private / 'compose.final', json_bytes(final))
    private_write(private / 'compose.bridge', json_bytes(bridge))
    state.update(final_sha256=digest(private / 'compose.final'), bridge_sha256=digest(private / 'compose.bridge'))
    for name in ('compose.final', 'compose.bridge'):
        command('docker', 'compose', '--project-directory', str(PROJECT), '-f', str(private / name), 'config', '-q')
    private_write(args.state, json_bytes(state))
    return state


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--apply', action='store_true')
    parser.add_argument('--release', type=Path, required=True)
    parser.add_argument('--backup', type=Path, required=True)
    parser.add_argument('--state', type=Path, required=True)
    parser.add_argument('--canary-receipt', type=Path, help='Paused, watcher-free canary receipt matching the live edge')
    parser.add_argument('--active-canary-preflight', action='store_true',
                        help='Read-only initial artifact preflight; canary must still be paused before apply')
    parser.add_argument('--drain-timeout', type=float, default=20)
    parser.add_argument('--trusted-https-proxy', help='Explicitly trust only the current home edge peer for HTTPS metadata')
    parser.add_argument('--application-network', choices=(NETWORK, APPLICATION_NETWORK),
                        help='Use the pre-attached, verified application network; retain the legacy network')
    parser.add_argument('--allow-http-sub2api-management', action='store_true',
                        help='Explicitly allow Sub2API management over HTTP in the new home app and bridge')
    parser.add_argument('--satellite-sync-env', type=Path,
                        help='Owner-only 0600 file containing only SATELLITE_SYNC_NODES for the new app and bridge')
    parser.add_argument('--observability-env', type=Path,
                        help='Root-owned 0600 file with METRICS_TOKEN, optional dashboard collection settings and fixed Grafana/Prometheus URLs')
    args = parser.parse_args(argv)
    args.release, args.backup, args.state = args.release.resolve(), args.backup.resolve(), args.state.resolve()
    os.umask(0o077)
    try:
        check(not args.active_canary_preflight or
              (not args.apply and not args.state.exists() and args.canary_receipt is not None),
              'active_canary_preflight_requires_new_readonly_operation')
        if args.canary_receipt is None and EDGE_CONFIG.exists():
            check(b'newapi-canary' not in EDGE_CONFIG.read_bytes(), 'canary_receipt_required')
        check(0 < args.drain_timeout <= 30, 'invalid_drain_timeout')
        satellite_sync_environment(args.satellite_sync_env)
        observability_environment(args.observability_env, allow_grafana=True)
        if args.trusted_https_proxy is not None:
            target_network = args.application_network or application_network(inspect(APP))
            edge_ip = inspect(EDGE)['NetworkSettings']['Networks'][target_network]['IPAddress']
            check(args.trusted_https_proxy == edge_ip + '/32', 'untrusted_https_proxy')
        if not args.apply:
            if args.state.exists():
                state = read_json(args.state)
                rollout = Rollout(args, state)
                rollout.guard()
                phase = state['phase']
                if phase in ('complete', 'rolled_back'):
                    rollout.require_route('to-main' if phase == 'complete' else 'restore-route', APP,
                                          old=phase == 'rolled_back')
            else:
                _, _, _, state = preflight(args.release, args.backup, args.application_network)
                if args.canary_receipt is not None:
                    frontend_operations.canary_binding(args.canary_receipt, EDGE_CONFIG, inspect(EDGE)['Id'],
                                                       bridge='__no_bridge__', allow_active=args.active_canary_preflight)
                phase = 'preflight_requires_canary_pause' if args.active_canary_preflight else 'preflight_passed'
            print(json.dumps({'phase': phase, 'deployment_performed': False}))
            return 0
        args.state.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        with (PROJECT / '.rolling-release.lock').open('a') as lock:
            os.fchmod(lock.fileno(), 0o600)
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            state = read_json(args.state) if args.state.exists() else initialize(args)
            result = Rollout(args, state).run()
        print(json.dumps({'phase': state['phase'], 'result': result, 'state': str(args.state)}))
        return 1 if result == 'rolled_back' else 0
    except Exception as error:
        # RuntimeError messages are fixed internal codes; other exception strings may contain private data.
        print(json.dumps({'result': 'failed', 'error_type': type(error).__name__,
                          'error_code': str(error) if type(error) is RuntimeError else None, 'state': str(args.state)}))
        return 1


if __name__ == '__main__':
    sys.exit(main())
