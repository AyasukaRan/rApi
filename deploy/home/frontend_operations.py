"""Fixed Home frontend attachment; never accepts executable commands or arbitrary mounts."""
import copy
import hashlib
import http.client
import json
from pathlib import Path
import re
import socket
import stat

CONTAINER = 'new-api-ran-web'
WEB_ROOT = Path('/var/lib/new-api-ran-web')
SOCKET_DIR = Path('/var/lib/new-api-ran-operations/run')
SOCKET = SOCKET_DIR / 'operations.sock'
CONTAINER_SOCKET_DIR = '/run/new-api-operations'
BIND = str(SOCKET_DIR) + ':' + CONTAINER_SOCKET_DIR + ':ro'
ENVIRONMENT = {'WEB_ACCEL_REDIRECT': 'true', 'OPERATIONS_SOCKET': CONTAINER_SOCKET_DIR + '/operations.sock'}
UPSTREAM = '\n# newapi-home-web upstream begin\nupstream home_web { zone home_web 128k; server new-api-ran-web:3000 resolve; keepalive 16; }\n# newapi-home-web upstream end\n'
LOCATION = '''\n# newapi-home-web location begin
location ^~ /__component_web/ {
 internal;
 rewrite ^/__component_web(/.*)$ $1 break;
 proxy_pass http://home_web;
 proxy_http_version 1.1;
 proxy_set_header Host $http_host;
 proxy_set_header Connection "";
}
# newapi-home-web location end
'''


def check(condition, code):
    if not condition:
        raise RuntimeError(code)


def render_edge(raw):
    text = raw.decode('utf-8')
    check('newapi-home-web' not in text and '__component_web' not in text,
          'home_frontend_already_configured')
    gateway = re.compile(r'upstream\s+gateway\s*\{[^{}]*\}')
    check(len(gateway.findall(text)) == 1, 'unexpected_home_gateway')
    # Only the two public root locations have this exact gateway proxy. The
    # canary's chat-only bypass stays byte-for-byte unchanged.
    roots = list(re.finditer(r'\blocation\s+/\s*\{\s*proxy_pass\s+http://gateway\s*;', text))
    check(len(roots) == 2, 'unexpected_home_frontend_routes')
    for match in reversed(roots):
        text = text[:match.start()] + LOCATION + text[match.start():]
    offset = gateway.search(text).start()
    return (text[:offset] + UPSTREAM + text[offset:]).encode()


def canary_binding(receipt, config, edge_id, bridge='new-api-ran-bridge', *, allow_active=False):
    if receipt is None:
        check(b'newapi-canary' not in config.read_bytes(), 'canary_receipt_required')
        return None
    receipt = Path(receipt).absolute()
    prepared_path = receipt / 'prepared.json'
    prepared = json.loads(prepared_path.read_bytes())
    state = json.loads((receipt / 'state.json').read_bytes())
    check(state.get('phase') == 'active' and type(state.get('percent')) is int
          and (state['percent'] in (0, 1) if allow_active else state['percent'] == 0 and not state.get('watcher')),
          'canary_must_be_paused')
    metadata = config.stat()
    check(prepared['config'] == str(config) and prepared['edge_id'] == edge_id
          and prepared['config_identity'] == {'device': metadata.st_dev, 'inode': metadata.st_ino},
          'canary_identity_changed')
    for name in ('zero', 'one'):
        check(hashlib.sha256((receipt / (name + '.conf')).read_bytes()).hexdigest() == prepared[name + '_sha256'],
              'canary_candidates_changed')
    raw = config.read_bytes()
    raw = re.sub(rb'(upstream\s+gateway\s*\{[^{}]*?\bserver\s+)' + re.escape(bridge.encode()) + rb'(:3000\s+resolve\s*;)',
                 lambda match: match[1] + b'new-api-ran-app' + match[2], raw)
    expected = prepared['one_sha256' if allow_active and state['percent'] else 'zero_sha256']
    check(hashlib.sha256(raw).hexdigest() == expected, 'canary_zero_policy_changed')
    if allow_active:
        check(state.get('config_sha256') == expected, 'canary_state_changed')
    return {'path': str(receipt), 'prepared_sha256': hashlib.sha256(prepared_path.read_bytes()).hexdigest()}


def targets():
    metadata = SOCKET.lstat()
    check(stat.S_ISSOCK(metadata.st_mode) and metadata.st_uid == 0 and not metadata.st_mode & 0o007,
          'unsafe_operations_socket')
    connection = http.client.HTTPConnection('localhost', timeout=5)
    connection.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    connection.sock.settimeout(5)
    try:
        connection.sock.connect(str(SOCKET))
        connection.request('GET', '/targets', headers={'Connection': 'close'})
        response = connection.getresponse()
        raw = response.read(1024 * 1024 + 1)
        check(response.status == 200 and len(raw) <= 1024 * 1024, 'operations_executor_unavailable')
        data = json.loads(raw)
        check(data.get('success') is True and isinstance(data.get('data'), list), 'invalid_operations_targets')
        return data['data']
    finally:
        connection.close()


def validate(receipt, inspect):
    attachment = receipt.get('frontend_operations')
    if attachment is None:
        return None
    check(set(attachment) == {'container_name', 'image_id', 'web_root', 'socket_dir', 'web_config_sha256', 'artifact_digest', 'web_version'}
          and attachment['container_name'] == CONTAINER and attachment['web_root'] == str(WEB_ROOT)
          and attachment['socket_dir'] == str(SOCKET_DIR)
          and re.fullmatch(r'ran-web-[a-f0-9]{9}', attachment['web_version'])
          and re.fullmatch(r'sha256:[a-f0-9]{64}', attachment['image_id'])
          and all(re.fullmatch(r'[a-f0-9]{64}', attachment[key]) for key in ('web_config_sha256', 'artifact_digest')),
          'invalid_frontend_operations_receipt')
    for path in (WEB_ROOT, SOCKET_DIR):
        for part in (path, *path.parents):
            metadata = part.lstat()
            check(stat.S_ISDIR(metadata.st_mode) and metadata.st_uid == 0 and not metadata.st_mode & 0o022,
                  'unsafe_frontend_operations_directory')
    web = inspect(CONTAINER)
    host = web['HostConfig']
    check(web['Image'] == attachment['image_id'] and web['State']['Running']
          and not host.get('PortBindings') and not host.get('Privileged') and host.get('ReadonlyRootfs')
          and 'ALL' in (host.get('CapDrop') or []) and 'no-new-privileges:true' in (host.get('SecurityOpt') or [])
          and set(web['NetworkSettings']['Networks']) == {'new-api-ran'}, 'frontend_operations_isolation_changed')
    mounts = web['Mounts']
    roots = [item for item in mounts if item['Type'] == 'bind' and item['Destination'] == '/srv'
             and item['Source'] == str(WEB_ROOT) and item['RW'] is False]
    configs = [item for item in mounts if item['Type'] == 'bind' and item['Destination'] == '/etc/nginx/nginx.conf'
               and item['RW'] is False]
    check(len(roots) == 1 and len(configs) == 1 and all(item in roots + configs or
          item['Type'] == 'tmpfs' and item['Destination'] in ('/tmp', '/var/cache/nginx') for item in mounts),
          'frontend_operations_mounts_changed')
    config = Path(configs[0]['Source'])
    metadata = config.lstat()
    check(stat.S_ISREG(metadata.st_mode) and metadata.st_uid == 0 and not metadata.st_mode & 0o022
          and hashlib.sha256(config.read_bytes()).hexdigest() == attachment['web_config_sha256'],
          'frontend_operations_config_changed')
    registered = [item for item in targets() if item.get('target_id') == 'home-web']
    check(len(registered) == 1 and registered[0].get('node_name') == 'ran-110'
          and registered[0].get('component') == 'web' and registered[0].get('current_version') == attachment['web_version']
          and registered[0].get('active_instance') == attachment['web_version'] + ':' + attachment['artifact_digest']
          and set(registered[0].get('capabilities', [])) == {'publish', 'rollback'},
          'frontend_operations_release_unavailable')
    return {'Type': 'bind', 'Source': str(SOCKET_DIR), 'Destination': CONTAINER_SOCKET_DIR,
            'Mode': 'ro', 'RW': False, 'Propagation': 'rprivate'}


def prepare_canary(receipt, destination):
    """Stage a replacement receipt/config pair; never writes the live edge or old receipt."""
    receipt, destination = Path(receipt), Path(destination)
    prepared = json.loads((receipt / 'prepared.json').read_bytes())
    config = Path(prepared['config'])
    canary_binding(receipt, config, prepared['edge_id'])
    check(config.read_bytes() == (receipt / 'zero.conf').read_bytes(), 'home_gateway_must_be_original')
    result = copy.deepcopy(prepared)
    staged = {}
    for name in ('zero', 'one'):
        staged[name + '.conf'] = render_edge((receipt / (name + '.conf')).read_bytes())
        result[name + '_sha256'] = hashlib.sha256(staged[name + '.conf']).hexdigest()
    result['original_sha256'] = prepared['zero_sha256']
    result['backup'] = str((destination / 'original.conf').absolute())
    result['previous_receipt'] = str(receipt.absolute())
    result['previous_prepared_sha256'] = hashlib.sha256((receipt / 'prepared.json').read_bytes()).hexdigest()
    destination.mkdir(mode=0o700)
    for name, data in staged.items():
        (destination / name).write_bytes(data)
    (destination / 'prepared.json').write_text(json.dumps(result, indent=2) + '\n')
    (destination / 'original.conf').write_bytes(config.read_bytes())
    (destination / 'state.json').write_text(json.dumps({'phase': 'prepared', 'percent': 0,
                                                     'config_sha256': result['original_sha256']}) + '\n')
    return result
