#!/usr/bin/env python3
"""Stage an independent management service; never starts or changes containers."""
import argparse
import ipaddress
import json
from pathlib import Path
import re
from urllib.parse import urlsplit

from server import atomic_json, require, trusted_path


def cloudflare_configuration(edge, ingress, locations, *, edge_ip, ingress_ip, hostname):
    for address in (edge_ip, ingress_ip):
        parsed = ipaddress.ip_address(address)
        require(parsed.version == 4 and parsed.is_private and not parsed.is_unspecified and not parsed.is_loopback,
                'invalid_ingress_address', 'Existing private container addresses are required.')
    require(edge_ip != ingress_ip and re.fullmatch(r'[a-z0-9]+(?:[.-][a-z0-9]+)+', hostname),
            'invalid_ingress_identity', 'An exact existing HTTPS hostname is required.')
    marker = '# independent-operations '
    require(all(marker not in text and not re.search(r'worker_shutdown_timeout\s+(?!0\s*;)', text)
                for text in (edge, ingress)), 'unsafe_ingress_configuration', 'Existing routes and unlimited worker drain are required.')
    listener = 'listen unix:/run/newapi-frp/cloudflare/nginx-1.30.7.sock;'
    require(ingress.count(listener) == 1 and 'upstream home_web ' in edge and edge.rstrip().endswith('}')
            and not re.search(r'\blisten\s+[^;]*\b18084\b', edge),
            'unexpected_ingress_configuration', 'The existing Cloudflare listener and private web upstream are required.')
    paths = (r'^/(?:operations(?:/|$)|sign-in(?:/|$)|oauth(?:/|$)|static/|__web/version\.json$|'
             r'api/(?:system-info/instances$|operations(?:/|$)|verify(?:/|$)|status$|setup$|notice$|oauth(?:/|$)|'
             r'user/(?:self$|login(?:/|$)|logout$|auth/(?:refresh|logout)$|passkey/(?:login|verify)/)))')
    route = ('\n' + marker + 'cloudflare begin\nlocation ~ ' + paths + ' {\n'
             ' if ($host != ' + hostname + ') { return 421; }\n'
             ' if ($http_x_forwarded_proto != https) { return 403; }\n'
             ' proxy_pass http://' + edge_ip + ':18084;\n proxy_http_version 1.1;\n'
             ' proxy_set_header Host $http_host;\n proxy_set_header Connection "";\n'
             ' proxy_set_header X-Forwarded-Proto https;\n'
             ' proxy_set_header X-Forwarded-For $remote_addr;\n proxy_read_timeout 60s;\n}\n'
             + marker + 'cloudflare end\n')
    # Only this CF socket can choose the new listener; FRP keeps its fixed old upstream.
    private = ('\n' + marker + 'private begin\nserver {\n listen ' + edge_ip + ':18084;\n'
               ' server_name ' + hostname + ';\n allow ' + ingress_ip + ';\n deny all;\n'
               ' if ($host != ' + hostname + ') { return 421; }\n'
               + locations.replace('proxy_set_header X-Forwarded-Proto $scheme;', 'proxy_set_header X-Forwarded-Proto https;')
               + '\nlocation / { return 404; }\n}\n' + marker + 'private end\n')
    offset = edge.rfind('}')
    return edge[:offset] + private + edge[offset:], ingress.replace(listener, listener + route, 1)


def configuration(baseline, network, socket_dir, data_dir, trusted_origin=None):
    require(isinstance(baseline, dict) and baseline.get('State', {}).get('Running'),
            'invalid_baseline', 'A running application baseline is required.')
    env = dict(entry.split('=', 1) for entry in baseline['Config']['Env'])
    require(all(env.get(key) for key in ('SQL_DSN', 'SESSION_SECRET', 'REDIS_CONN_STRING', 'NODE_NAME'))
            and env['SESSION_SECRET'] != 'random_string'
            and (env['SQL_DSN'].startswith(('postgres://', 'postgresql://')) or '@tcp(' in env['SQL_DSN']),
            'shared_auth_required', 'Shared database, Redis and session signing configuration are required.')
    if trusted_origin is not None:
        try:
            origin = urlsplit(trusted_origin)
            valid = (origin.scheme == 'https' and bool(origin.hostname) and '*' not in origin.hostname
                     and origin.username is None and origin.password is None and origin.path in ('', '/')
                     and not origin.query and not origin.fragment and not any(char in trusted_origin for char in ',?#')
                     and not any(char.isspace() or ord(char) < 32 for char in trusted_origin)
                     and (origin.port is None or 0 < origin.port <= 65535))
        except ValueError:
            valid = False
        require(valid, 'invalid_origin', 'An exact HTTPS origin is required.')
        # Override only the generated service; the original HTTP entry stays unchanged.
        env.update(SESSION_COOKIE_SECURE='true', SESSION_COOKIE_TRUSTED_URL=trusted_origin.rstrip('/'))
    require(env.get('SESSION_COOKIE_SECURE', '').strip().lower() == 'true' and env.get('SESSION_COOKIE_TRUSTED_URL', '').strip(),
            'shared_auth_required', 'Secure session cookies and trusted origins are required.')
    require(network in baseline['NetworkSettings']['Networks'], 'invalid_network', 'The existing private network is required.')
    # Reuse every existing auth setting, including CRYPTO_SECRET, trusted proxy
    # and legacy fence compatibility. Never generate a second session secret.
    env.update(APP_COMPONENT='management', NODE_NAME=env['NODE_NAME'] + '-operations', NODE_TYPE='slave',
               BATCH_UPDATE_ENABLED='false', DASHBOARD_OBSERVATIONS_ENABLED='false',
               OPERATIONS_SOCKET='/run/new-api-operations/operations.sock', PORT='3000',
               GOMAXPROCS='1', GOMEMLIMIT='384MiB')
    env.pop('SYNC_LANE', None)
    env.pop('SATELLITE_RECEIVER_ONLY', None)
    service = {
        'image': baseline['Image'], 'container_name': 'new-api-operations-management',
        'command': ['--log-dir='], 'environment': env, 'restart': 'unless-stopped',
        'networks': ['private'], 'cpus': 0.5, 'mem_limit': '512m', 'memswap_limit': '512m',
        'pids_limit': 128, 'stop_grace_period': '10m', 'cap_drop': ['ALL'],
        'security_opt': ['no-new-privileges:true'],
        'labels': {'io.new-api.operations': 'management'},
        'volumes': [str(socket_dir) + ':/run/new-api-operations:ro', str(data_dir) + ':/data'],
        'logging': {'driver': 'json-file', 'options': {'max-size': '5m', 'max-file': '2'}},
        'healthcheck': {'test': ['CMD', 'wget', '-q', '-O', '/dev/null', 'http://127.0.0.1:3000/internal/health'],
                        'interval': '10s', 'timeout': '3s', 'retries': 3},
    }
    return {'name': 'new-api-operations', 'services': {'management': service},
            'networks': {'private': {'name': network, 'external': True}}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--baseline', type=Path, required=True, help='Root-owned Docker inspect JSON; no credentials are printed')
    parser.add_argument('--network', required=True)
    parser.add_argument('--socket-dir', type=Path, required=True)
    parser.add_argument('--data-dir', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--trusted-origin', help='Exact existing HTTPS origin for the independent service only')
    args = parser.parse_args()
    baseline = json.loads(trusted_path(args.baseline, 0).read_bytes())
    require(isinstance(baseline, list) and len(baseline) == 1, 'invalid_baseline', 'Exactly one application baseline is required.')
    for path in (args.socket_dir, args.data_dir, args.output.parent):
        trusted_path(path, 0, directory=True)
    require(not args.output.exists(), 'output_exists', 'The output already exists.')
    atomic_json(args.output, configuration(baseline[0], args.network, args.socket_dir, args.data_dir, args.trusted_origin))


if __name__ == '__main__':
    main()
