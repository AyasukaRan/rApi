#!/usr/bin/env python3
"""Read cgroup CPU and memory for the explicitly selected private lab services."""
import argparse
import concurrent.futures
import json
import socket
import subprocess
from pathlib import Path


def sample(service):
    ids = subprocess.check_output([
        'docker', 'ps', '-q', '--filter', 'label=io.new-api.experiment=component-split-120',
        '--filter', 'label=com.docker.compose.project=new-api-component-split',
        '--filter', 'label=com.docker.compose.service=' + service,
    ], text=True).split()
    if len(ids) != 1:
        raise RuntimeError(service + ': expected one running instance')
    body = subprocess.check_output([
        'curl', '--silent', '--show-error', '--fail', '--max-time', '10',
        '--unix-socket', '/var/run/docker.sock',
        'http://localhost/containers/' + ids[0] + '/stats?stream=false',
    ], timeout=12)
    stats = json.loads(body)
    current, previous = stats['cpu_stats'], stats['precpu_stats']
    cpu_delta = current['cpu_usage']['total_usage'] - previous['cpu_usage']['total_usage']
    system_delta = current['system_cpu_usage'] - previous['system_cpu_usage']
    if cpu_delta < 0 or system_delta <= 0:
        raise RuntimeError(service + ': invalid CPU observation interval')
    memory = stats['memory_stats']
    cached = memory['stats'].get('total_inactive_file', memory['stats'].get('inactive_file', 0))
    return {
        'service': service, 'container': ids[0], 'read': stats['read'],
        'cpu_cores': cpu_delta / system_delta * current['online_cpus'],
        'memory_usage_bytes': memory['usage'],
        'memory_working_set_bytes': max(0, memory['usage'] - cached),
        'memory_limit_bytes': memory['limit'],
    }


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('services', nargs='+')
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    allowed = {'all', 'gateway', 'management', 'trace', 'jobs', 'web', 'edge', 'postgres', 'redis', 'prometheus'}
    allowed |= {'sync-' + name for name in ('config', 'logs', 'heartbeat', 'key-usage', 'daily-quota', 'archive', 'observations')}
    if socket.gethostname() != 'nec8' or set(args.services) - allowed or len(args.services) != len(set(args.services)):
        raise ValueError('choose distinct lab services on host 120')
    if not args.output.resolve().is_relative_to(Path('/data/new-api-component-split/evidence')):
        raise ValueError('output must remain in lab evidence')
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as workers:
        components = list(workers.map(sample, args.services))
    report = {'scope': 'selected components on Home120', 'components': components}
    report['total'] = {key: sum(row[key] for row in components) for key in (
        'cpu_cores', 'memory_usage_bytes', 'memory_working_set_bytes',
    )}
    args.output.write_text(json.dumps(report, indent=2) + '\n')
    print(json.dumps({'services': len(components), 'total': report['total']}))
