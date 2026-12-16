#!/usr/bin/env python3
"""Prepare and validate the synthetic component lab on host 120 only."""
import argparse
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import socket
import stat
import subprocess

ROOT = Path('/data/new-api-component-split')
HERE = Path(__file__).resolve().parent
ROLES = {'all', 'gateway', 'management', 'sync', 'trace', 'jobs', 'migrate'}


def validate(config):
    if config['name'] != 'new-api-component-split':
        raise ValueError('unexpected Compose project')
    if not config['networks']['lab'].get('internal'):
        raise ValueError('lab network must be internal')
    for name, service in config['services'].items():
        if service.get('ports') or service.get('network_mode') or service.get('privileged'):
            raise ValueError(f'{name}: base lab must not publish ports or share host namespaces')
        if set(service['networks']) != {'lab'}:
            raise ValueError(f'{name}: unexpected network')
        if service.get('labels', {}).get('io.new-api.experiment') != 'component-split-120':
            raise ValueError(f'{name}: missing ownership label')
        if not 0 < float(service.get('cpus', 0)) <= 2 or not 0 < int(service.get('mem_limit', 0)) <= 4 * 1024**3:
            raise ValueError(f'{name}: resource limit exceeded')
        for mount in service.get('volumes', []):
            source = Path(mount['source']).resolve()
            if mount['type'] != 'bind' or not (source.is_relative_to(ROOT) or source.is_relative_to(HERE)):
                raise ValueError(f'{name}: mount escapes lab')
        if name in ROLES:
            if service['environment'].get('APP_COMPONENT') != name:
                raise ValueError(f'{name}: role mismatch')
            if service['environment'].get('NODE_NAME') != 'lab-primary':
                raise ValueError(f'{name}: logical node identity must remain stable')
    if set(config['services']) != ROLES | {'postgres', 'mysql', 'redis'}:
        raise ValueError('unexpected base service set')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['prepare', 'check', 'deps', 'snapshot', 'metrics'])
    parser.add_argument('--owner', choices=['root', 'runtime', 'jobs'], default='root')
    parser.add_argument('--snapshot')
    for name in ['postgres', 'mysql', 'redis', 'go', 'bun', 'node', 'nginx']:
        parser.add_argument('--' + name + '-image')
    args = parser.parse_args()
    if socket.gethostname() != 'nec8' or os.geteuid() != 0:
        raise RuntimeError('this lab operator is restricted to root on host nec8')
    if ROOT.is_symlink() or not HERE.is_relative_to(ROOT / 'source'):
        raise RuntimeError('operator must run from the isolated source copy')
    ROOT.mkdir(mode=0o700, exist_ok=True)
    if args.action == 'snapshot':
        if not args.snapshot or not re.fullmatch(args.owner + r'-[a-zA-Z0-9_-]+', args.snapshot):
            raise ValueError('snapshot must start with the owner and contain only safe path characters')
        destination = ROOT / 'sources' / args.snapshot
        destination.parent.mkdir(mode=0o700, exist_ok=True)
        shutil.copytree(ROOT / 'source', destination, symlinks=True,
                        ignore=shutil.ignore_patterns('.git', '.planning', 'node_modules', '__pycache__'))
        print(json.dumps({'snapshot': str(destination), 'owner': args.owner, 'source_modified': False}))
        return
    env_path = ROOT / 'lab.env'
    if args.action == 'prepare':
        if env_path.exists():
            raise RuntimeError('lab.env already exists; preserve the existing synthetic identities')
        values = {'LAB_ROOT': str(ROOT)}
        for name in ['postgres', 'mysql', 'redis', 'go', 'bun', 'node', 'nginx']:
            image = getattr(args, name + '_image')
            if not image or not re.fullmatch(r'sha256:[0-9a-f]{64}', image):
                raise ValueError(f'{name}: pass the verified local image ID')
            inspected = json.loads(subprocess.check_output(['docker', 'image', 'inspect', image], timeout=10))[0]
            if inspected['Id'] != image:
                raise ValueError(f'{name}: image identity changed')
            values['LAB_' + name.upper() + '_IMAGE'] = image
        values.update({key: secrets.token_hex(32) for key in ['LAB_DB_PASSWORD', 'LAB_SESSION_SECRET', 'LAB_CRYPTO_SECRET', 'LAB_METRICS_TOKEN']})
        for directory in ['cache/go-mod', 'cache/go-build', 'cache/bun', 'output', 'evidence', 'trace-handoff'] + ['data/' + x for x in ROLES | {'postgres', 'mysql', 'redis'}]:
            (ROOT / directory).mkdir(parents=True, mode=0o700, exist_ok=True)
        fd = os.open(env_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, 'w') as output:
            output.write(''.join(f'{key}={value}\n' for key, value in values.items()))
    if env_path.is_symlink() or not stat.S_ISREG(env_path.stat().st_mode) or env_path.stat().st_mode & 0o077:
        raise RuntimeError('lab.env must be a private regular file')
    if args.action in {'prepare', 'metrics'}:
        values = dict(line.split('=', 1) for line in env_path.read_text().splitlines() if line)
        token = values.get('LAB_METRICS_TOKEN')
        if token is None:
            token = secrets.token_hex(32)
            with env_path.open('a') as output:
                output.write(f'LAB_METRICS_TOKEN={token}\n')
        if not re.fullmatch(r'[0-9a-f]{64}', token):
            raise ValueError('unexpected synthetic metrics token format')
        secret_directory = ROOT / 'secrets'
        secret_directory.mkdir(mode=0o700, exist_ok=True)
        secret_path = secret_directory / 'metrics-token'
        if not secret_path.exists():
            fd = os.open(secret_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(fd, 'w') as output:
                output.write(token + '\n')
        if secret_path.is_symlink() or secret_path.stat().st_mode & 0o077 or secret_path.read_text().strip() != token:
            raise RuntimeError('private metrics secret identity or permissions mismatch')
    compose = ['docker', 'compose', '--env-file', str(env_path), '-f', str(HERE / 'compose.yaml')]
    config = json.loads(subprocess.check_output([*compose, '--profile', '*', 'config', '--format', 'json'], timeout=15))
    validate(config)
    if args.action == 'deps':
        subprocess.run([*compose, 'up', '-d', '--wait', '--wait-timeout', '120', 'postgres', 'mysql', 'redis'], check=True, timeout=150)
    print(json.dumps({'passed': True, 'action': args.action, 'services_validated': sorted(config['services']), 'app_started': False, 'root': str(ROOT)}))


if __name__ == '__main__':
    main()
