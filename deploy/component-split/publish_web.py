#!/usr/bin/env python3
"""Publish a static lab release without stopping nginx or removing old chunks."""
import argparse
import fcntl
import json
import os
from pathlib import Path
import re
import shutil
import socket
import tempfile
import time


def publish(root, source, version, expected_current=None, verify_release=None):
    if not re.fullmatch(r'[a-zA-Z0-9][a-zA-Z0-9_.-]{0,95}', version):
        raise ValueError('invalid release version')
    releases = root / 'releases'
    releases.mkdir(mode=0o755, exist_ok=True)
    releases.chmod(0o755)
    with (root / '.publish.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if expected_current is not None and (root / 'current').resolve() != Path(expected_current):
            raise ValueError('current release changed')
        target = releases / version
        if source is not None:
            if target.exists():
                raise ValueError('immutable release already exists; select it to roll back')
            source = source.resolve()
            if target.resolve().is_relative_to(source):
                raise ValueError('release source contains its destination')
            if not (source / 'index.html').is_file():
                raise ValueError('release has no index.html')
            if any(p.is_symlink() or not (p.is_file() or p.is_dir()) for p in source.rglob('*')):
                raise ValueError('release contains a non-regular path')
            with tempfile.TemporaryDirectory(prefix='.publish-', dir=root) as temporary:
                staged = Path(temporary) / 'release'
                shutil.copytree(source, staged)
                (staged / '__web').mkdir(exist_ok=True)
                (staged / '__web/version.json').write_text(json.dumps({'success': True, 'data': {'version': version}}) + '\n')
                for path in [staged, *staged.rglob('*')]:
                    path.chmod(0o755 if path.is_dir() else 0o644)
                    if path.is_file():
                        with path.open('rb') as file:
                            os.fsync(file.fileno())
                staged.rename(target)
        if target.is_symlink() or not (target / 'index.html').is_file():
            raise ValueError('unknown release')
        if verify_release is not None:
            verify_release(target)
        current = root / 'current'
        previous = current.resolve() if current.exists() else None
        if previous is not None:
            if not previous.is_relative_to(root.resolve()):
                raise ValueError('current release escapes the lab')
            retained = root / 'retained'
            retained.mkdir(mode=0o755, exist_ok=True)
            retained.chmod(0o755)
            for path in previous.rglob('*'):
                relative = path.relative_to(previous)
                if path.is_symlink():
                    raise ValueError('current release contains a symlink')
                if path.is_file() and relative != Path('index.html') and relative.parts[0] != '__web':
                    destination = retained / relative
                    destination.parent.mkdir(mode=0o755, parents=True, exist_ok=True)
                    directory = destination.parent
                    while directory != retained:
                        directory.chmod(0o755)
                        directory = directory.parent
                    if not destination.exists():
                        os.link(path, destination)
        next_link = root / '.current-next'
        metadata = {'version': version, 'published_at': int(time.time()),
                    'previous_version': previous.name if previous else None}
        # Release assets remain immutable; activation metadata changes on rollback too.
        metadata_dir = target / '__web'
        metadata_dir.mkdir(mode=0o755, exist_ok=True)
        metadata_dir.chmod(0o755)
        with tempfile.NamedTemporaryFile(mode='w', dir=metadata_dir, delete=False) as output:
            metadata_path = Path(output.name)
            json.dump({'success': True, 'data': metadata}, output)
            output.write('\n')
            output.flush()
            os.fsync(output.fileno())
        metadata_path.chmod(0o644)
        metadata_path.replace(metadata_dir / 'version.json')
        next_link.unlink(missing_ok=True)
        next_link.symlink_to(target.relative_to(root))
        next_link.replace(current)
        for directory in (metadata_dir, releases, root):
            fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        return {'version': version, 'previous': previous.name if previous else None, 'old_assets_retained': True}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('version')
    parser.add_argument('--source', type=Path)
    args = parser.parse_args()
    root = Path('/data/new-api-component-split/artifacts/web')
    if socket.gethostname() != 'nec8' or os.geteuid() != 0 or root.is_symlink():
        raise RuntimeError('operator requires the isolated lab on host nec8')
    if args.source and not args.source.resolve().is_relative_to(Path('/data/new-api-component-split')):
        raise ValueError('source escapes the lab')
    print(json.dumps(publish(root, args.source, args.version)))
