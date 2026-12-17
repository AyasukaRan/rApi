"""Protect rApi numbered tags and attach the first 13 releases without rebuilding."""
import argparse
import re
import subprocess


REGISTRY = 'ghcr.io/ayasukaran/rapi'
# Public GHCR manifest digests in successful home workflow order, starting at v1.0.0.
HISTORICAL_DIGESTS = (
    'sha256:6c66da331087bec6e2221d287e9426bbfa0a0819c02c116466fadbcee402ee98',
    'sha256:0ba9718e4c734ce6c81dee612ad03010ed330287ec9a9cbb2ce4eee9a2e46f95',
    'sha256:638384d697eacc3a1c1aeba02b01314a2a0a8b0b70a2e80035f16f80407fa814',
    'sha256:6b8e5e8c3b95aeb21f95238d7c70594bd56b9331f9888a5594ef8228d4359861',
    'sha256:b68ee819aa84b5234b977e95390d8d77beb5114e8593f760340bb40822d9be96',
    'sha256:991a3d769a67f3ab9f67971eca8fd1650626dbec138e475334b3197fae9d152f',
    'sha256:51d3c32c457e9dd0dba8a4eaf0ac12a94b54f652ca181eb973e3f58c99f47360',
    'sha256:611da59124001d10fdece18986955660b612cde78af0364e4d54510ef3f9ab25',
    'sha256:5bbdcd1f63c868ee3d4942d667aa441972348c023ae9fb567e225f0791ce8050',
    'sha256:6e099505efceaa69164fe30d11baf3fc9cb0bb90cfa0fc628d2dbc02d35720b3',
    'sha256:3ba3e8f0b7233ed3b00497de6c7514a7db35fbc0ce4d2e02bbdf0e436018fff3',
    'sha256:fa402c008f6cf6887b165ab1297d65affa29bcd53f898e20d8838bbdf1565abc',
    'sha256:fbb2a9174afbd512df465e882f2a79654302e681c2604c98d39ee5b838009eda',
)


def remote_digest(version):
    target = f'{REGISTRY}:{version}'
    result = subprocess.run(['docker', 'buildx', 'imagetools', 'inspect', target, '--format', '{{.Manifest.Digest}}'],
                            text=True, capture_output=True, timeout=90)
    if result.returncode:
        if result.stderr.strip() == f'ERROR: {target}: not found':
            return None
        raise RuntimeError(f'Cannot verify registry tag {version}')
    digest = result.stdout.strip()
    if not re.fullmatch(r'sha256:[0-9a-f]{64}', digest):
        raise RuntimeError(f'Invalid registry digest for {version}')
    return digest


def missing_version(version, digest):
    if not re.fullmatch(r'v1\.0\.(?:0|[1-9][0-9]*)', version) or not re.fullmatch(r'sha256:[0-9a-f]{64}', digest):
        raise ValueError('Invalid release version or digest')
    existing = remote_digest(version)
    if existing is not None and existing != digest:
        raise RuntimeError(f'Refusing to replace {version} with a different image')
    return existing is None


def backfill():
    for index, digest in enumerate(HISTORICAL_DIGESTS):
        version = f'v1.0.{index}'
        if missing_version(version, digest):
            subprocess.run(['docker', 'buildx', 'imagetools', 'create', '--prefer-index=false',
                            '--tag', f'{REGISTRY}:{version}', f'{REGISTRY}@{digest}'], check=True, timeout=180)
            if remote_digest(version) != digest:
                raise RuntimeError(f'Historical image mismatch for {version}')
        print(f'Verified {version}', flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest='action', required=True)
    check = actions.add_parser('check')
    check.add_argument('version')
    check.add_argument('digest')
    actions.add_parser('backfill')
    args = parser.parse_args()
    if args.action == 'check':
        missing_version(args.version, args.digest)
    else:
        backfill()
