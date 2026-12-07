#!/usr/bin/env python3
"""Relocate one completed cloud Kafka store while benchmark hosts are idle.

Run as root on the benchmark server after mounting a dedicated archive volume.
Only explicit completed pair identities are accepted. An interrupted attempt is
retained for inspection, never automatically retried or overwritten.
"""
import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess


def run(*args):
    return subprocess.run(args, check=True, text=True, capture_output=True).stdout.strip()


def inventory(root):
    """Hash regular files and reject links/devices; include restoration metadata."""
    root = Path(root)
    if root.is_symlink() or not root.is_dir():
        raise ValueError('store must be an ordinary directory')
    result = []
    total = 0
    paths = [root]
    for directory, folders, files in os.walk(root, followlinks=False):
        paths.extend(Path(directory) / name for name in folders + files)
        if len(paths) > 100000:
            raise ValueError('archive exceeds entry limit')
    for path in sorted(paths):
        info = path.lstat()
        row = dict(path=str(path.relative_to(root)), mode=stat.S_IMODE(info.st_mode),
                   uid=info.st_uid, gid=info.st_gid)
        if stat.S_ISDIR(info.st_mode):
            row['type'] = 'directory'
        elif stat.S_ISREG(info.st_mode):
            total += info.st_size
            if total > 500 * 1024**3:
                raise ValueError('archive exceeds byte limit')
            with path.open('rb') as stream:
                digest = hashlib.file_digest(stream, 'sha256').hexdigest()
            after = path.lstat()
            if (info.st_ino, info.st_size, info.st_mtime_ns) != (
                    after.st_ino, after.st_size, after.st_mtime_ns):
                raise ValueError('source changed during hashing')
            row.update(type='file', size=info.st_size, sha256=digest)
        else:
            raise ValueError('archive contains a link or special file')
        result.append(row)
    return result


def require_idle(unit, invocation):
    observed = dict(line.split('=', 1) for line in run(
        'systemctl', 'show', unit, '-p', 'MainPID', '-p', 'SubState',
        '-p', 'InvocationID', '-p', 'Result', '-p', 'ExecMainStatus').splitlines())
    if observed != dict(MainPID='0', SubState='exited', InvocationID=invocation,
                        Result='success', ExecMainStatus='0'):
        raise ValueError('original benchmark invocation is not completed successfully')
    if run('docker', 'ps', '-q'):
        raise ValueError('a container is running')
    java = subprocess.run(['pgrep', '-x', 'java'], capture_output=True)
    if java.returncode != 1:
        raise ValueError('Java is running or its state could not be verified')


def sync_directory(path):
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def relocate(source, destination, expected, save, reclaim):
    """Both directories must be on separately verified filesystems and idle."""
    incoming = destination.with_name(destination.name + '.incoming')
    retired = source.with_name(source.name + '.archive-verified')
    for path in (destination, incoming, retired):
        if path.exists() or path.is_symlink():
            raise FileExistsError(f'{path}: inspect previous attempt')
    incoming.mkdir()
    save('copying', source_manifest=expected)
    run('rsync', '-aHAX', '--numeric-ids', '--', str(source) + '/', str(incoming) + '/')
    if inventory(incoming) != expected or inventory(source) != expected:
        raise ValueError('source/archive verification mismatch; original retained')
    # Flush all destination data and metadata before permitting source reclamation.
    for row in expected:
        path = incoming / row['path']
        if row['type'] == 'file':
            with path.open('rb') as file:
                os.fsync(file.fileno())
    for row in reversed(expected):
        if row['type'] == 'directory':
            sync_directory(incoming / row['path'])
    incoming.rename(destination)
    sync_directory(destination.parent)
    save('verified', archive=str(destination))
    if not reclaim:
        return
    # Durable evidence and an intact verified archive precede every source removal.
    # The original path remains usable for historical inspection via the symlink.
    source.rename(retired)
    source.symlink_to(destination, target_is_directory=True)
    sync_directory(source.parent)
    save('reclaiming', retired=str(retired))
    shutil.rmtree(retired)
    sync_directory(source.parent)
    save('complete')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('label')
    parser.add_argument('--invocation', required=True)
    parser.add_argument('--archive-uuid', required=True)
    parser.add_argument('--reclaim', action='store_true', help='remove verified original copy')
    args = parser.parse_args()
    if not re.fullmatch('[a-z0-9][a-z0-9-]{0,39}', args.label):
        parser.error('invalid pair label')
    if not re.fullmatch('[a-f0-9]{32}', args.invocation):
        parser.error('invalid original invocation')
    if not re.fullmatch('[a-f0-9-]{36}', args.archive_uuid):
        parser.error('invalid archive filesystem UUID')
    if os.geteuid() != 0:
        parser.error('root is required to preserve ownership')
    home = Path('/home/ubuntu')
    archive = Path('/mnt/omb-archive')
    with (home / 'omb-pair.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        require_idle(f'omb-cloud-pair-{args.label}.service', args.invocation)
        if archive.is_symlink() or not archive.is_mount():
            raise ValueError('archive is not a dedicated mount')
        if run('findmnt', '-n', '-o', 'UUID', '--target', str(archive)) != args.archive_uuid:
            raise ValueError('wrong archive filesystem')
        source = home / f'omb-pair-{args.label}-kafka-data'
        if source.stat().st_dev == archive.stat().st_dev:
            raise ValueError('archive and benchmark storage must be separate')
        evidence = home / 'results' / f'omb-pair-{args.label}'
        if not (evidence / 'complete.txt').is_file():
            raise ValueError('completed benchmark evidence is missing')
        journal = evidence / 'archive-relocation.json'
        state = dict(label=args.label, invocation=args.invocation, source=str(source),
                     archive_uuid=args.archive_uuid, reclaim=args.reclaim)
        with journal.open('x') as file:
            json.dump(dict(state, phase='requested'), file)
            file.flush()
            os.fsync(file.fileno())
        def save(phase, **extra):
            state.update(phase=phase, **extra)
            temporary = journal.with_suffix('.incoming')
            with temporary.open('w') as file:
                json.dump(state, file, indent=2)
                file.flush()
                os.fsync(file.fileno())
            temporary.replace(journal)
            sync_directory(journal.parent)
        expected = inventory(source)
        size = sum(row.get('size', 0) for row in expected)
        if shutil.disk_usage(archive).free < size + 10 * 1024**3:
            raise ValueError('insufficient archive capacity')
        relocate(source, archive / source.name, expected, save, args.reclaim)
        print(json.dumps(dict(phase=state['phase'], archived_bytes=size)))


if __name__ == '__main__':
    main()
