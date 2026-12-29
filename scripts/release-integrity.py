"""Verify byte-for-byte migrations and stage an offline operator guide."""
from pathlib import Path
from hashlib import sha256
import argparse
import json
import re
import shutil
import subprocess
import zipfile

ROOT = Path(__file__).resolve().parents[1]
SQL = ROOT / 'redis-ops-platform/sql'
SOURCE = 'redis-ops-platform/bootstrap/src/main/resources/db/migration/'
PREFIX = 'BOOT-INF/classes/db/migration/'
FILES = {'schema.sql', 'seed.sql', 'flyway-baseline.sql', 'redis-governance-init.sql'}


def require(ok, message):
    if not ok:
        raise ValueError(message)


def digest(file):
    return sha256(file.read_bytes()).hexdigest()


def verify(jar, sql):
    manifest = json.loads((sql / 'manifest.json').read_text())
    require(manifest['sourceIncludesUncommittedMigrations'] is False, 'dirty baseline')
    expected = {}
    for n, row in enumerate(manifest['migrations'], 1):
        name = Path(row['path']).name
        require(row['path'] == SOURCE + name and re.fullmatch(fr'V{n}__.+\.sql', name), 'migration sequence')
        expected[name] = row['sha256']
    require(len(expected) == manifest['baselineVersion'] and expected, 'wrong baseline version')
    require(expected == {p.name: digest(p) for p in (ROOT / SOURCE).glob('V*__*.sql')}, 'source drift')
    require(manifest['files'] == {f: digest(sql / f) for f in FILES}, 'snapshot drift')
    with zipfile.ZipFile(jar) as archive:
        actual = {}
        for item in archive.infolist():
            if item.is_dir() or not item.filename.startswith(PREFIX):
                continue
            name = item.filename[len(PREFIX):]
            require(name not in actual, 'duplicate migration ' + name)
            actual[name] = sha256(archive.read(item)).hexdigest()
        require(actual == expected, 'JAR migration paths or bytes differ')
    print('verified', len(expected), 'migrations and', len(FILES), 'SQL files, platform SHA256', digest(jar))


def guide(stage):
    head = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=ROOT, text=True).strip()
    pending = [ROOT / 'docs' / name for name in ('platform-deployment.md', 'sync-worker-deployment.md',
                                                 'sync-worker-design.md', 'sync-buffer-api.md')]
    seen = set()
    while pending:
        source = pending.pop()
        if source in seen:
            continue
        seen.add(source)
        target = stage / source.relative_to(ROOT)
        target.parent.mkdir(parents=True, exist_ok=True)
        if source.suffix != '.md':
            shutil.copyfile(source, target)
            continue

        def reference(match):
            link = match.group(1)
            if link.startswith(('https://', 'http://', '#', 'mailto:')):
                return match[0]
            path, _, fragment = link.partition('#')
            actual = (source.parent / path).resolve()
            relative = actual.relative_to(ROOT)
            require(actual.exists(), f'{source.name}: {path}')
            if relative.parts[0] == 'docs' and actual.suffix in ('.md', '.svg', '.txt', '.png', '.csv'):
                pending.append(actual)
                return match[0]
            if (stage / relative).is_file():
                return match[0]
            kind = 'tree' if actual.is_dir() else 'blob'
            url = f'https://github.com/susongyan/redis-ops/{kind}/{head}/{relative}'
            return '](' + url + ('#' + fragment if fragment else '') + ')'

        target.write_text(re.sub(r'\]\(([^)\s]+)\)', reference, source.read_text()))
    for name in ('platform-deployment.md', 'sync-worker-deployment.md'):
        (stage / name).write_text(f'[部署说明](docs/{name})\n')
    print('staged guide files', len(seen))


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--stage', type=Path)
    args = parser.parse_args()
    if args.stage:
        stage = args.stage.resolve()
        db = stage / 'redis-ops-platform/sql'
        shutil.copytree(SQL / 'latest', db / 'latest')
        shutil.copyfile(SQL / '10-worker-grants.sql.template', db / '10-worker-grants.sql.template')
        verify(stage / 'app/platform.jar', db / 'latest')
        guide(stage)
        with (stage / 'SHA256SUMS').open('x') as sums:
            for path in sorted(stage.rglob('*')):
                if path.is_file() and path.name != 'SHA256SUMS':
                    print(digest(path), path.relative_to(stage), sep='  ', file=sums)
    else:
        jar, = (ROOT / 'redis-ops-platform/bootstrap/target').glob('*.jar')
        verify(jar, SQL / 'latest')
