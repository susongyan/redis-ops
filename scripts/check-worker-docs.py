"""Static documentation contract. Run at the repository root with Python 3.10+ and PyYAML."""
from pathlib import Path
import re
import sys
import xml.etree.ElementTree as ET
import yaml

ROOT = Path(__file__).resolve().parents[1]
DOCS = ROOT / 'docs'
WORKER = ROOT / 'redis-ops-sync-worker'
SERVICE = WORKER / 'sync-service/src/main'
JAVA = '\n'.join(p.read_text() for p in (SERVICE / 'java').rglob('*.java'))
PLATFORM = ROOT / 'redis-ops-platform'
errors = []


def check(ok, message):
    if not ok:
        errors.append(message)


def rows(file):
    return [tuple(c.strip().strip('`') for c in line.strip('|').split('|'))
            for line in (DOCS / file).read_text().splitlines() if line.startswith('| `')]


def value(v):
    if isinstance(v, bool):
        return str(v).lower()
    return re.sub(r'^\$\{[^:]+:(.*)\}$', r'\1', str(v)) or '空串'


def configuration():
    base, example = [yaml.safe_load(p.read_text())['sync']['engine'] for p in
                     (SERVICE / 'resources/application.yml', WORKER / 'deploy/config/application.yml.example')]
    fields = rows('sync-worker-parameters.md')
    docs = {r[0]: r[1:4] for r in fields if len(r) == 5}
    checks = {r[0]: r[1] for r in fields if len(r) == 3}
    check(docs.keys() == base.keys(), f'YAML drift {docs.keys() ^ base.keys()}')
    check(not example.keys() - base.keys(), 'unexpected external keys')
    for k, v in base.items():
        env = 'SYNC_ENGINE_' + k.upper().replace('-', '_')
        check(docs.get(k) == (env, value(v), value(example.get(k, '—'))), 'default/example mismatch ' + k)
        if k != 'enabled':
            check(str(v).startswith('${' + env + ':'), 'env mismatch ' + k)
    root_env = dict(re.findall(r'^SYNC_ENGINE_([A-Z_]+)=(.*)$',
                    (ROOT / 'deploy/conf/redis-ops.env.example').read_text(), re.M))
    for key in ('lease-seconds', 'lease-renew-interval-ms', 'full-apply-pipeline-size'):
        check(root_env.get(key.upper().replace('-', '_')) == value(example[key]), 'root env drift ' + key)
    bindings = re.findall(r'\$\{sync\.engine\.([\w-]+):(.*?)\}"', JAVA)
    extra = {k for k, _ in bindings} - base.keys()
    check(extra == {k for k in checks if '.' not in k}, 'Java-only keys drift ' + str(extra))
    check({k for k, _ in bindings} | {'enabled'} == set(base) | extra, 'missing Java binding')
    check('name = "sync.engine.enabled", havingValue = "true"' in JAVA, 'enabled binding')
    for k, default in bindings:
        if k == 'incremental-apply-batch-max-bytes':
            check('is retired and ignored' in JAVA and checks.get(k) == '空串', 'retired setting')
        else:
            check((default or '空串') == (value(base[k]) if k in base else checks.get(k)), 'Java mismatch ' + k)
    platform = '\n'.join(p.read_text() for p in PLATFORM.glob('*/src/main/java/**/*.java'))
    pbase = yaml.safe_load((PLATFORM / 'bootstrap/src/main/resources/application.yml').read_text())
    platform_keys = set()
    for k, default in re.findall(r'\$\{(sync\.(?:worker|dispatch)\.[\w-]+):(\d+)\}', platform):
        platform_keys.add(k)
        check(checks.get(k) == default, 'Platform mismatch ' + k)
        _, group, key = k.split('.')
        check(value(pbase['sync'][group].get(key, default)) == default, 'Platform YAML drift ' + k)
    yaml_keys = {f'sync.{group}.{key}' for group in ('dispatch', 'worker') for key in pbase['sync'][group]}
    check(platform_keys == {k for k in checks if k.startswith('sync.')} and yaml_keys <= platform_keys,
          'Platform key drift')
    check(value(pbase['platform']['jobs']['enabled']) == checks.get('platform.jobs.enabled'), 'jobs gate')
    print(f'Worker YAML={len(base)} template={len(example)} Java-only={len(extra)}')
    print('Template overrides:', ', '.join(k for k in example if value(example[k]) != value(base[k])))


def metrics():
    actual = {name: kind for kind, name in re.findall(r'\.(counter|summary|timer)\("(sync_\w+)"', JAVA)}
    flow = next(SERVICE.rglob('SyncFlowMetrics.java')).read_text()
    actual.update({name: 'gauge' for name in re.findall(r'"(sync_\w+)"', flow.split('enum Reading')[1])})
    documented = {r[0]: r[1] for r in rows('sync-worker-metrics.md') if len(r) == 5}
    for k in actual.keys() | documented.keys():
        check(actual.get(k) == documented.get(k), 'meter name or type drift ' + k)
    print('Worker direct meters + Reading gauges:', len(actual))


def render(images):
    from playwright.sync_api import sync_playwright
    import shutil
    with sync_playwright() as session:
        browser = session.chromium.launch(executable_path=shutil.which('chromium'))
        page = browser.new_page()
        page.route('**/*', lambda route: route.abort())
        for image in images:
            page.set_content(image.read_text())
            ok = page.evaluate("""() => {
                const svg = document.querySelector("svg");
                const v = svg.viewBox.baseVal;
                const labels = [...svg.querySelectorAll("text")];
                return v.width > 0 && v.height > 0 && labels.length > 0 && labels.every(t => {
                    const r = t.getBBox();
                    return r.width > 0 && r.x >= 0 && r.y >= 0 && r.x+r.width <= v.width &&
                        r.y+r.height <= v.height && (+t.getAttribute('font-size') !== 16 || r.width <= 670);
                });
            }""")
            check(ok, 'SVG bounds ' + image.name)
        browser.close()
        print('Chromium rendered:', len(images))


def evidence():
    folder = DOCS / 'benchmarks/worker'
    report = (folder / 'README.md').read_text()
    columns = ('size_KiB actual_ops confirmed_ops guard_ms sampled_peak_gap_bytes gap_slope_Bps '
               'spool_bytes catchup_ms host_idle_pct heap_sample_max_MiB').split()
    count = 0
    for log in sorted(folder.glob('*.txt')):
        section = report.split(log.stem + '\n', 1)[-1].split('\n##', 1)[0]
        table = re.findall(r'^\|\d+ [^\n]+', section, re.M)
        values, expected, variant = {}, [], ''
        for line in log.read_text().splitlines():
            event, *fields = line.split()
            if event == 'SYNC_VARIANT':
                variant = fields[0]
            if event not in {'SYNC_CPU', 'SYNC_QUEUE', 'SYNC_LOAD_SAMPLE', 'SYNC_LOAD_RESULT'}:
                continue
            values.update(field.split('=', 1) for field in fields if '=' in field)
            if event == 'SYNC_LOAD_RESULT':
                index = len(expected) + 1
                mode = variant or values['mode']
                if log.stem == '51109613835':
                    mode += ' disk' if index <= 2 else ' tmpfs'
                label = f'{index} {mode}'
                expected.append('|' + '|'.join([label, *(values.get(k, '—') for k in columns)]) + '|')
                values = {}
        check(expected and table == expected, 'benchmark table drift ' + log.name)
        count += len(expected)
    check(count == 34, 'historical probe count changed')
    print('Historical window rows:', count)


def links():
    files = [ROOT / 'README.md', WORKER / 'README.md', DOCS / 'architecture-contract.md',
             DOCS / 'architecture.md', DOCS / 'deployment-delivery.md', DOCS / 'cross-idc-sync.md',
             DOCS / 'worker-doc-acceptance.md', *DOCS.glob('sync-*.md'), *DOCS.glob('benchmarks/worker/*.md')]
    files.extend((DOCS / 'adr').glob('*.md'))
    files.append(DOCS / 'reports/hybrid-m1-release.md')
    for number in range(83, 92):
        matches = list((DOCS / 'adr').glob(f'ADR-{number:03d}-*.md'))
        check(len(matches) == 1, f'expected exactly one ADR {number}: {matches}')
    count = 0
    for p in files:
        for link in re.findall(r'\]\(([^)\s]+)\)', p.read_text()):
            if link.startswith(('http:', 'https:', '#')):
                continue
            check((p.parent / link.split('#')[0]).exists(), f'{p.name} broken link {link}')
            count += 1
    images = list((DOCS / 'images').glob('sync-worker-seq-*.svg')) + [DOCS / 'images/sync-worker-failure-takeover.svg']
    check(len(images) >= 9, 'missing diagrams')
    design = (DOCS / 'sync-worker-design.md').read_text()
    tests = {p.stem for p in WORKER.glob('*/src/test/java/**/*Test.java')}
    for name in set(re.findall(r'\b[A-Z]\w+Test\b', design)):
        check(name in tests, 'unknown test ' + name)
    for image in images:
        root = ET.parse(image).getroot()
        check(root.tag.endswith('}svg') and image.name in design, 'missing SVG reference ' + image.name)
    if '--render' in sys.argv:
        render(images)
    print(f'Local paths={count} diagrams={len(images)}')


if __name__ == '__main__':
    configuration()
    metrics()
    evidence()
    links()
    if errors:
        sys.exit('\n'.join(errors))
