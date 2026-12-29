"""Mutation controls over packaged migrations. No changes to built artifacts."""
from pathlib import Path
import runpy
import tempfile
import warnings
import zipfile

module = runpy.run_path(str(Path(__file__).with_name('release-integrity.py')))
jar, = (module['ROOT'] / 'redis-ops-platform/bootstrap/target').glob('*.jar')
sql = module['SQL'] / 'latest'
verify = module['verify']
verify(jar, sql)
with zipfile.ZipFile(jar) as original, tempfile.TemporaryDirectory() as tmp:
    files = {p: original.read(p) for p in original.namelist()
             if p.startswith(module['PREFIX']) and p.endswith('.sql')}
    last = max(files, key=lambda p: int(Path(p).name.split('__')[0][1:]))
    for mutation in ['missing', 'changed', 'duplicate']:
        path = Path(tmp) / (mutation + '.jar')
        with zipfile.ZipFile(path, 'w') as output:
            for name, data in files.items():
                if name != last or mutation == 'duplicate':
                    output.writestr(name, data)
            if mutation == 'changed':
                output.writestr(last, files[last] + b'\n')
            if mutation == 'duplicate':
                with warnings.catch_warnings():
                    warnings.filterwarnings('ignore', 'Duplicate name:')
                    output.writestr(last, files[last])
        try:
            verify(path, sql)
        except ValueError as error:
            print('rejected', mutation, error)
        else:
            raise AssertionError('accepted ' + mutation)
