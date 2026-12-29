"""Built SPA, mock all HTTP responses, exercise both layouts."""
from pathlib import Path
import shutil
import sys
from urllib.parse import urlsplit
from playwright.sync_api import sync_playwright

root = Path(sys.argv[1]).resolve()
with sync_playwright() as pw:
    browser = pw.chromium.launch(executable_path=shutil.which('chromium'))
    for width in [390, 1440]:
        page = browser.new_page(viewport={'width': width, 'height': 880})
        page.set_default_timeout(8000)
        errors = []
        page.on('pageerror', lambda error: errors.append(error))

        def handle(route):
            request = route.request
            path = urlsplit(request.url).path
            if not path.startswith('/api/'):
                file = (root / (path.lstrip('/') or 'index.html')).resolve()
                return route.fulfill(path=file) if root in file.parents and file.is_file() else route.abort()
            if path.endswith('/sync-buffer-modes') or request.method != 'GET':
                errors.append(path)
                return route.abort()
            data = []
            if path.endswith('/me'):
                data = dict(role='ADMIN', displayName='Lab')
            if path.endswith('/clusters'):
                data = dict(items=[])
            route.fulfill(json={'data': data})

        page.route('**/*', handle)
        page.goto('http://127.0.0.1/#/syncTasks')
        page.get_by_text('新建同步任务', exact=True).click()
        radio = page.locator('.ant-modal input[type=radio][value=SPOOL]')
        radio.wait_for(state='attached')
        assert radio.is_checked()
        for mode, label in [('HYBRID', '全量直通，增量落盘'), ('MEMORY', '内存直通'), ('SPOOL', '落盘 Spool（默认）')]:
            page.locator('.ant-modal').get_by_text(label, exact=True).click()
            assert page.locator(f'.ant-modal input[type=radio][value={mode}]').is_checked()
        assert not errors, errors
        print(width, 'default=SPOOL choices=3 errors=0')
        page.close()
    browser.close()
