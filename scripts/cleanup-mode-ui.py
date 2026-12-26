"""Run the built SPA in headless Chromium with all network requests intercepted."""
from pathlib import Path
import shutil
import sys
from urllib.parse import urlsplit

from playwright.sync_api import sync_playwright


dist = Path(sys.argv[1]).resolve()
risk = 'DELETE_CHANGED_OR_RECREATED_V1'
tasks = [dict(id=i, taskNo=f'LAB-{i}', mode=mode, status=state, version=4,
              approvalStatus='APPROVED' if state in ('PAUSED', 'APPROVED') else 'PENDING',
              acceptedRisk=risk if i in (5, 6) else None, clusterId=1, databaseNo=0,
              includePattern='lab:*', impactLimit=1, scanRatePerSecond=10)
         for i, (mode, state) in enumerate([
             ('STRICT', 'CREATED'), ('STRICT', 'APPROVED'), ('KEY_NAME', 'CREATED'),
             ('KEY_NAME', 'AWAITING_APPROVAL'), ('STRICT', 'PAUSED'),
             ('KEY_NAME', 'APPROVED'), ('KEY_NAME', 'PAUSED')])]


def check(browser, width):
    page = browser.new_page(viewport={'width': width, 'height': 880})
    page.set_default_timeout(8000)
    writes, errors = [], []
    page.on('pageerror', lambda error: errors.append(str(error)))

    def intercept(route):
        request = route.request
        path = urlsplit(request.url).path
        if not path.startswith('/api/'):
            file = (dist / (path.lstrip('/') or 'index.html')).resolve()
            return route.fulfill(path=file) if dist in file.parents and file.is_file() else route.abort()
        if request.method == 'POST':
            writes.append(request)
            data = {}
        elif path.endswith('/me'):
            data = dict(role='ADMIN', displayName='Lab')
        elif path.endswith('/csrf'):
            data = dict(headerName='X-CSRF', token='lab')
        elif path.endswith('/clusters'):
            data = dict(items=[dict(id=1, name='lab', mode='STANDALONE', environment='test')])
        elif path.endswith('/cleanup-governance-tasks'):
            data = tasks
        elif path.split('/')[-1].isdigit():
            data = dict(task=tasks[int(path.split('/')[-1])], runs=[], checkpoints=[])
        else:
            return route.abort()
        route.fulfill(json={'data': data})

    page.route('**/*', intercept)
    page.goto('http://127.0.0.1/#/cleanupGovernance')
    button = lambda text: page.get_by_role('button', name=text, exact=True)
    page.get_by_text('新建清理任务', exact=True).click()
    page.get_by_text('严格保护（默认，仅预检）', exact=True).first.wait_for()
    page.locator('.ant-modal-close').click()
    for index in (0, 1, 4, 2, 3, 5, 6):
        button(f'LAB-{index}').click()
        drawer = page.locator('.ant-drawer-content').last
        drawer.wait_for()
        assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
        assert drawer.evaluate('d=>d.getBoundingClientRect().width <= innerWidth+1')
        if index in (0, 1, 4):
            assert '受控停写证明' in drawer.inner_text()
            for label in ('开始执行', '恢 复', '跳过预检并执行'):
                assert button(label).count() == 0
        else:
            assert '同名重建' in drawer.inner_text()
            if index == 2:
                button('跳过预检并执行').click()
                page.locator('.ant-modal textarea').fill('lab')
                page.locator('.ant-modal input[type=checkbox]').check()
                button('确认执行').click()
            elif index == 3:
                page.locator('.ant-drawer-footer button').first.click()
                page.locator('.ant-modal textarea').fill('lab')
                button('接受风险并审批').click()
            else:
                page.locator('.ant-drawer-footer button').first.click()
                button('接受风险并执行').click()
            page.locator('.ant-modal').last.wait_for(state='hidden')
        page.locator('.ant-drawer-close').last.click()
        drawer.wait_for(state='hidden')
    assert len(writes) == 4 and not errors, (len(writes), errors)
    for request, action in zip(writes, ['skip-dry-run-and-start', 'approve', 'start', 'start']):
        assert request.url.endswith('/' + action)
        assert request.post_data_json['mode'] == 'KEY_NAME' and request.post_data_json['acceptedRisk'] == risk
        assert request.headers['if-match'] == '4' and request.headers['idempotency-key']
    print(f'width={width} strict guards=3 explicit name actions={len(writes)} errors={len(errors)}')
    page.close()


with sync_playwright() as playwright:
    chromium = playwright.chromium.launch(executable_path=shutil.which('chromium'))
    for size in (1440, 390):
        check(chromium, size)
    chromium.close()
