import {nameConsent, authorized} from './cleanupMode.js'
import test from 'node:test'
import assert from 'node:assert/strict'
import { api } from './api.js'

test('both skip-and-start requests carry explicit consent, reason, CSRF and version', async () => {
  const original = globalThis.fetch, calls = []
  globalThis.fetch = async (url, options) => {
    calls.push({ url, options })
    return { ok: true, status: 200, json: async () => ({ data: url.endsWith('/csrf') ? { headerName: 'X-CSRF-TOKEN', token: 'test-token' } : { status: 'RUNNING' } }) }
  }
  try {
    await api.skipTtlGovernanceDryRunAndStart(1, 7, 'CHG-1')
    const consent = nameConsent({mode:'KEY_NAME'})
    assert.deepEqual(consent, {mode:'KEY_NAME',acceptedRisk:'DELETE_CHANGED_OR_RECREATED_V1'})
    await api.skipCleanupGovernanceDryRunAndStart(2, 8, 'CHG-2', consent)
    const writes = calls.filter(c => c.options.method === 'POST')
    assert.equal(writes.length, 2)
    for (const [index, call] of writes.entries()) {
      assert.ok(call.url.endsWith('/skip-dry-run-and-start'))
      assert.deepEqual(JSON.parse(call.options.body), { reason: `CHG-${index + 1}`, confirmed: true, ...(index ? consent : {}) })
      assert.equal(call.options.headers['If-Match'], String(7 + index))
      assert.ok(call.options.headers['Idempotency-Key'])
      assert.equal(call.options.headers['X-CSRF-TOKEN'], 'test-token')
    }
  } finally { globalThis.fetch = original }
})

test('legacy and strict tasks cannot receive name consent', () => {
  for (const mode of [undefined, 'STRICT', 'invalid']) {
    assert.throws(()=>nameConsent({mode}))
    assert.equal(authorized({mode,approvalStatus:'APPROVED'}),false)
  }
  assert.equal(authorized({mode:'KEY_NAME',approvalStatus:'APPROVED'}),false)
})
