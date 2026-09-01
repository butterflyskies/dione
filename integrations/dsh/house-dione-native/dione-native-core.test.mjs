import assert from 'node:assert/strict'
import { chmod, mkdtemp, readFile, stat } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import test from 'node:test'
import { NativeController, eventEnvelope, loadOrCreateSecret, parseTerminalAction, processLease } from './dione-native-core.mjs'
import { privateEvidence } from './index.mjs'

const notification = { jsonrpc: '2.0', method: 'notifications/claude/channel', params: { content: 'hello', meta: { chat_id: '1515538364571586628', message_id: '1544170679224631366', user_id: '161358348577406976', user: 'syn' } } }
const lease = { event_id: 7, delivery_token: 'token', lease_expires_at: '2026-09-01T01:00:00Z', consumer_id: 'codex-consumer-1', event: notification, publication: null }

test('renewal secret is durably created once with mode 0600', async () => {
  const root = await mkdtemp(join(tmpdir(), 'dione-secret-'))
  const path = join(root, 'renewal-secret')
  const first = await loadOrCreateSecret(path)
  const second = await loadOrCreateSecret(path)
  assert.equal(first, second)
  assert.equal((await stat(path)).mode & 0o777, 0o600)
  assert.equal((await readFile(path, 'utf8')).trim(), first)
  await chmod(path, 0o644)
  await assert.rejects(loadOrCreateSecret(path), /mode-0600/)
})

test('private quarantine evidence is opaque, private, and retry-idempotent', async () => {
  const root = join(await mkdtemp(join(tmpdir(), 'dione-evidence-parent-')), 'evidence')
  const value = { eventId: 7, digest: 'a'.repeat(64), terminal: 'not json', sessionId: 'janus', turn: 3 }
  const first = await privateEvidence(root, value)
  const second = await privateEvidence(root, value)
  assert.equal(first.pointer, second.pointer)
  assert.equal((await stat(root)).mode & 0o777, 0o700)
  const entries = await import('node:fs/promises').then(fs => fs.readdir(root))
  assert.equal(entries.length, 1)
  assert.match(entries[0], /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}\.json$/)
  assert.notEqual(entries[0], `${value.eventId}-${value.digest}.json`)
  assert.equal((await stat(join(root, entries[0]))).mode & 0o777, 0o600)
  await first.markUncertain()
  assert.equal(JSON.parse(await readFile(join(root, entries[0]), 'utf8')).disposition, 'quarantine_outcome_uncertain')
  await first.commit()
  assert.equal(JSON.parse(await readFile(join(root, entries[0]), 'utf8')).disposition, 'committed')
})

test('event envelope and terminal parser are strict and closed', () => {
  assert.equal(eventEnvelope(lease).provenance.eventId, '7')
  assert.deepEqual(parseTerminalAction('{"action":"silence"}'), { action: 'silence' })
  assert.deepEqual(parseTerminalAction('{"action":"reply","content":"hi"}'), { action: 'reply', content: 'hi' })
  assert.throws(() => parseTerminalAction('{"action":"silence","extra":true}'), /unknown field/)
  assert.throws(() => eventEnvelope({ ...lease, extra: true }), /unknown field/)
})

function completedEvents(text) {
  const envelope = eventEnvelope(lease)
  return [
    { seq: 0, type: 'turn/start', data: { turn: 3 } },
    { seq: 1, type: 'step/start', data: { turn: 3, step: 1 } },
    { seq: 2, type: 'user/message', data: { turn: 3, source: { kind: 'plugin', plugin: 'house-dione-native', coordinate: 'dione/7', provenance: envelope.provenance } } },
    { seq: 3, type: 'assistant/message', data: { turn: 3, message: { content: [{ type: 'text', text }] } } },
    { seq: 4, type: 'turn/end', data: { turn: 3, reason: { kind: 'completed' } } },
  ]
}

test('silence settles without publication and published redelivery skips the model', async () => {
  const calls = []
  const rpc = { call: async (name, args) => { calls.push([name, args]); return { ok: true } } }
  const agent = { session: { events: completedEvents('{"action":"silence"}') }, followup() { assert.fail('must replay') }, whenIdle: async () => {} }
  const identity = { logical_consumer: 'janus-dsh', renewal_secret: 'x'.repeat(32), generation_id: 'generation-1' }
  await processLease({ rpc, identity, lease, agent, sessionId: 'janus', evidenceSink: async () => 'private-evidence:' + '0'.repeat(64) })
  assert.equal(calls[0][0], 'ack_silenced_event')
  calls.length = 0
  await processLease({ rpc, identity, lease: { ...lease, publication: { state: 'published', message_id: '55' } }, agent, sessionId: 'janus', evidenceSink: async () => '' })
  assert.equal(calls[0][0], 'ack_published_event')
})

test('reply uses only the event-bound publication saga', async () => {
  const calls = []
  const rpc = { call: async (name, args) => {
    calls.push([name, args])
    return name === 'reply_for_event' ? { published: true, message_id: '99' } : { acknowledged: true }
  } }
  const agent = { session: { events: completedEvents('{"action":"reply","content":"hello"}') }, followup() {}, whenIdle: async () => {} }
  const identity = { logical_consumer: 'janus-dsh', renewal_secret: 'x'.repeat(32), generation_id: 'generation-1' }
  await processLease({ rpc, identity, lease, agent, sessionId: 'janus', evidenceSink: async () => '' })
  assert.equal(calls[0][0], 'reply_for_event')
  assert.equal(calls[0][1].content, 'hello')
  assert.equal(calls[0][1].event_id, 7)
  assert.equal(calls[1][0], 'ack_published_event')
})

test('disposed attachment cannot publish after its resident turn completes', async () => {
  let release
  const calls = []
  const rpc = { call: async (name, args) => { calls.push([name, args]); return { published: true } } }
  const events = completedEvents('{"action":"reply","content":"late"}').slice(0, 3)
  const agent = { session: { events }, followup() {}, whenIdle: () => new Promise(resolve => { release = resolve }) }
  let current = true
  const pending = processLease({ rpc, identity: { logical_consumer: 'janus-dsh', renewal_secret: 'x'.repeat(32), generation_id: 'generation-1' }, lease, agent, sessionId: 'janus', evidenceSink: async () => '', isCurrent: () => current })
  current = false
  events.push(...completedEvents('{"action":"reply","content":"late"}').slice(3))
  release()
  await assert.rejects(pending, /no longer current/)
  assert.equal(calls.length, 0)
})

test('ensure never assumes primary and tick leases through the fenced generation', async () => {
  const calls = []
  const rpc = { call: async (name, args) => {
    calls.push([name, args])
    if (name === 'ensure_logical_consumer') return { generation_id: 'generation-1', primary: false }
    return { timeout: true }
  } }
  const controller = new NativeController({ rpc, logicalConsumer: 'janus-dsh', renewalSecret: 'x'.repeat(32), sessionId: 'janus', agent: {}, evidenceSink: async () => '' })
  const ensured = await controller.ensure()
  assert.equal(ensured.primary, false)
  await controller.tick()
  assert.equal(calls[1][0], 'next_logical_event')
  assert.equal(calls[1][1].generation_id, 'generation-1')
})
