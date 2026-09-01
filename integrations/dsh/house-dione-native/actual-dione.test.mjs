import assert from 'node:assert/strict'
import { mkdtemp, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import test from 'node:test'
import { StdioMcpClient } from './mcp-client.mjs'

test('actual Dione DSH profile and logical ensure compose over stdio', {
  skip: process.env.DIONE_TEST_BINARY ? false : 'set DIONE_TEST_BINARY for the joint fixture',
  timeout: 15_000,
}, async () => {
  const state = await mkdtemp(join(tmpdir(), 'dione-dsh-joint-'))
  const config = join(state, 'config.toml')
  await writeFile(config, '', { mode: 0o600 })
  const client = await StdioMcpClient.spawn({
    command: process.env.DIONE_TEST_BINARY,
    args: ['--mode', 'dsh', '--mcp-authority-profile', 'dsh-plugin', '--config', config],
    env: { ...process.env, DIONE_STATE_DIR: state, DISCORD_BOT_TOKEN: 'fixture-token' },
    cwd: state,
  })
  try {
    const listed = await client.request('tools/list', {})
    assert.deepEqual(listed.tools.map(tool => tool.name).sort(), [
      'ack_published_event', 'ack_silenced_event', 'ensure_logical_consumer',
      'enter_consumer_quarantine', 'logical_consumer_status', 'next_logical_event',
      'reply_for_event',
    ])
    const ensured = await client.call('ensure_logical_consumer', {
      logical_consumer: 'fixture-dsh', renewal_secret: '0123456789abcdef0123456789abcdef', ttl_seconds: 300,
    })
    assert.equal(ensured.logical_consumer, 'fixture-dsh')
    assert.equal(ensured.primary, false)
    const status = await client.call('logical_consumer_status', {
      logical_consumer: 'fixture-dsh', renewal_secret: '0123456789abcdef0123456789abcdef', generation_id: ensured.generation_id,
    })
    assert.equal(status.logical_consumer, 'fixture-dsh')
    assert.equal(status.generation_id, ensured.generation_id)
  } finally {
    await client.close()
  }
})
