import assert from 'node:assert/strict'
import { chmod, mkdtemp, readFile, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import test from 'node:test'
import { stopAttachment } from './index.mjs'
import { StdioMcpClient } from './mcp-client.mjs'

async function assertProcessExited(pid) {
  const deadline = Date.now() + 2000
  while (Date.now() < deadline) {
    try { process.kill(pid, 0) } catch (error) {
      if (error.code === 'ESRCH') return
      throw error
    }
    await new Promise(resolve => setTimeout(resolve, 20))
  }
  assert.fail(`process ${pid} did not exit within 2 seconds`)
}

test('expected stale task rejection cannot abort replacement teardown', async () => {
  const calls = []
  await stopAttachment({
    controller: { stop() { calls.push('stop') } },
    client: { async close() { calls.push('close') } },
    task: Promise.reject(new Error('stale in-flight tick')),
  })
  assert.deepEqual(calls, ['stop', 'close'])
})

test('failed initialize kills the unreturned child', async () => {
  const root = await mkdtemp(join(tmpdir(), 'dione-mcp-handshake-'))
  const script = join(root, 'reject.mjs')
  const pidFile = join(root, 'pid')
  await writeFile(script, `
    import { writeFileSync } from 'node:fs'
    import { createInterface } from 'node:readline'
    writeFileSync(process.argv[2], String(process.pid))
    createInterface({ input: process.stdin }).once('line', line => {
      const request = JSON.parse(line)
      process.stdout.write(JSON.stringify({ jsonrpc: '2.0', id: request.id, error: { code: -32000, message: 'no' } }) + '\\n')
      setInterval(() => {}, 1000)
    })
  `, { mode: 0o700 })
  await chmod(script, 0o700)
  await assert.rejects(
    StdioMcpClient.spawn({ command: process.execPath, args: [script, pidFile], cwd: root }),
    /no/,
  )
  const pid = Number(await readFile(pidFile, 'utf8'))
  await assertProcessExited(pid)
})

test('malformed initialize output also kills the unreturned child', async () => {
  const root = await mkdtemp(join(tmpdir(), 'dione-mcp-malformed-handshake-'))
  const script = join(root, 'malformed.mjs')
  const pidFile = join(root, 'pid')
  await writeFile(script, `
    import { writeFileSync } from 'node:fs'
    import { createInterface } from 'node:readline'
    writeFileSync(process.argv[2], String(process.pid))
    createInterface({ input: process.stdin }).once('line', () => {
      process.stdout.write('not-json\\n')
      setInterval(() => {}, 1000)
    })
  `, { mode: 0o700 })
  await chmod(script, 0o700)
  await assert.rejects(
    StdioMcpClient.spawn({ command: process.execPath, args: [script, pidFile], cwd: root }),
    /malformed JSON/,
  )
  const pid = Number(await readFile(pidFile, 'utf8'))
  await assertProcessExited(pid)
})
