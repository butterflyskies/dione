import { lstat, mkdir, open, readdir, readFile, realpath, rename, unlink } from 'node:fs/promises'
import { dirname, join, resolve } from 'node:path'
import { randomUUID } from 'node:crypto'
import { NativeController, loadOrCreateSecret, sha256 } from './dione-native-core.mjs'
import { StdioMcpClient } from './mcp-client.mjs'

export const name = 'house-dione-native'
export const inject = ['agents', 'sessions']

export async function stopAttachment(attachment) {
  attachment?.controller?.stop()
  await attachment?.client?.close()
  await attachment?.task?.catch(() => {})
}

export async function privateEvidence(root, value) {
  await mkdir(root, { recursive: true, mode: 0o700 })
  const info = await lstat(root)
  if (!info.isDirectory() || info.isSymbolicLink() || info.uid !== process.getuid() || (info.mode & 0o777) !== 0o700 || await realpath(root) !== resolve(root)) {
    throw new Error('evidenceRoot must be an owned mode-0700 real directory')
  }
  const syncDirectory = async () => {
    const directory = await open(root, 'r')
    try { await directory.sync() } finally { await directory.close() }
  }
  const handle = (name, disposition) => {
    const path = join(root, name)
    const persist = async nextDisposition => {
      const temporary = join(root, `.${randomUUID()}.tmp`)
      const file = await open(temporary, 'wx', 0o600)
      try {
        await file.writeFile(`${JSON.stringify({ ...value, disposition: nextDisposition })}\n`)
        await file.sync()
      } finally { await file.close() }
      await rename(temporary, path)
      await syncDirectory()
    }
    return Object.freeze({
      pointer: `private-evidence:${sha256(name)}`,
      disposition,
      commit: () => persist('committed'),
      markUncertain: () => persist('quarantine_outcome_uncertain'),
      abort: async () => { await unlink(path); await syncDirectory() },
    })
  }
  for (const name of await readdir(root)) {
    if (!name.endsWith('.json')) continue
    const path = join(root, name)
    const fileInfo = await lstat(path)
    if (!fileInfo.isFile() || fileInfo.isSymbolicLink() || fileInfo.uid !== process.getuid() || (fileInfo.mode & 0o777) !== 0o600) {
      throw new Error('private evidence directory contains an unsafe entry')
    }
    const existing = JSON.parse(await readFile(path, 'utf8'))
    if (existing.eventId === value.eventId && existing.digest === value.digest) {
      if (existing.terminal !== value.terminal || existing.sessionId !== value.sessionId || existing.turn !== value.turn) {
        throw new Error('existing quarantine evidence contradicts this parser violation')
      }
      return handle(name, existing.disposition ?? 'legacy')
    }
  }
  const name = `${randomUUID()}.json`
  const path = join(root, name)
  const file = await open(path, 'wx', 0o600)
  try { await file.writeFile(`${JSON.stringify({ ...value, disposition: 'provisional' })}\n`); await file.sync() } finally { await file.close() }
  await syncDirectory()
  return handle(name, 'provisional')
}

export function apply(ctx, config) {
  const required = ['sessionId', 'logicalConsumer', 'secretPath', 'dioneCommand', 'dioneStateDir', 'evidenceRoot']
  for (const key of required) if (typeof config[key] !== 'string' || config[key].length === 0) throw new Error(`${key} is required`)
  let disposed = false
  let generation = 0
  let current
  let transition = Promise.resolve()

  const stopCurrent = async () => {
    const attachment = current
    current = undefined
    await stopAttachment(attachment)
  }

  const attach = agent => {
    if (agent.id !== config.sessionId) return
    const attachment = ++generation
    transition = transition.then(async () => {
      await stopCurrent()
      const durable = await ctx.sessions.flush(agent.session)
      if (!durable) throw new Error(`resident session ${config.sessionId} is not persistence-backed`)
      if (disposed || attachment !== generation) return
      const renewalSecret = await loadOrCreateSecret(config.secretPath)
      const state = { client: undefined, controller: undefined, task: undefined }
      current = state
      state.task = (async () => {
        const maxRestarts = config.maxRestarts ?? 3
        for (let attempt = 0; !disposed && attachment === generation && attempt <= maxRestarts; attempt += 1) {
          try {
            state.client = await StdioMcpClient.spawn({
              command: config.dioneCommand,
              args: ['--mode', 'dsh', '--mcp-authority-profile', 'dsh-plugin', '--config', join(config.dioneStateDir, 'config.toml')],
              env: { ...process.env, DIONE_STATE_DIR: config.dioneStateDir },
              cwd: dirname(config.dioneCommand),
            })
            state.controller = new NativeController({
              rpc: state.client, logicalConsumer: config.logicalConsumer, renewalSecret,
              sessionId: config.sessionId, agent,
              evidenceSink: value => privateEvidence(config.evidenceRoot, value),
              ttlSeconds: config.ttlSeconds, waitSeconds: config.waitSeconds, leaseSeconds: config.leaseSeconds,
            })
            await state.controller.ensure()
            while (!disposed && attachment === generation) await state.controller.tick()
            return
          } catch (error) {
            state.controller?.stop()
            await state.client?.close()
            state.client = undefined
            state.controller = undefined
            if (disposed || attachment !== generation) return
            if (/quarantined|retired|renewal secret/.test(error.message) || attempt === maxRestarts) throw error
            await new Promise(resolve => setTimeout(resolve, Math.min(250 * 2 ** attempt, 2000)))
          }
        }
      })()
      state.task.catch(error => ctx.logger.error(`house-dione-native stopped: ${error instanceof Error ? error.message : String(error)}`))
    }).catch(error => ctx.logger.error(`house-dione-native attach failed: ${error instanceof Error ? error.message : String(error)}`))
  }

  const existing = ctx.agents.get(config.sessionId)
  if (existing) attach(existing)
  const offStart = ctx.on('agent/session-start', ({ agent }) => attach(agent))
  const offDispose = ctx.on('agent/disposed', agent => {
    if (agent.id === config.sessionId) {
      generation += 1
      current?.controller?.stop()
      void current?.client?.close()
    }
  })
  ctx.effect(() => () => {
    disposed = true
    generation += 1
    current?.controller?.stop()
    void current?.client?.close()
    offStart()
    offDispose()
  }, name)
}
