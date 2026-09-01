import { spawn } from 'node:child_process'
import { createInterface } from 'node:readline'

export class StdioMcpClient {
  constructor(child) {
    this.child = child
    this.nextId = 1
    this.pending = new Map()
    this.closed = false
    this.lines = createInterface({ input: child.stdout })
    this.lines.on('line', line => this.#receive(line))
    child.once('exit', (code, signal) => this.#close(new Error(`Dione exited code=${code} signal=${signal}`)))
    child.once('error', error => this.#close(error))
  }

  static async spawn({ command, args, env = process.env, cwd }) {
    const child = spawn(command, args, { cwd, env, stdio: ['pipe', 'pipe', 'inherit'] })
    const client = new StdioMcpClient(child)
    try {
      await client.request('initialize', { protocolVersion: '2025-11-25', capabilities: {}, clientInfo: { name: 'house-dione-native', version: '0.1.0' } })
      child.stdin.write(`${JSON.stringify({ jsonrpc: '2.0', method: 'notifications/initialized', params: {} })}\n`)
      return client
    } catch (error) {
      await client.close()
      throw error
    }
  }

  #receive(line) {
    let frame
    try { frame = JSON.parse(line) } catch { return this.#close(new Error('Dione returned malformed JSON')) }
    if (frame.id === undefined) return
    const pending = this.pending.get(frame.id)
    if (!pending) return this.#close(new Error('Dione returned an unknown response id'))
    this.pending.delete(frame.id)
    frame.error ? pending.reject(new Error(frame.error.message ?? 'Dione request failed')) : pending.resolve(frame.result)
  }

  #close(error) {
    if (this.closed) return
    this.closed = true
    for (const pending of this.pending.values()) pending.reject(error)
    this.pending.clear()
  }

  request(method, params = {}) {
    if (this.closed) return Promise.reject(new Error('Dione MCP client is closed'))
    const id = this.nextId++
    return new Promise((resolve, reject) => {
      this.pending.set(id, { resolve, reject })
      this.child.stdin.write(`${JSON.stringify({ jsonrpc: '2.0', id, method, params })}\n`, error => {
        if (error) { this.pending.delete(id); reject(error) }
      })
    })
  }

  async call(name, args = {}) {
    const result = await this.request('tools/call', { name, arguments: args })
    const text = result?.content?.find(block => block.type === 'text')?.text
    if (typeof text !== 'string') throw new Error(`Dione ${name} returned no text result`)
    const value = JSON.parse(text)
    if (result.isError || value.error) throw new Error(`Dione ${name}: ${value.error ?? 'tool error'}`)
    return value
  }

  async close() {
    if (this.child.exitCode !== null || this.child.signalCode !== null) {
      this.#close(new Error('Dione MCP client closed'))
      return
    }
    this.child.stdin.end()
    this.child.kill('SIGTERM')
    let timer
    await Promise.race([
      new Promise(resolve => this.child.once('exit', resolve)),
      new Promise(resolve => { timer = setTimeout(() => { this.child.kill('SIGKILL'); resolve() }, 2000) }),
    ]).finally(() => clearTimeout(timer))
    this.#close(new Error('Dione MCP client closed'))
  }
}
