import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import readline from 'node:readline'
import { spawn } from 'node:child_process'
import { fileURLToPath } from 'node:url'
import test from 'node:test'
import { Broker } from '../src/broker.js'

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..')
const BIN = path.join(ROOT, 'bin', 'parallel-work.js')
const ROOM = 'mcp-test-room'

class McpClient {
  constructor(args, options = {}) {
    this.child = spawn(process.execPath, [BIN, 'mcp', ...args], {
      cwd: options.cwd ?? process.cwd(),
      env: { ...process.env, ...options.env },
      stdio: ['pipe', 'pipe', 'pipe'],
    })
    this.lines = readline.createInterface({ input: this.child.stdout })
    this.pending = new Map()
    this.nextId = 1
    this.stderr = ''
    this.closed = false
    this.child.stderr.on('data', chunk => {
      this.stderr += String(chunk)
    })
    this.lines.on('line', line => {
      let message
      try {
        message = JSON.parse(line)
      } catch {
        return
      }
      const pending = this.pending.get(message.id)
      if (pending === undefined) return
      this.pending.delete(message.id)
      clearTimeout(pending.timer)
      if (message.error) pending.reject(new Error(message.error.message))
      else pending.resolve(message.result)
    })
  }

  request(method, params) {
    const id = this.nextId
    this.nextId += 1
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pending.delete(id)
        reject(new Error(`timed out waiting for ${method}; stderr: ${this.stderr}`))
      }, 8000)
      timer.unref()
      this.pending.set(id, { resolve, reject, timer })
      this.child.stdin.write(`${JSON.stringify({ jsonrpc: '2.0', id, method, params })}\n`)
    })
  }

  notify(method, params) {
    this.child.stdin.write(`${JSON.stringify({ jsonrpc: '2.0', method, params })}\n`)
  }

  async initialize() {
    const result = await this.request('initialize', {
      protocolVersion: '2025-06-18',
      capabilities: {},
      clientInfo: { name: 'parallel-work-test', version: '0.1.0' },
    })
    this.notify('notifications/initialized', {})
    return result
  }

  async callTool(name, args = {}) {
    const result = await this.request('tools/call', { name, arguments: args })
    const text = result.content?.[0]?.text ?? ''
    return { result, text, data: result.isError ? null : JSON.parse(text) }
  }

  async close() {
    if (this.closed) return
    this.closed = true
    this.child.stdin.end()
    await new Promise(resolve => {
      if (this.child.exitCode !== null) return resolve()
      const timer = setTimeout(() => {
        this.child.kill('SIGKILL')
        resolve()
      }, 2000)
      timer.unref()
      this.child.once('exit', () => {
        clearTimeout(timer)
        resolve()
      })
    })
    this.lines.close()
  }
}

test('two MCP peers exchange direct and broadcast messages', async t => {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'parallel-work-mcp-'))
  const project = path.join(home, 'project')
  fs.mkdirSync(project, { recursive: true })
  const a = new McpClient(['--home', home, '--room', ROOM, '--harness', 'claude-code', '--name', 'alpha'], { cwd: project })
  const b = new McpClient(['--home', home, '--room', ROOM, '--harness', 'codex', '--name', 'beta'], { cwd: project })
  t.after(async () => {
    await Promise.all([a.close(), b.close()])
    fs.rmSync(home, { recursive: true, force: true })
  })

  const init = await a.initialize()
  await b.initialize()
  assert.equal(init.serverInfo.name, 'parallel-work')
  assert.match(init.instructions, /equal authority/)

  const tools = await a.request('tools/list', {})
  assert.deepEqual(tools.tools.map(tool => tool.name), [
    'parallel_work_join',
    'parallel_work_list',
    'parallel_work_send',
    'parallel_work_inbox',
    'parallel_work_leave',
  ])

  const listed = await a.callTool('parallel_work_list')
  assert.equal(listed.result.isError, false)
  assert.deepEqual(listed.data.peers.map(peer => peer.name).sort(), ['alpha', 'beta'])
  assert.equal(listed.data.you.name, 'alpha')

  const waiting = b.callTool('parallel_work_inbox', { wait_seconds: 5 })
  await new Promise(resolve => setTimeout(resolve, 120))
  const sent = await a.callTool('parallel_work_send', { to: 'beta', message: 'hello from alpha' })
  assert.equal(sent.result.isError, false)
  assert.equal(sent.data.to.name, 'beta')
  const received = await waiting
  assert.equal(received.result.isError, false)
  assert.equal(received.data.messages.length, 1)
  assert.equal(received.data.messages[0].from.name, 'alpha')
  assert.equal(received.data.messages[0].body, 'hello from alpha')
  assert.ok(received.data.waited_seconds >= 0)

  const broadcast = await a.callTool('parallel_work_send', { message: 'status: tests pass' })
  assert.equal(broadcast.data.to, null)
  const next = await b.callTool('parallel_work_inbox', { wait_seconds: 0 })
  assert.equal(next.data.messages[0].body, 'status: tests pass')

  const error = await a.callTool('parallel_work_send', { to: 'missing-peer', message: 'hello' })
  assert.equal(error.result.isError, true)
  assert.match(error.text, /was not found/)

  const renamed = await b.callTool('parallel_work_join', { name: 'codex-builder' })
  assert.equal(renamed.data.you.name, 'codex-builder')

  await Promise.all([a.close(), b.close()])
  const broker = new Broker({ home })
  try {
    const peers = broker.listPeers(ROOM, { includeInactive: true })
    assert.equal(peers.length, 2)
    assert.ok(peers.every(peer => peer.active === false))
  } finally {
    broker.close()
  }
})
