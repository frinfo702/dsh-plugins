import { createHash, randomBytes } from 'node:crypto'
import readline from 'node:readline'
import { Broker } from './broker.js'
import { PeerSession } from './session.js'
import { resolveRoom } from './room.js'
import { callTool, mcpToolDeclarations } from './tools.js'

const SERVER_NAME = 'parallel-work'
const SERVER_VERSION = '0.1.0'
const LATEST_PROTOCOL = '2025-06-18'
const HEARTBEAT_MS = 15_000

const INSTRUCTIONS = [
  'Parallel work is a peer-to-peer room shared with DeepSeek Harness, Claude Code, Codex, agy, and other agents.',
  'Every peer has equal authority; there is no lead or subagent tree.',
  'Call parallel_work_join to choose a short name, parallel_work_list to discover peers, parallel_work_send to message one peer or broadcast, and parallel_work_inbox with wait_seconds to receive messages.',
  'Messages are durable, but this harness only receives them when a tool call reads the inbox. Call parallel_work_inbox with wait_seconds whenever you are waiting for a reply.',
].join(' ')

/** Normalize a harness label from arguments or environment. */
export function normalizeHarness(value) {
  const harness = String(value ?? '')
    .toLowerCase()
    .replace(/[^a-z0-9._-]+/g, '-')
    .replace(/^[^a-z0-9]+|[^a-z0-9]+$/g, '')
    .slice(0, 32)
  return harness || 'other'
}

/** Infer which harness launched this MCP process. */
export function detectHarness(explicit, env = process.env) {
  if (explicit) return normalizeHarness(explicit)
  if (env.PARALLEL_WORK_HARNESS) return normalizeHarness(env.PARALLEL_WORK_HARNESS)
  if (env.CLAUDECODE || env.CLAUDE_CODE_ENTRYPOINT || env.CLAUDE_CODE_VERSION) return 'claude-code'
  if (env.CODEX_HOME || env.CODEX_SANDBOX || env.CODEX_THREAD_ID || env.CODEX_SESSION_ID) return 'codex'
  if (env.AGY_SESSION_ID || env.ANTIGRAVITY_SESSION_ID || env.AGY_HOME) return 'agy'
  return 'other'
}

const SESSION_ID_KEYS = [
  'CLAUDE_SESSION_ID',
  'CLAUDE_CODE_SESSION_ID',
  'CODEX_THREAD_ID',
  'CODEX_SESSION_ID',
  'AGY_SESSION_ID',
  'ANTIGRAVITY_SESSION_ID',
]

/** Read a stable harness session id when the harness exposes one. */
export function detectSessionId(env = process.env) {
  for (const key of SESSION_ID_KEYS) {
    const value = env[key]
    if (typeof value === 'string' && value.trim() !== '') return value.trim()
  }
  return null
}

/** Derive a stable peer name from a harness session id. */
function sessionName(harness, sessionId) {
  if (sessionId === null) return undefined
  const digest = createHash('sha256').update(`${harness}:${sessionId}`).digest('hex').slice(0, 6)
  return `${harness}-${digest}`
}

/** Write one JSON-RPC message to stdout. */
function send(message) {
  process.stdout.write(`${JSON.stringify(message)}\n`)
}

/** Write one successful JSON-RPC response. */
function reply(id, result) {
  send({ jsonrpc: '2.0', id, result })
}

/** Write one JSON-RPC error response. */
function fail(id, code, message, data) {
  send({
    jsonrpc: '2.0',
    id,
    error: { code, message, ...(data === undefined ? {} : { data }) },
  })
}

/**
 * Run the MCP stdio server until stdin closes or the process is stopped.
 * Stdout carries only newline-delimited JSON-RPC messages.
 * @param {{ home?: string, room?: string, name?: string, harness?: string, cwd?: string, staleMs?: number }} [options]
 */
export async function runMcpServer(options = {}) {
  const cwd = options.cwd ?? process.cwd()
  const resolved = resolveRoom({ cwd, explicit: options.room, home: options.home })
  const harness = detectHarness(options.harness)
  const sessionId = detectSessionId()
  const broker = new Broker({
    home: resolved.home,
    ...(options.staleMs === undefined ? {} : { staleMs: options.staleMs }),
  })
  const session = new PeerSession({
    broker,
    roomId: resolved.id,
    harness,
    name: options.name ?? sessionName(harness, sessionId),
    transport: 'mcp',
    sessionId,
    cwd,
    pid: process.pid,
    reuseSession: sessionId !== null,
    token: randomBytes(24).toString('hex'),
  })
  try {
    session.start()
  } catch (error) {
    // Keep the server alive so the agent can choose a different name with join.
    process.stderr.write(`[parallel-work] could not auto-join: ${error instanceof Error ? error.message : String(error)}\n`)
  }

  const heartbeat = setInterval(() => {
    try {
      session.heartbeat()
    } catch {
      // A closed broker during shutdown is expected.
    }
  }, HEARTBEAT_MS)
  heartbeat.unref()

  const active = new Map()
  let cleaned = false
  const cleanup = () => {
    if (cleaned) return
    cleaned = true
    clearInterval(heartbeat)
    for (const controller of active.values()) controller.abort()
    active.clear()
    try {
      session.leave()
    } catch {
      // Best effort during shutdown.
    }
    try {
      broker.close()
    } catch {
      // Best effort during shutdown.
    }
  }
  const shutdown = () => {
    cleanup()
    process.exitCode = 0
  }
  process.once('SIGINT', () => {
    shutdown()
    process.exit(0)
  })
  process.once('SIGTERM', () => {
    shutdown()
    process.exit(0)
  })
  process.once('exit', cleanup)

  /** Execute one model tool call and return MCP content. */
  async function callModelTool(name, args, controller) {
    try {
      const result = await callTool(session, name, args, { signal: controller.signal })
      return {
        content: [{ type: 'text', text: JSON.stringify(result) }],
        isError: false,
      }
    } catch (error) {
      if (error?.name === 'AbortError') throw error
      return {
        content: [{ type: 'text', text: error instanceof Error ? error.message : String(error) }],
        isError: true,
      }
    }
  }

  /** Handle one decoded JSON-RPC message. */
  async function handle(message) {
    if (message === null || typeof message !== 'object' || Array.isArray(message)) {
      fail(null, -32600, 'invalid request')
      return
    }
    const { id, method, params } = message
    const isRequest = id !== undefined
    if (method === 'notifications/cancelled') {
      const requestId = params?.requestId
      const controller = active.get(requestId)
      if (controller !== undefined) {
        active.delete(requestId)
        controller.abort()
      }
      return
    }
    if (method === 'initialize') {
      const requested = typeof params?.protocolVersion === 'string' && params.protocolVersion !== ''
        ? params.protocolVersion
        : LATEST_PROTOCOL
      reply(id, {
        protocolVersion: requested,
        capabilities: { tools: { listChanged: false } },
        serverInfo: { name: SERVER_NAME, version: SERVER_VERSION },
        instructions: INSTRUCTIONS,
      })
      return
    }
    if (method === 'ping') {
      if (isRequest) reply(id, {})
      return
    }
    if (method === 'tools/list') {
      reply(id, { tools: mcpToolDeclarations() })
      return
    }
    if (method === 'tools/call') {
      const name = params?.name
      if (typeof name !== 'string' || name === '') {
        fail(id, -32602, 'tools/call requires a tool name')
        return
      }
      const controller = new AbortController()
      active.set(id, controller)
      try {
        const result = await callModelTool(name, params?.arguments ?? {}, controller)
        if (!controller.signal.aborted) reply(id, result)
      } catch (error) {
        if (controller.signal.aborted || error?.name === 'AbortError') {
          // The client cancelled; the protocol allows omitting the response.
        } else {
          fail(id, -32603, error instanceof Error ? error.message : String(error))
        }
      } finally {
        active.delete(id)
      }
      return
    }
    if (!isRequest) return
    fail(id, -32601, `method not found: ${String(method)}`)
  }

  const lines = readline.createInterface({ input: process.stdin, crlfDelay: Infinity })
  lines.on('line', line => {
    const trimmed = line.trim()
    if (trimmed === '') return
    let message
    try {
      message = JSON.parse(trimmed)
    } catch {
      fail(null, -32700, 'parse error')
      return
    }
    void handle(message).catch(error => {
      process.stderr.write(`[parallel-work] request failed: ${error instanceof Error ? error.stack : String(error)}\n`)
      if (message?.id !== undefined) fail(message.id, -32603, error instanceof Error ? error.message : String(error))
    })
  })
  lines.on('close', () => {
    cleanup()
  })
  await new Promise(resolve => lines.once('close', resolve))
  cleanup()
}
