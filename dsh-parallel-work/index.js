import { randomBytes, randomUUID } from 'node:crypto'
import { Broker } from './src/broker.js'
import { ParallelWorkError } from './src/errors.js'
import { peerPrompt, wakeMessage } from './src/protocol.js'
import { findProjectRoot, normalizeRoomId, resolveHome, roomIdFor } from './src/room.js'
import { PeerSession } from './src/session.js'
import { callTool, TOOL_SPECS } from './src/tools.js'

/** Cordis plugin name. */
export const name = 'parallel-work'
/** Services the DSH host plugin needs from the standard profile. */
export const inject = ['tools', 'agents', 'systemPrompt']

const DEFAULT_POLL_MS = 600
const DEFAULT_STALE_MS = 60_000
const DEFAULT_MAX_MESSAGE_CHARS = 12_000

/** Read and validate plugin configuration from the patch row. */
function readConfig(config = {}) {
  const pollIntervalMs = config.pollIntervalMs ?? DEFAULT_POLL_MS
  const staleMs = config.staleMs ?? DEFAULT_STALE_MS
  const maxMessageChars = config.maxMessageChars ?? DEFAULT_MAX_MESSAGE_CHARS
  if (!Number.isSafeInteger(pollIntervalMs) || pollIntervalMs < 25 || pollIntervalMs > 60_000) {
    throw new ParallelWorkError('pollIntervalMs must be an integer from 25 through 60000', 'INVALID_CONFIG')
  }
  if (!Number.isSafeInteger(staleMs) || staleMs < 1_000 || staleMs > 86_400_000) {
    throw new ParallelWorkError('staleMs must be an integer from 1000 through 86400000', 'INVALID_CONFIG')
  }
  if (!Number.isSafeInteger(maxMessageChars) || maxMessageChars < 100 || maxMessageChars > 100_000) {
    throw new ParallelWorkError('maxMessageChars must be an integer from 100 through 100000', 'INVALID_CONFIG')
  }
  return {
    home: resolveHome(config.home),
    room: config.room === undefined || config.room === null || config.room === '' ? undefined : normalizeRoomId(config.room),
    autoJoin: config.autoJoin !== false,
    pollIntervalMs,
    staleMs,
    maxMessageChars,
  }
}

/** Session id used to key DSH bindings and reuse a peer across resume. */
function sessionIdOf(agent) {
  return agent?.session?.id ?? agent?.id
}

/** Automatic DSH peer name derived from the session id. */
function automaticName(agent) {
  const id = String(sessionIdOf(agent) ?? '').replace(/[^A-Za-z0-9]/g, '').slice(0, 8).toLowerCase()
  return `dsh-${id || randomBytes(2).toString('hex')}`
}

/**
 * Register the parallel-work DSH tools, prompt section, and peer delivery loop.
 * @param {import('@deepseek-ai/cordis').Context} ctx - DSH plugin context.
 * @param {Record<string, unknown>} [config] - Patch row configuration.
 */
export function apply(ctx, config = {}) {
  const settings = readConfig(config)
  const broker = new Broker({
    home: settings.home,
    staleMs: settings.staleMs,
    maxMessageChars: settings.maxMessageChars,
  })
  /** @type {Map<string, { agent: any, room: { id: string, root: string, cwd: string }, session: PeerSession, sessionId: string }>} */
  const bindings = new Map()
  let disposed = false
  let delivering = false

  /** Read the agent's current working directory without assuming the service exists. */
  function cwdFor(agent) {
    const workingDirectory = ctx.get?.('workingDirectory')
    if (workingDirectory !== undefined && agent?.session !== undefined) {
      try {
        return workingDirectory.get(agent.session)
      } catch {
        // Fall back to the recorded session directory.
      }
    }
    return agent?.session?.header?.cwd ?? process.cwd()
  }

  /** Derive the room for an agent from its current workspace. */
  function roomFor(agent) {
    const cwd = cwdFor(agent)
    return { id: roomIdFor(cwd, settings.room), root: findProjectRoot(cwd), cwd }
  }

  /** Build one unregistered binding. */
  function newBinding(agent) {
    const room = roomFor(agent)
    const sessionId = sessionIdOf(agent)
    const session = new PeerSession({
      broker,
      roomId: room.id,
      harness: 'dsh',
      name: automaticName(agent),
      transport: 'dsh',
      sessionId,
      cwd: room.cwd,
      pid: process.pid,
      reuseSession: true,
    })
    return { agent, room, session, sessionId }
  }

  /** Start a peer, falling back to an automatic name on the rare name collision. */
  function startBinding(binding) {
    try {
      binding.session.start()
    } catch (error) {
      if (error?.code !== 'PEER_NAME_TAKEN') throw error
      binding.session.preferredName = undefined
      binding.session.start(undefined)
    }
  }

  /**
   * Return the agent's binding, creating it on first use. A session that
   * changed workspace gets a new peer in the new room.
   */
  function ensureBinding(agent, { join = true } = {}) {
    if (agent === undefined || agent === null) {
      throw new ParallelWorkError('parallel work tools require a calling agent', 'AGENT_REQUIRED')
    }
    const sid = sessionIdOf(agent)
    if (sid === undefined) throw new ParallelWorkError('agent has no session id', 'AGENT_REQUIRED')
    let binding = bindings.get(sid)
    if (binding === undefined) {
      binding = newBinding(agent)
      bindings.set(sid, binding)
    } else {
      binding.agent = agent
      const room = roomFor(agent)
      if (room.id !== binding.room.id) {
        try {
          binding.session.leave()
        } catch {
          // The old room may already be closed.
        }
        binding = newBinding(agent)
        bindings.set(sid, binding)
      }
    }
    if (join && !binding.session.joined) startBinding(binding)
    return binding
  }

  /** Resolve the binding a tool call should use. */
  function bindingForTool(agent, toolName) {
    if (agent === undefined || agent === null) {
      throw new ParallelWorkError(`${toolName} requires a calling agent`, 'AGENT_REQUIRED')
    }
    const sid = sessionIdOf(agent)
    let binding = sid === undefined ? undefined : bindings.get(sid)
    if (toolName === 'parallel_work_join') return ensureBinding(agent, { join: true })
    if (binding === undefined) {
      if (toolName === 'parallel_work_leave') return null
      if (!settings.autoJoin) {
        throw new ParallelWorkError('this peer has not joined; call parallel_work_join first', 'PEER_NOT_JOINED')
      }
      binding = ensureBinding(agent, { join: true })
    }
    if (binding.session.joined) binding.session.heartbeat()
    return binding
  }

  /** Deliver any unread peer messages to live DSH sessions. */
  async function deliverPending() {
    if (delivering || disposed) return
    delivering = true
    try {
      let liveAgents
      try {
        liveAgents = new Map((ctx.agents.list() ?? []).map(agent => [sessionIdOf(agent), agent]))
      } catch {
        return
      }
      for (const [sid, binding] of bindings) {
        if (disposed) return
        const agent = liveAgents.get(sid)
        if (agent === undefined || !binding.session.joined) continue
        binding.agent = agent
        binding.session.heartbeat()
        let claimed
        try {
          claimed = broker.claimMessages({
            roomId: binding.room.id,
            peerId: binding.session.peer.id,
            limit: 20,
          })
        } catch (error) {
          if (error?.code === 'PEER_NOT_FOUND' || error?.code === 'PEER_NOT_JOINED') continue
          throw error
        }
        if (claimed.messages.length === 0) continue
        const message = wakeMessage(claimed.messages, binding.room.id, randomUUID)
        try {
          if (agent.status === 'idle') agent.followup(message)
          else agent.steer(message)
        } catch (error) {
          broker.rewindCursor(binding.session.peer.id, claimed.previousCursor, claimed.cursor)
          ctx.logger?.warn?.(`parallel-work: could not deliver messages to ${sid}: ${error instanceof Error ? error.message : String(error)}`)
        }
      }
    } catch (error) {
      ctx.logger?.warn?.(`parallel-work: delivery failed: ${error instanceof Error ? error.stack : String(error)}`)
    } finally {
      delivering = false
    }
  }

  for (const spec of TOOL_SPECS) {
    const definition = {
      name: spec.name,
      description: spec.description,
      parameters: spec.parameters,
      host: 'independent',
      output: {
        schema: { type: 'string' },
        render: (_args, value) => [{ type: 'text', text: String(value) }],
      },
      async execute(args, exec) {
        const binding = bindingForTool(exec.agent, spec.name)
        if (binding === null) {
          return JSON.stringify({ left: false, room: roomFor(exec.agent).id })
        }
        const result = await callTool(binding.session, spec.name, args, { signal: exec.signal })
        return JSON.stringify(result)
      },
    }
    if (spec.name === 'parallel_work_list') definition.isConcurrencySafe = () => true
    ctx.effect(() => ctx.tools.register(definition), `parallel-work.${spec.name}`)
  }

  ctx.systemPrompt.section({
    name: 'parallel-work:peers',
    order: typeof ctx.systemPrompt.getSectionOrder === 'function' ? ctx.systemPrompt.getSectionOrder('TEAM_POLICY') : 600,
    interpolate: false,
    retirement: 'Parallel work is no longer available. Its peer messaging instructions no longer apply.',
    text: ({ agent } = {}) => {
      if (disposed || agent === undefined || agent === null) return ''
      const sid = sessionIdOf(agent)
      let binding = sid === undefined ? undefined : bindings.get(sid)
      if (binding === undefined && settings.autoJoin) {
        try {
          binding = ensureBinding(agent, { join: true })
        } catch {
          return ''
        }
      }
      if (binding === undefined || !binding.session.joined) return ''
      const unread = broker.unreadCount(binding.room.id, binding.session.peer.id)
      return peerPrompt({
        name: binding.session.peer.name,
        roomId: binding.room.id,
        unread,
      })
    },
  })

  ctx.on('agent/created', ({ agent }) => {
    if (disposed || !settings.autoJoin) return
    try {
      ensureBinding(agent, { join: true })
    } catch (error) {
      ctx.logger?.warn?.(`parallel-work: could not register ${sessionIdOf(agent)}: ${error instanceof Error ? error.message : String(error)}`)
    }
  })

  ctx.on('agent/disposed', ({ agent }) => {
    const sid = sessionIdOf(agent)
    const binding = sid === undefined ? undefined : bindings.get(sid)
    if (binding === undefined) return
    try {
      binding.session.leave()
    } catch {
      // Best effort while the agent is being torn down.
    }
    bindings.delete(sid)
  })

  if (settings.autoJoin) {
    for (const agent of ctx.agents.list() ?? []) {
      try {
        ensureBinding(agent, { join: true })
      } catch (error) {
        ctx.logger?.warn?.(`parallel-work: could not register ${sessionIdOf(agent)}: ${error instanceof Error ? error.message : String(error)}`)
      }
    }
  }

  const timer = setInterval(() => {
    void deliverPending()
  }, settings.pollIntervalMs)
  timer.unref?.()
  ctx.effect(() => () => {
    disposed = true
    clearInterval(timer)
    for (const binding of bindings.values()) {
      try {
        binding.session.leave()
      } catch {
        // Best effort during plugin unload.
      }
    }
    bindings.clear()
    broker.close()
  }, 'parallel-work.lifecycle')
}
