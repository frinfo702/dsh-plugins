import { ParallelWorkError } from './errors.js'
import { assertPeerName } from './broker.js'

const JOIN = {
  name: 'parallel_work_join',
  description: 'Set or change your peer name so other agents can address you. A peer identity is created automatically; use a short, recognizable name such as codex-reviewer. Names are unique in the room.',
  parameters: {
    type: 'object',
    properties: {
      name: {
        type: 'string',
        description: 'Peer name, 1-48 letters, digits, dot, underscore, or hyphen, starting with a letter or digit. Omit to keep the automatic name.',
      },
    },
  },
}

const LIST = {
  name: 'parallel_work_list',
  description: 'List peers in this workspace room with their harness, name, recent activity, and your unread count. Use a peer name or id as the target of parallel_work_send.',
  parameters: {
    type: 'object',
    properties: {
      include_inactive: {
        type: 'boolean',
        description: 'Include peers that left or stopped heartbeating. Defaults to false.',
      },
    },
  },
}

const SEND = {
  name: 'parallel_work_send',
  description: 'Send a direct message to one peer, or broadcast to the room by omitting to. Messages are durable: DSH peers receive them automatically, and other harnesses receive them on their next parallel_work_inbox or wait call.',
  parameters: {
    type: 'object',
    properties: {
      to: {
        type: 'string',
        description: 'Peer name or id. Omit to broadcast to every other active peer in the room.',
      },
      message: {
        type: 'string',
        description: 'Message text, at most 12000 characters. Include concrete context: files, findings, decisions, blockers, or the acceptance criteria you need.',
      },
    },
    required: ['message'],
  },
}

const INBOX = {
  name: 'parallel_work_inbox',
  description: 'Read peer messages addressed to you, including broadcasts. With no since, returns unread messages and advances your cursor. Set wait_seconds to block until a message arrives when none are waiting.',
  parameters: {
    type: 'object',
    properties: {
      since: {
        type: 'integer',
        description: 'Message id to read after. Omit to read unread messages; set a value to reread history without changing your cursor.',
      },
      wait_seconds: {
        type: 'number',
        description: 'Seconds to wait for a message when none are unread, from 0 through 60. Defaults to 0.',
      },
      limit: {
        type: 'integer',
        description: 'Maximum messages to return, 1 through 100. Defaults to 50.',
      },
      mark_read: {
        type: 'boolean',
        description: 'Whether an unread read advances the cursor. Defaults to true. Ignored when since is set.',
      },
    },
  },
}

const LEAVE = {
  name: 'parallel_work_leave',
  description: 'Leave the room and mark yourself inactive. Other peers stop seeing you as active, and your name can be reused. Call parallel_work_join to rejoin.',
  parameters: {
    type: 'object',
    properties: {},
  },
}

/** Model-facing definitions shared by DSH and MCP. */
export const TOOL_SPECS = Object.freeze([JOIN, LIST, SEND, INBOX, LEAVE])

/** Return JSON Schema tool declarations for MCP. */
export function mcpToolDeclarations() {
  return TOOL_SPECS.map(spec => ({
    name: spec.name,
    description: spec.description,
    inputSchema: spec.parameters,
  }))
}

/** Validate an object argument map. */
function objectArgs(args) {
  if (args === undefined || args === null) return {}
  if (typeof args !== 'object' || Array.isArray(args)) {
    throw new ParallelWorkError('tool arguments must be an object', 'INVALID_ARGUMENT')
  }
  return args
}

/** Read an optional string argument. */
function optionalString(args, key) {
  const value = args[key]
  if (value === undefined || value === null) return undefined
  if (typeof value !== 'string') throw new ParallelWorkError(`${key} must be a string`, 'INVALID_ARGUMENT')
  return value
}

/** Read an optional boolean argument. */
function optionalBoolean(args, key) {
  const value = args[key]
  if (value === undefined || value === null) return undefined
  if (typeof value !== 'boolean') throw new ParallelWorkError(`${key} must be a boolean`, 'INVALID_ARGUMENT')
  return value
}

/**
 * Execute one peer tool for a session. Both transports call this so the
 * model-visible behavior stays identical.
 * @param {import('./session.js').PeerSession} session
 * @param {string} name
 * @param {unknown} rawArgs
 * @param {{ signal?: AbortSignal }} [context]
 * @returns {Promise<object>}
 */
export async function callTool(session, name, rawArgs, context = {}) {
  const args = objectArgs(rawArgs)
  switch (name) {
    case 'parallel_work_join': {
      const peerName = optionalString(args, 'name')
      if (peerName !== undefined) assertPeerName(peerName)
      session.join(peerName)
      return {
        you: session.info(),
        room: session.roomId,
        joined: true,
      }
    }
    case 'parallel_work_list': {
      const includeInactive = optionalBoolean(args, 'include_inactive') ?? false
      const result = session.list(includeInactive)
      return {
        room: session.roomId,
        you: { ...session.info(), unread: result.unread },
        peers: result.peers,
      }
    }
    case 'parallel_work_send': {
      const to = optionalString(args, 'to')
      if (typeof args.message !== 'string') throw new ParallelWorkError('message must be a string', 'INVALID_ARGUMENT')
      const result = session.send(to === '' || to === '*' || to === '@all' ? undefined : to, args.message)
      return result
    }
    case 'parallel_work_inbox': {
      const since = args.since
      if (since !== undefined && since !== null && (!Number.isSafeInteger(since) || since < 0)) {
        throw new ParallelWorkError('since must be a non-negative integer message id', 'INVALID_ARGUMENT')
      }
      const waitSeconds = args.wait_seconds
      if (waitSeconds !== undefined && waitSeconds !== null && (typeof waitSeconds !== 'number' || !Number.isFinite(waitSeconds))) {
        throw new ParallelWorkError('wait_seconds must be a number from 0 through 60', 'INVALID_ARGUMENT')
      }
      const limit = args.limit
      if (limit !== undefined && limit !== null && !Number.isSafeInteger(limit)) {
        throw new ParallelWorkError('limit must be an integer from 1 through 100', 'INVALID_ARGUMENT')
      }
      const markRead = optionalBoolean(args, 'mark_read')
      const result = await session.inbox({
        since: since ?? undefined,
        waitSeconds: waitSeconds ?? 0,
        limit: limit ?? 50,
        markRead: markRead ?? true,
        signal: context.signal,
      })
      return {
        messages: result.messages,
        cursor: result.cursor,
        waited_seconds: result.waitedSeconds,
      }
    }
    case 'parallel_work_leave': {
      if (!session.joined) return { left: false, room: session.roomId }
      const peer = session.info()
      session.leave()
      return { left: true, name: peer.name, room: session.roomId }
    }
    default:
      throw new ParallelWorkError(`unknown parallel work tool "${name}"`, 'UNKNOWN_TOOL')
  }
}
