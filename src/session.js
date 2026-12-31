import { randomBytes } from 'node:crypto'
import { ParallelWorkError } from './errors.js'

/** Strip broker-private fields from a peer row. */
function visiblePeer(row) {
  return {
    id: row.id,
    name: row.name,
    harness: row.harness,
    transport: row.transport,
    cwd: row.cwd ?? undefined,
    joinedAt: new Date(row.created_at).toISOString(),
    lastSeenAt: new Date(row.last_seen_at).toISOString(),
  }
}

/**
 * One agent's membership in a room. The broker stores the shared state; this
 * object keeps the local identity and whether the agent currently joined.
 */
export class PeerSession {
  /**
   * @param {{
   *   broker: import('./broker.js').Broker,
   *   roomId: string,
   *   harness: string,
   *   name?: string,
   *   transport?: 'dsh' | 'mcp' | 'cli',
   *   sessionId?: string | null,
   *   cwd?: string,
   *   pid?: number,
   *   token?: string,
   *   reuseSession?: boolean,
   * }} options
   */
  constructor(options) {
    this.broker = options.broker
    this.roomId = options.roomId
    this.harness = options.harness
    this.transport = options.transport ?? 'mcp'
    this.sessionId = options.sessionId ?? null
    this.cwd = options.cwd ?? process.cwd()
    this.pid = options.pid ?? process.pid
    this.token = options.token ?? randomBytes(24).toString('hex')
    this.reuseSession = options.reuseSession ?? this.sessionId !== null
    this.preferredName = options.name
    this.peer = null
    this.joined = false
  }

  /** Join the room, reusing this DSH session's or MCP session's prior identity. */
  start(name = this.preferredName) {
    const row = this.broker.registerPeer({
      roomId: this.roomId,
      name,
      harness: this.harness,
      transport: this.transport,
      sessionId: this.sessionId,
      cwd: this.cwd,
      pid: this.pid,
      token: this.token,
      reuseSession: this.reuseSession,
    })
    this.peer = row
    this.preferredName = row.name
    this.joined = true
    return this.info()
  }

  /** Rejoin after leaving, or change the peer's name. */
  join(name) {
    if (this.peer === null) {
      return this.start(name ?? this.preferredName)
    }
    if (!this.joined) {
      this.broker.reactivatePeer(this.roomId, this.peer.id)
      this.joined = true
    }
    if (name !== undefined && name !== this.peer.name) {
      this.peer = this.broker.renamePeer(this.roomId, this.peer.id, name)
      this.preferredName = this.peer.name
    }
    return this.info()
  }

  /** Mark the peer inactive and stop receiving until joined again. */
  leave() {
    if (this.peer === null || !this.joined) return
    this.broker.leavePeer(this.roomId, this.peer.id)
    this.joined = false
  }

  /** Refresh the peer's heartbeat. */
  heartbeat() {
    if (this.peer !== null && this.joined) this.broker.touchPeer(this.peer.id)
  }

  /** Require a joined identity before a room action. */
  requireJoined() {
    if (this.peer === null || !this.joined) {
      throw new ParallelWorkError('this peer has not joined; call parallel_work_join first', 'PEER_NOT_JOINED')
    }
    return this.peer
  }

  /** Public identity without the broker token or private session id. */
  info() {
    const peer = this.requireJoined()
    return visiblePeer(peer)
  }

  /** Send a message through the broker. */
  send(to, body) {
    const peer = this.requireJoined()
    return this.broker.sendMessage({ roomId: this.roomId, fromPeerId: peer.id, to, body })
  }

  /** Read or wait for incoming messages. */
  inbox(options) {
    const peer = this.requireJoined()
    return this.broker.readInbox({ ...options, roomId: this.roomId, peerId: peer.id })
  }

  /** List visible peers and include this caller's unread count. */
  list(includeInactive = false) {
    const peer = this.requireJoined()
    return {
      peers: this.broker.listPeers(this.roomId, { includeInactive }),
      unread: this.broker.unreadCount(this.roomId, peer.id),
    }
  }

}
