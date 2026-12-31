import fs from 'node:fs'
import path from 'node:path'
import { randomBytes } from 'node:crypto'
import { DatabaseSync } from 'node:sqlite'
import { ParallelWorkError } from './errors.js'

const PEER_NAME = /^[A-Za-z0-9][A-Za-z0-9._-]{0,47}$/
const HARNESS_NAME = /^[A-Za-z0-9][A-Za-z0-9._-]{0,31}$/
const TRANSPORTS = new Set(['dsh', 'mcp', 'cli'])
const MAX_LIMIT = 100
const SCHEMA_SQL = `
  CREATE TABLE IF NOT EXISTS peers (
    id TEXT PRIMARY KEY,
    room_id TEXT NOT NULL,
    name TEXT NOT NULL,
    name_key TEXT NOT NULL,
    harness TEXT NOT NULL,
    transport TEXT NOT NULL,
    session_id TEXT,
    cwd TEXT,
    pid INTEGER,
    token TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    last_seen_at INTEGER NOT NULL,
    active INTEGER NOT NULL DEFAULT 1,
    UNIQUE (room_id, name_key)
  );
  CREATE INDEX IF NOT EXISTS peers_room ON peers (room_id, active, last_seen_at);
  CREATE TABLE IF NOT EXISTS messages (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    room_id TEXT NOT NULL,
    from_peer_id TEXT NOT NULL,
    to_peer_id TEXT,
    body TEXT NOT NULL,
    created_at INTEGER NOT NULL
  );
  CREATE INDEX IF NOT EXISTS messages_room_seq ON messages (room_id, seq);
  CREATE INDEX IF NOT EXISTS messages_to ON messages (room_id, to_peer_id, seq);
  CREATE TABLE IF NOT EXISTS cursors (
    peer_id TEXT PRIMARY KEY,
    last_read_seq INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL
  );
`

/** Current time in epoch milliseconds. */
function now() {
  return Date.now()
}

/** Detect a transient SQLite busy failure. */
function isBusy(error) {
  return /database is locked|SQLITE_BUSY|database table is locked/i.test(String(error?.message ?? error))
}

/** Pause synchronously between startup retries. */
function pauseSync(ms) {
  Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms)
}

/** Initialize one connection, retrying the brief WAL switch race at startup. */
function initializeDatabase(db) {
  for (let attempt = 0; ; attempt += 1) {
    try {
      db.exec('PRAGMA busy_timeout = 5000')
      db.exec('PRAGMA journal_mode = WAL')
      db.exec('PRAGMA synchronous = NORMAL')
      db.exec('PRAGMA foreign_keys = ON')
      db.exec(SCHEMA_SQL)
      return
    } catch (error) {
      if (!isBusy(error) || attempt >= 40) throw error
      pauseSync(25 + Math.floor(Math.random() * 50))
    }
  }
}

/** Canonical name key used for uniqueness. */
function nameKey(name) {
  return name.toLowerCase()
}

/** Validate a peer name before it reaches SQLite or another model. */
export function assertPeerName(name) {
  if (typeof name !== 'string' || !PEER_NAME.test(name)) {
    throw new ParallelWorkError(
      'peer name must be 1-48 characters, start with a letter or digit, and contain only letters, digits, dot, underscore, or hyphen',
      'INVALID_PEER_NAME',
    )
  }
  return name
}

/** Validate a harness label. */
function assertHarness(harness) {
  if (typeof harness !== 'string' || !HARNESS_NAME.test(harness)) {
    throw new ParallelWorkError(
      'harness must be 1-32 characters, start with a letter or digit, and contain only letters, digits, dot, underscore, or hyphen',
      'INVALID_HARNESS',
    )
  }
  return harness
}

/** Validate a room id supplied by a caller. */
function assertRoom(roomId) {
  if (typeof roomId !== 'string' || roomId.length === 0) {
    throw new ParallelWorkError('a room is required', 'ROOM_REQUIRED')
  }
  return roomId
}

/** Clamp an integer option and reject values a caller cannot recover from. */
function parseInteger(value, name, { min, max, fallback }) {
  if (value === undefined || value === null) return fallback
  if (!Number.isSafeInteger(value) || value < min || value > max) {
    throw new ParallelWorkError(`${name} must be an integer from ${min} through ${max}`, 'INVALID_ARGUMENT')
  }
  return value
}

/** Convert an epoch timestamp to an ISO string. */
function iso(time) {
  return new Date(time).toISOString()
}

/** Strip private transport fields before showing a peer to a model. */
function publicPeer(row) {
  return {
    id: row.id,
    name: row.name,
    harness: row.harness,
    transport: row.transport,
    cwd: row.cwd ?? undefined,
    joinedAt: iso(row.created_at),
    lastSeenAt: iso(row.last_seen_at),
  }
}

/** Convert one joined message row into the model-facing shape. */
function publicMessage(row) {
  return {
    id: Number(row.seq),
    from: { id: row.from_peer_id, name: row.from_name, harness: row.from_harness },
    to: row.to_peer_id === null
      ? null
      : { id: row.to_peer_id, name: row.to_name, harness: row.to_harness },
    body: row.body,
    createdAt: iso(row.created_at),
  }
}

/** Abort error recognized by tool runtimes. */
function abortedError(signal) {
  const error = signal?.reason instanceof Error ? signal.reason : new Error('parallel work wait was cancelled')
  if (error.name !== 'AbortError') error.name = 'AbortError'
  return error
}

/** Resolve after a delay, rejecting if the caller cancels. */
function sleep(ms, signal) {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) return reject(abortedError(signal))
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', onAbort)
      resolve()
    }, ms)
    const onAbort = () => {
      clearTimeout(timer)
      reject(abortedError(signal))
    }
    signal?.addEventListener('abort', onAbort, { once: true })
  })
}

/**
 * File-backed peer broker shared by every harness on the same machine.
 * Messages and cursors live in SQLite so separate processes can read and
 * write without a daemon.
 */
export class Broker {
  /**
   * @param {{ home: string, staleMs?: number, maxMessageChars?: number }} options
   */
  constructor(options) {
    if (!options?.home) throw new ParallelWorkError('broker home is required', 'ROOM_REQUIRED')
    this.home = path.resolve(options.home)
    this.staleMs = options.staleMs ?? 60_000
    this.maxMessageChars = options.maxMessageChars ?? 12_000
    fs.mkdirSync(this.home, { recursive: true, mode: 0o700 })
    try {
      fs.chmodSync(this.home, 0o700)
    } catch {
      // A shared volume may not support chmod; the directory still exists.
    }
    this.dbPath = path.join(this.home, 'broker.sqlite')
    this.db = new DatabaseSync(this.dbPath)
    try {
      fs.chmodSync(this.dbPath, 0o600)
    } catch {
      // Best effort for the same reason as the directory.
    }
    try {
      initializeDatabase(this.db)
    } catch (error) {
      this.db.close()
      throw error
    }
    this.closed = false
  }

  /** Run a write transaction and roll back on any failure. */
  transaction(operation) {
    for (let attempt = 0; ; attempt += 1) {
      let started = false
      try {
        this.db.exec('BEGIN IMMEDIATE')
        started = true
        const result = operation()
        this.db.exec('COMMIT')
        return result
      } catch (error) {
        if (started) {
          try {
            this.db.exec('ROLLBACK')
          } catch {
            // Keep the original failure.
          }
        }
        if (!started && isBusy(error) && attempt < 40) {
          pauseSync(25 + Math.floor(Math.random() * 50))
          continue
        }
        throw error
      }
    }
  }

  /** Read one peer row by id, optionally ensuring its room. */
  row(roomId, peerId) {
    assertRoom(roomId)
    return this.db.prepare('SELECT * FROM peers WHERE room_id = ? AND id = ?').get(roomId, peerId)
  }

  /** Read one peer row by case-insensitive name. */
  rowByName(roomId, name) {
    return this.db.prepare('SELECT * FROM peers WHERE room_id = ? AND name_key = ?').get(roomId, nameKey(name))
  }

  /** Require a live, joined peer, optionally checking freshness. */
  requirePeer(roomId, peerId, { requireActive = true } = {}) {
    const peer = this.row(roomId, peerId)
    if (peer === undefined) throw new ParallelWorkError('peer identity not found; call parallel_work_join', 'PEER_NOT_FOUND')
    if (requireActive && peer.active !== 1) {
      throw new ParallelWorkError('this peer has left the room; call parallel_work_join to rejoin', 'PEER_NOT_JOINED')
    }
    return peer
  }

  /** Current read cursor for a peer. */
  cursorFor(peerId) {
    const row = this.db.prepare('SELECT last_read_seq FROM cursors WHERE peer_id = ?').get(peerId)
    return row === undefined ? 0 : Number(row.last_read_seq)
  }

  /** Write a cursor and return the applied value. */
  setCursor(peerId, seq) {
    this.db.prepare(`
      INSERT INTO cursors (peer_id, last_read_seq, updated_at) VALUES (?, ?, ?)
      ON CONFLICT(peer_id) DO UPDATE SET last_read_seq = excluded.last_read_seq, updated_at = excluded.updated_at
    `).run(peerId, seq, now())
    return seq
  }

  /**
   * Register or refresh a peer. A fresh peer with the same name and a
   * different token is rejected; a stale or left peer name can be reclaimed.
   * DSH sessions reuse their existing peer by session id so a restart keeps
   * unread messages.
   */
  registerPeer(options) {
    const {
      roomId,
      name: requestedName,
      harness,
      transport,
      sessionId = null,
      cwd = null,
      pid = null,
      token = null,
      reuseSession = false,
    } = options
    assertRoom(roomId)
    assertHarness(harness)
    if (!TRANSPORTS.has(transport)) throw new ParallelWorkError(`unsupported transport "${transport}"`, 'INVALID_TRANSPORT')
    if (requestedName !== undefined && requestedName !== null) assertPeerName(requestedName)
    const at = now()
    const secret = token ?? randomBytes(24).toString('hex')

    return this.transaction(() => {
      if (reuseSession && sessionId !== null) {
        const existing = this.db.prepare(`
          SELECT * FROM peers WHERE room_id = ? AND transport = ? AND session_id = ?
        `).get(roomId, transport, sessionId)
        if (existing !== undefined) {
          let name = existing.name
          if (requestedName !== undefined && requestedName !== null && nameKey(requestedName) !== existing.name_key) {
            name = this.claimName(roomId, requestedName, existing.id, at)
          }
          this.db.prepare(`
            UPDATE peers SET name = ?, name_key = ?, harness = ?, cwd = ?, pid = ?, token = ?,
              last_seen_at = ?, active = 1 WHERE id = ?
          `).run(name, nameKey(name), harness, cwd, pid, secret, at, existing.id)
          return this.row(roomId, existing.id)
        }
      }

      const generatedPrefix = requestedName === undefined || requestedName === null ? `${harness}-` : null
      for (let attempt = 0; attempt < 20; attempt += 1) {
        const candidate = generatedPrefix === null
          ? requestedName
          : `${generatedPrefix}${randomBytes(3).toString('hex').slice(0, 4)}`
        const existing = this.rowByName(roomId, candidate)
        if (existing === undefined) {
          const id = `p_${randomBytes(4).toString('hex')}`
          this.db.prepare(`
            INSERT INTO peers (id, room_id, name, name_key, harness, transport, session_id, cwd, pid, token, created_at, last_seen_at, active)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1)
          `).run(id, roomId, candidate, nameKey(candidate), harness, transport, sessionId, cwd, pid, secret, at, at)
          this.setCursor(id, 0)
          return this.row(roomId, id)
        }
        if (existing.token === secret) {
          this.db.prepare(`
            UPDATE peers SET name = ?, name_key = ?, harness = ?, cwd = ?, pid = ?, session_id = ?,
              last_seen_at = ?, active = 1 WHERE id = ?
          `).run(candidate, nameKey(candidate), harness, cwd, pid, sessionId, at, existing.id)
          return this.row(roomId, existing.id)
        }
        const fresh = existing.active === 1 && at - existing.last_seen_at <= this.staleMs
        if (fresh) {
          if (requestedName !== undefined && requestedName !== null) {
            throw new ParallelWorkError(
              `peer name "${candidate}" is already active; choose another name or message that peer`,
              'PEER_NAME_TAKEN',
            )
          }
          continue
        }
        const maxSeq = this.db.prepare('SELECT COALESCE(MAX(seq), 0) AS seq FROM messages WHERE room_id = ?').get(roomId).seq
        this.db.prepare(`
          UPDATE peers SET name = ?, name_key = ?, harness = ?, transport = ?, session_id = ?, cwd = ?, pid = ?,
            token = ?, last_seen_at = ?, active = 1 WHERE id = ?
        `).run(candidate, nameKey(candidate), harness, transport, sessionId, cwd, pid, secret, at, existing.id)
        this.setCursor(existing.id, Number(maxSeq))
        return this.row(roomId, existing.id)
      }
      throw new ParallelWorkError('could not allocate a unique peer name', 'PEER_NAME_TAKEN')
    })
  }

  /** Claim a name inside an open transaction, moving a stale holder aside. */
  claimName(roomId, name, peerId, at) {
    assertPeerName(name)
    const target = this.rowByName(roomId, name)
    if (target === undefined || target.id === peerId) return name
    const fresh = target.active === 1 && at - target.last_seen_at <= this.staleMs
    if (fresh) {
      throw new ParallelWorkError(
        `peer name "${name}" is already active; choose another name or message that peer`,
        'PEER_NAME_TAKEN',
      )
    }
    const retired = `retired-${target.id}`.slice(0, 48)
    this.db.prepare('UPDATE peers SET name = ?, name_key = ? WHERE id = ?').run(retired, nameKey(retired), target.id)
    return name
  }

  /** Change a peer's visible name while preserving its identity and cursor. */
  renamePeer(roomId, peerId, name) {
    assertPeerName(name)
    const at = now()
    return this.transaction(() => {
      const existing = this.requirePeer(roomId, peerId)
      if (existing.name_key === nameKey(name)) return existing
      this.claimName(roomId, name, peerId, at)
      this.db.prepare('UPDATE peers SET name = ?, name_key = ?, last_seen_at = ? WHERE id = ?')
        .run(name, nameKey(name), at, peerId)
      return this.row(roomId, peerId)
    })
  }

  /** Mark a live peer as recently seen. */
  touchPeer(peerId) {
    const result = this.db.prepare('UPDATE peers SET last_seen_at = ? WHERE id = ? AND active = 1').run(now(), peerId)
    return Number(result.changes) > 0
  }

  /** Reactivate a previously left peer. */
  reactivatePeer(roomId, peerId) {
    const peer = this.requirePeer(roomId, peerId, { requireActive: false })
    this.db.prepare('UPDATE peers SET active = 1, last_seen_at = ? WHERE id = ?').run(now(), peer.id)
    return this.row(roomId, peer.id)
  }

  /** Mark a peer inactive without deleting its history. */
  leavePeer(roomId, peerId) {
    const peer = this.row(roomId, peerId)
    if (peer === undefined) return false
    this.db.prepare('UPDATE peers SET active = 0, last_seen_at = ? WHERE id = ?').run(now(), peer.id)
    return true
  }

  /** Number of unread messages addressed to a peer. */
  unreadCount(roomId, peerId) {
    const cursor = this.cursorFor(peerId)
    const row = this.db.prepare(`
      SELECT COUNT(*) AS count FROM messages
      WHERE room_id = ? AND seq > ? AND from_peer_id != ?
        AND (to_peer_id IS NULL OR to_peer_id = ?)
    `).get(roomId, cursor, peerId, peerId)
    return Number(row.count)
  }

  /** List peers, hiding inactive ones unless explicitly requested. */
  listPeers(roomId, options = {}) {
    assertRoom(roomId)
    const at = now()
    const rows = this.db.prepare(`
      SELECT * FROM peers WHERE room_id = ? ORDER BY active DESC, last_seen_at DESC, name COLLATE NOCASE ASC
    `).all(roomId)
    return rows
      .map(row => ({
        ...publicPeer(row),
        active: row.active === 1 && at - row.last_seen_at <= this.staleMs,
      }))
      .filter(peer => options.includeInactive === true || peer.active)
  }

  /** Find a recipient by id or name. */
  resolvePeer(roomId, target) {
    const byId = this.row(roomId, target)
    if (byId !== undefined) return byId
    const byName = this.rowByName(roomId, target)
    if (byName !== undefined) return byName
    throw new ParallelWorkError(`peer "${target}" was not found in this room; call parallel_work_list`, 'PEER_NOT_FOUND')
  }

  /** Send one direct or broadcast message. */
  sendMessage({ roomId, fromPeerId, to = null, body }) {
    assertRoom(roomId)
    const at = now()
    const sender = this.requirePeer(roomId, fromPeerId)
    this.touchPeer(sender.id)
    if (typeof body !== 'string' || body.trim().length === 0) {
      throw new ParallelWorkError('message must not be empty', 'INVALID_MESSAGE')
    }
    if (body.length > this.maxMessageChars) {
      throw new ParallelWorkError(`message must be at most ${this.maxMessageChars} characters`, 'MESSAGE_TOO_LONG')
    }
    const broadcast = to === null || to === undefined || to === '' || to === '*' || to === '@all'
    let target = null
    if (!broadcast) {
      target = this.resolvePeer(roomId, String(to))
      if (target.id === sender.id) {
        throw new ParallelWorkError('cannot send a direct message to yourself; omit to to broadcast', 'INVALID_TARGET')
      }
      if (target.active !== 1 || at - target.last_seen_at > this.staleMs) {
        throw new ParallelWorkError(
          `peer "${target.name}" is not active; call parallel_work_list or send a broadcast`,
          'PEER_NOT_ACTIVE',
        )
      }
    }
    const result = this.db.prepare(`
      INSERT INTO messages (room_id, from_peer_id, to_peer_id, body, created_at) VALUES (?, ?, ?, ?, ?)
    `).run(roomId, sender.id, target?.id ?? null, body, at)
    const seq = Number(result.lastInsertRowid)
    const recipients = broadcast
      ? this.listPeers(roomId).filter(peer => peer.id !== sender.id).length
      : 1
    return {
      id: seq,
      from: { id: sender.id, name: sender.name, harness: sender.harness },
      to: target === null ? null : { id: target.id, name: target.name, harness: target.harness },
      recipients,
      createdAt: iso(at),
    }
  }

  /** Select messages for a peer and optionally advance its cursor atomically. */
  claimMessages({ roomId, peerId, since, limit = 50, markRead = true }) {
    assertRoom(roomId)
    const pageSize = parseInteger(limit, 'limit', { min: 1, max: MAX_LIMIT, fallback: 50 })
    if (since !== undefined && since !== null) {
      if (!Number.isSafeInteger(since) || since < 0) {
        throw new ParallelWorkError('since must be a non-negative integer message id', 'INVALID_ARGUMENT')
      }
    }
    const explicitSince = since !== undefined && since !== null ? since : undefined
    const at = now()
    return this.transaction(() => {
      const peer = this.requirePeer(roomId, peerId)
      this.db.prepare('UPDATE peers SET last_seen_at = ? WHERE id = ?').run(at, peer.id)
      const previousCursor = this.cursorFor(peer.id)
      const lower = explicitSince ?? previousCursor
      const rows = this.db.prepare(`
        SELECT m.seq, m.room_id, m.from_peer_id, m.to_peer_id, m.body, m.created_at,
               f.name AS from_name, f.harness AS from_harness,
               t.name AS to_name, t.harness AS to_harness
        FROM messages m
        LEFT JOIN peers f ON f.id = m.from_peer_id
        LEFT JOIN peers t ON t.id = m.to_peer_id
        WHERE m.room_id = ? AND m.seq > ? AND m.from_peer_id != ?
          AND (m.to_peer_id IS NULL OR m.to_peer_id = ?)
        ORDER BY m.seq ASC LIMIT ?
      `).all(roomId, lower, peer.id, peer.id, pageSize)
      let cursor = previousCursor
      if (explicitSince === undefined && markRead === true && rows.length > 0) {
        cursor = Number(rows[rows.length - 1].seq)
        this.setCursor(peer.id, cursor)
      }
      return {
        messages: rows.map(publicMessage),
        cursor,
        previousCursor,
      }
    })
  }

  /**
   * Read messages, optionally waiting for one to arrive. Waiting is
   * cooperative and cancels through the caller's signal.
   */
  async readInbox({ roomId, peerId, since, limit = 50, waitSeconds = 0, markRead = true, signal }) {
    if (typeof waitSeconds !== 'number' || !Number.isFinite(waitSeconds) || waitSeconds < 0 || waitSeconds > 60) {
      throw new ParallelWorkError('wait_seconds must be a number from 0 through 60', 'INVALID_ARGUMENT')
    }
    const started = now()
    this.requirePeer(roomId, peerId)
    let result = this.claimMessages({ roomId, peerId, since, limit, markRead })
    if (result.messages.length > 0 || waitSeconds === 0) {
      return { ...result, waitedSeconds: 0 }
    }
    const deadline = started + Math.round(waitSeconds * 1000)
    while (now() < deadline) {
      if (signal?.aborted) throw abortedError(signal)
      const remaining = deadline - now()
      if (remaining <= 0) break
      await sleep(Math.min(120, remaining), signal)
      this.touchPeer(peerId)
      result = this.claimMessages({ roomId, peerId, since, limit, markRead })
      if (result.messages.length > 0) {
        return { ...result, waitedSeconds: Math.round((now() - started) / 100) / 10 }
      }
    }
    return { ...result, waitedSeconds: Math.round((now() - started) / 100) / 10 }
  }

  /** Rewind a cursor after a delivery failure if no newer claim won the race. */
  rewindCursor(peerId, previousCursor, expectedCurrent) {
    const result = this.db.prepare('UPDATE cursors SET last_read_seq = ?, updated_at = ? WHERE peer_id = ? AND last_read_seq = ?')
      .run(previousCursor, now(), peerId, expectedCurrent)
    return Number(result.changes) > 0
  }

  /** Close the SQLite handle. The broker cannot be used afterward. */
  close() {
    if (this.closed) return
    this.closed = true
    this.db.close()
  }
}

/** Build a broker from resolved room options. */
export function openBroker({ home, staleMs, maxMessageChars }) {
  return new Broker({ home, staleMs, maxMessageChars })
}
