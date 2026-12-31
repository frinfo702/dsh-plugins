import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import test from 'node:test'
import { Broker } from '../src/broker.js'

const ROOM = 'test-room'

function open(t, options = {}) {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'parallel-work-broker-'))
  const broker = new Broker({ home, staleMs: 60_000, ...options })
  t.after(() => {
    try {
      broker.close()
    } catch {
      // Already closed by a test.
    }
    fs.rmSync(home, { recursive: true, force: true })
  })
  return { broker, home }
}

function peer(broker, name, harness = 'codex', extra = {}) {
  return broker.registerPeer({ roomId: ROOM, name, harness, transport: 'mcp', ...extra })
}

function wait(ms) {
  return new Promise(resolve => setTimeout(resolve, ms))
}

test('direct messages advance only the recipient cursor', t => {
  const { broker } = open(t)
  const alice = peer(broker, 'alice')
  const bob = peer(broker, 'bob')
  const carol = peer(broker, 'carol')

  const sent = broker.sendMessage({ roomId: ROOM, fromPeerId: alice.id, to: 'bob', body: 'review src/app.js' })
  assert.equal(sent.to.name, 'bob')
  assert.equal(sent.recipients, 1)
  assert.equal(broker.unreadCount(ROOM, alice.id), 0)
  assert.equal(broker.unreadCount(ROOM, bob.id), 1)
  assert.equal(broker.unreadCount(ROOM, carol.id), 0)

  const first = broker.claimMessages({ roomId: ROOM, peerId: bob.id })
  assert.equal(first.messages.length, 1)
  assert.equal(first.messages[0].body, 'review src/app.js')
  assert.equal(first.previousCursor, 0)
  assert.equal(first.cursor, sent.id)
  assert.equal(broker.claimMessages({ roomId: ROOM, peerId: bob.id }).messages.length, 0)
  assert.equal(broker.claimMessages({ roomId: ROOM, peerId: carol.id }).messages.length, 0)
})

test('broadcasts reach every other peer once and exclude the sender', t => {
  const { broker } = open(t)
  const alice = peer(broker, 'alice')
  const bob = peer(broker, 'bob')
  const carol = peer(broker, 'carol')
  const sent = broker.sendMessage({ roomId: ROOM, fromPeerId: alice.id, body: 'CI is green' })
  assert.equal(sent.to, null)
  assert.equal(sent.recipients, 2)
  assert.deepEqual(
    broker.claimMessages({ roomId: ROOM, peerId: bob.id }).messages.map(message => message.body),
    ['CI is green'],
  )
  assert.equal(broker.claimMessages({ roomId: ROOM, peerId: carol.id }).messages.length, 1)
  assert.equal(broker.claimMessages({ roomId: ROOM, peerId: alice.id }).messages.length, 0)
})

test('history reads and mark_read false leave the cursor unchanged', t => {
  const { broker } = open(t)
  const alice = peer(broker, 'alice')
  const bob = peer(broker, 'bob')
  const one = broker.sendMessage({ roomId: ROOM, fromPeerId: alice.id, to: 'bob', body: 'one' })
  broker.sendMessage({ roomId: ROOM, fromPeerId: alice.id, to: 'bob', body: 'two' })

  const peek = broker.claimMessages({ roomId: ROOM, peerId: bob.id, markRead: false })
  assert.equal(peek.messages.length, 2)
  assert.equal(peek.cursor, 0)
  assert.equal(broker.unreadCount(ROOM, bob.id), 2)

  const history = broker.claimMessages({ roomId: ROOM, peerId: bob.id, since: 0 })
  assert.equal(history.messages.length, 2)
  assert.equal(history.cursor, 0)
  assert.equal(broker.unreadCount(ROOM, bob.id), 2)

  const unread = broker.claimMessages({ roomId: ROOM, peerId: bob.id })
  assert.equal(unread.messages.length, 2)
  assert.equal(unread.cursor, one.id + 1)
  assert.equal(broker.unreadCount(ROOM, bob.id), 0)
})

test('peer names are unique while active and reclaimable after leaving', t => {
  const { broker } = open(t)
  const first = peer(broker, 'shared-name')
  assert.throws(() => peer(broker, 'shared-name'), /already active/)
  broker.leavePeer(ROOM, first.id)
  const second = peer(broker, 'shared-name')
  assert.equal(second.name, 'shared-name')
  assert.equal(broker.listPeers(ROOM).some(item => item.name === 'shared-name'), true)
})

test('stale peers are hidden and their names can be reclaimed', t => {
  const { broker } = open(t, { staleMs: 10 })
  const old = peer(broker, 'slow-peer')
  broker.db.prepare('UPDATE peers SET last_seen_at = ? WHERE id = ?').run(Date.now() - 1000, old.id)
  assert.deepEqual(broker.listPeers(ROOM), [])
  const replacement = peer(broker, 'slow-peer')
  assert.equal(replacement.name, 'slow-peer')
  assert.equal(broker.listPeers(ROOM).length, 1)
})

test('DSH sessions reuse their peer and cursor by session id', t => {
  const { broker } = open(t)
  const first = broker.registerPeer({
    roomId: ROOM,
    name: 'dsh-abc',
    harness: 'dsh',
    transport: 'dsh',
    sessionId: 'session-abc',
    reuseSession: true,
  })
  const alice = peer(broker, 'alice')
  broker.sendMessage({ roomId: ROOM, fromPeerId: alice.id, to: first.name, body: 'before restart' })
  const resumed = broker.registerPeer({
    roomId: ROOM,
    name: 'dsh-abc',
    harness: 'dsh',
    transport: 'dsh',
    sessionId: 'session-abc',
    reuseSession: true,
  })
  assert.equal(resumed.id, first.id)
  assert.equal(broker.unreadCount(ROOM, resumed.id), 1)
})

test('inactive peers can be listed for inspection', t => {
  const { broker } = open(t)
  const alice = peer(broker, 'alice')
  broker.leavePeer(ROOM, alice.id)
  assert.equal(broker.listPeers(ROOM).length, 0)
  const all = broker.listPeers(ROOM, { includeInactive: true })
  assert.equal(all.length, 1)
  assert.equal(all[0].active, false)
})

test('waiting inbox resolves when a message arrives and can be cancelled', async t => {
  const { broker } = open(t)
  const alice = peer(broker, 'alice')
  const bob = peer(broker, 'bob')
  const waiting = broker.readInbox({ roomId: ROOM, peerId: bob.id, waitSeconds: 2 })
  await wait(80)
  broker.sendMessage({ roomId: ROOM, fromPeerId: alice.id, to: 'bob', body: 'late reply' })
  const result = await waiting
  assert.equal(result.messages[0].body, 'late reply')
  assert.ok(result.waitedSeconds >= 0)

  const controller = new AbortController()
  const cancelled = broker.readInbox({ roomId: ROOM, peerId: bob.id, waitSeconds: 5, signal: controller.signal })
  setTimeout(() => controller.abort(), 50)
  await assert.rejects(cancelled, error => error.name === 'AbortError')
})

test('rewinding a failed claim makes the message deliverable again', t => {
  const { broker } = open(t)
  const alice = peer(broker, 'alice')
  const bob = peer(broker, 'bob')
  broker.sendMessage({ roomId: ROOM, fromPeerId: alice.id, to: 'bob', body: 'retry me' })
  const claimed = broker.claimMessages({ roomId: ROOM, peerId: bob.id })
  assert.equal(broker.rewindCursor(bob.id, claimed.previousCursor, claimed.cursor), true)
  assert.equal(broker.rewindCursor(bob.id, claimed.previousCursor, claimed.cursor), false)
  assert.equal(broker.claimMessages({ roomId: ROOM, peerId: bob.id }).messages[0].body, 'retry me')
})

test('invalid messages and targets fail with typed errors', t => {
  const { broker } = open(t, { maxMessageChars: 100 })
  const alice = peer(broker, 'alice')
  const bob = peer(broker, 'bob')
  assert.throws(
    () => broker.sendMessage({ roomId: ROOM, fromPeerId: alice.id, to: 'bob', body: '   ' }),
    error => error.code === 'INVALID_MESSAGE',
  )
  assert.throws(
    () => broker.sendMessage({ roomId: ROOM, fromPeerId: alice.id, to: 'nobody', body: 'hello' }),
    error => error.code === 'PEER_NOT_FOUND',
  )
  assert.throws(
    () => broker.sendMessage({ roomId: ROOM, fromPeerId: alice.id, to: 'alice', body: 'hello' }),
    error => error.code === 'INVALID_TARGET',
  )
  assert.throws(
    () => broker.sendMessage({ roomId: ROOM, fromPeerId: alice.id, to: 'bob', body: 'x'.repeat(101) }),
    error => error.code === 'MESSAGE_TOO_LONG',
  )
  broker.leavePeer(ROOM, bob.id)
  assert.throws(
    () => broker.sendMessage({ roomId: ROOM, fromPeerId: alice.id, to: 'bob', body: 'hello' }),
    error => error.code === 'PEER_NOT_ACTIVE',
  )
})
