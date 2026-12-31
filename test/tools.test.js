import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import test from 'node:test'
import { Broker } from '../src/broker.js'
import { PeerSession } from '../src/session.js'
import { TOOL_SPECS, callTool, mcpToolDeclarations } from '../src/tools.js'

function setup(t, name, harness = 'dsh') {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'parallel-work-tools-'))
  const broker = new Broker({ home })
  t.after(() => {
    try {
      broker.close()
    } catch {
      // Already closed.
    }
    fs.rmSync(home, { recursive: true, force: true })
  })
  const session = new PeerSession({
    broker,
    roomId: 'tools-room',
    harness,
    name,
    transport: 'dsh',
    cwd: home,
    sessionId: `${harness}-${name}`,
    reuseSession: true,
  })
  session.start()
  return { broker, session, home }
}

test('tool declarations are complete and identical for MCP', () => {
  assert.deepEqual(TOOL_SPECS.map(spec => spec.name), [
    'parallel_work_join',
    'parallel_work_list',
    'parallel_work_send',
    'parallel_work_inbox',
    'parallel_work_leave',
  ])
  const declarations = mcpToolDeclarations()
  assert.equal(declarations.length, TOOL_SPECS.length)
  for (const declaration of declarations) {
    assert.equal(declaration.inputSchema.type, 'object')
    assert.equal(typeof declaration.description, 'string')
  }
})

test('join, list, send, inbox, and leave share one peer identity', async t => {
  const { broker, session } = setup(t, 'first')
  const second = new PeerSession({
    broker,
    roomId: 'tools-room',
    harness: 'codex',
    name: 'second',
    transport: 'mcp',
    cwd: '/tmp',
    token: 'second-token',
  })
  second.start()

  const joined = await callTool(session, 'parallel_work_join', { name: 'renamed' })
  assert.equal(joined.you.name, 'renamed')
  assert.equal(joined.room, 'tools-room')

  const listed = await callTool(session, 'parallel_work_list', {})
  assert.equal(listed.peers.length, 2)
  assert.equal(listed.you.unread, 0)

  const sent = await callTool(session, 'parallel_work_send', { to: 'second', message: 'please check tests' })
  assert.equal(sent.to.name, 'second')
  assert.equal(sent.recipients, 1)

  const inbox = await callTool(second, 'parallel_work_inbox', { wait_seconds: 0 })
  assert.equal(inbox.messages.length, 1)
  assert.equal(inbox.messages[0].from.name, 'renamed')
  assert.equal(inbox.messages[0].body, 'please check tests')

  const left = await callTool(session, 'parallel_work_leave', {})
  assert.equal(left.left, true)
  await assert.rejects(
    callTool(session, 'parallel_work_list', {}),
    error => error.code === 'PEER_NOT_JOINED',
  )
  const rejoined = await callTool(session, 'parallel_work_join', {})
  assert.equal(rejoined.you.name, 'renamed')
})

test('broadcast and input validation surface clear errors', async t => {
  const { session } = setup(t, 'sender')
  await callTool(session, 'parallel_work_send', { message: 'hello everyone' })
  await assert.rejects(
    callTool(session, 'parallel_work_send', { message: 42 }),
    error => error.code === 'INVALID_ARGUMENT',
  )
  await assert.rejects(
    callTool(session, 'parallel_work_inbox', { since: -1 }),
    error => error.code === 'INVALID_ARGUMENT',
  )
  await assert.rejects(
    callTool(session, 'parallel_work_inbox', { wait_seconds: 61 }),
    error => error.code === 'INVALID_ARGUMENT',
  )
  await assert.rejects(
    callTool(session, 'parallel_work_join', { name: 'bad name' }),
    error => error.code === 'INVALID_PEER_NAME',
  )
})
