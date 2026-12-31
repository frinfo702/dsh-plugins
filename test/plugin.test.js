import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import test from 'node:test'
import { apply } from '../index.js'
import { Broker } from '../src/broker.js'

const ROOM = 'plugin-test-room'

function wait(ms) {
  return new Promise(resolve => setTimeout(resolve, ms))
}

async function waitFor(predicate, timeoutMs = 2000) {
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    if (predicate()) return
    await wait(20)
  }
  throw new Error('condition was not met before timeout')
}

function fakeAgent(sessionId, cwd) {
  return {
    id: sessionId,
    session: { id: sessionId, header: { cwd } },
    status: 'idle',
    followups: [],
    steers: [],
    followup(message) {
      this.followups.push(message)
    },
    steer(message) {
      this.steers.push(message)
    },
  }
}

function createHarness(project, agents) {
  const tools = new Map()
  const sections = []
  const listeners = new Map()
  const cleanups = []
  const workingDirectory = { get: session => session.header.cwd }
  const ctx = {
    tools: {
      register(definition) {
        tools.set(definition.name, definition)
        return () => tools.delete(definition.name)
      },
    },
    systemPrompt: {
      getSectionOrder: () => 600,
      section(section) {
        sections.push(section)
        return () => {}
      },
    },
    agents: {
      list: () => agents,
      get: id => agents.find(agent => agent.session.id === id),
    },
    workingDirectory,
    get(name) {
      return name === 'workingDirectory' ? workingDirectory : undefined
    },
    effect(effect) {
      const cleanup = effect()
      if (typeof cleanup === 'function') cleanups.push(cleanup)
      return () => cleanup?.()
    },
    on(event, handler) {
      listeners.set(event, handler)
      return () => listeners.delete(event)
    },
    logger: { warn() {} },
  }
  return { ctx, tools, sections, listeners, cleanups }
}

test('DSH sessions auto-join, wake for peer messages, and send through tools', async t => {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'parallel-work-plugin-'))
  const project = path.join(home, 'project')
  fs.mkdirSync(project, { recursive: true })
  const agent = fakeAgent('sess-a1', project)
  const second = fakeAgent('sess-b2', project)
  const agents = [agent]
  const harness = createHarness(project, agents)
  t.after(() => {
    for (const cleanup of harness.cleanups.reverse()) {
      try {
        cleanup()
      } catch {
        // Already cleaned up.
      }
    }
    fs.rmSync(home, { recursive: true, force: true })
  })

  apply(harness.ctx, { home, room: ROOM, pollIntervalMs: 25, staleMs: 1000 })

  assert.deepEqual([...harness.tools.keys()].sort(), [
    'parallel_work_inbox',
    'parallel_work_join',
    'parallel_work_leave',
    'parallel_work_list',
    'parallel_work_send',
  ])
  assert.equal(harness.sections.length, 1)
  const prompt = harness.sections[0].text({ agent })
  assert.match(prompt, /dsh-sessa1/)
  assert.match(prompt, /equal authority/)
  assert.match(prompt, /no lead, parent, or subagent tree/)

  const observer = new Broker({ home })
  t.after(() => observer.close())
  const dshPeer = observer.listPeers(ROOM).find(peer => peer.name === 'dsh-sessa1')
  assert.ok(dshPeer)
  const external = observer.registerPeer({ roomId: ROOM, name: 'codex-peer', harness: 'codex', transport: 'mcp' })

  observer.sendMessage({ roomId: ROOM, fromPeerId: external.id, to: dshPeer.name, body: 'review the parser change' })
  await waitFor(() => agent.followups.length === 1)
  const wake = agent.followups[0]
  assert.equal(wake.role, 'user')
  assert.equal(wake.source.kind, 'parallel-work')
  assert.match(wake.content[0].text, /Message 1 from codex-peer \(codex\)/)
  assert.match(wake.content[0].text, /review the parser change/)

  agent.status = 'running'
  observer.sendMessage({ roomId: ROOM, fromPeerId: external.id, to: dshPeer.name, body: 'one more detail' })
  await waitFor(() => agent.steers.length === 1)
  assert.match(agent.steers[0].content[0].text, /one more detail/)

  const sendTool = harness.tools.get('parallel_work_send')
  const sentJson = await sendTool.execute(
    { to: 'codex-peer', message: 'look at src/parser.js line 12' },
    { agent, signal: new AbortController().signal },
  )
  const sent = JSON.parse(sentJson)
  assert.equal(sent.to.name, 'codex-peer')
  const inbox = observer.claimMessages({ roomId: ROOM, peerId: external.id })
  assert.equal(inbox.messages[0].body, 'look at src/parser.js line 12')

  agents.push(second)
  harness.listeners.get('agent/created')({ agent: second })
  await waitFor(() => observer.listPeers(ROOM).some(peer => peer.name === 'dsh-sessb2'))

  const leaveTool = harness.tools.get('parallel_work_leave')
  const left = JSON.parse(await leaveTool.execute({}, { agent, signal: new AbortController().signal }))
  assert.equal(left.left, true)
  assert.equal(observer.listPeers(ROOM).some(peer => peer.name === 'dsh-sessa1'), false)

  const joinTool = harness.tools.get('parallel_work_join')
  const rejoined = JSON.parse(await joinTool.execute({ name: 'dsh-reviewer' }, { agent, signal: new AbortController().signal }))
  assert.equal(rejoined.you.name, 'dsh-reviewer')
  assert.equal(observer.listPeers(ROOM).some(peer => peer.name === 'dsh-reviewer'), true)
})
