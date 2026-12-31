import assert from 'node:assert/strict'
import test from 'node:test'
import {
  buildSetupCommand,
  genericSnippet,
  renderCommand,
  resolveNode,
  shellQuote,
} from '../src/setup.js'

const options = { node: '/opt/node/bin/node', entry: '/plugin/bin/parallel-work.js', serverName: 'parallel-work' }

test('setup commands register a stdio MCP server for each harness', () => {
  assert.deepEqual(buildSetupCommand('claude-code', options).args, [
    'mcp', 'add', '--scope', 'user', 'parallel-work', '--',
    '/opt/node/bin/node', '/plugin/bin/parallel-work.js', 'mcp', '--harness', 'claude-code',
  ])
  assert.deepEqual(buildSetupCommand('codex', options).args, [
    'mcp', 'add', 'parallel-work', '--',
    '/opt/node/bin/node', '/plugin/bin/parallel-work.js', 'mcp', '--harness', 'codex',
  ])
  assert.deepEqual(buildSetupCommand('agy', options).args, [
    'mcp', 'add', 'parallel-work',
    '/opt/node/bin/node', '/plugin/bin/parallel-work.js', 'mcp', '--harness', 'agy',
  ])
  assert.throws(() => buildSetupCommand('unknown', options), /unsupported harness/)
})

test('setup carries explicit broker home and room into the MCP command', () => {
  const command = buildSetupCommand('codex', {
    ...options,
    home: '/tmp/peer-state',
    room: 'review-room',
  })
  assert.deepEqual(command.args.slice(-7), ['mcp', '--harness', 'codex', '--home', '/tmp/peer-state', '--room', 'review-room'])
  assert.equal(command.args.at(-1), 'review-room')
  const snippet = JSON.parse(genericSnippet({ ...options, home: '/tmp/peer-state', room: 'review-room' }))
  assert.deepEqual(snippet.mcpServers['parallel-work'].args.slice(-4), ['--home', '/tmp/peer-state', '--room', 'review-room'])
})

test('generic snippet is valid MCP JSON', () => {
  const parsed = JSON.parse(genericSnippet(options))
  assert.deepEqual(parsed.mcpServers['parallel-work'], {
    command: '/opt/node/bin/node',
    args: ['/plugin/bin/parallel-work.js', 'mcp', '--harness', 'other'],
  })
})

test('rendered commands quote paths with spaces', () => {
  assert.equal(shellQuote('/plain/path'), '/plain/path')
  assert.equal(shellQuote('/path with space'), "'/path with space'")
  const rendered = renderCommand(buildSetupCommand('codex', { ...options, node: '/node path/node' }))
  assert.match(rendered, /codex mcp add parallel-work -- '\/node path\/node'/)
})

test('Node resolution prefers explicit and environment overrides', t => {
  const previous = process.env.PARALLEL_WORK_NODE
  t.after(() => {
    if (previous === undefined) delete process.env.PARALLEL_WORK_NODE
    else process.env.PARALLEL_WORK_NODE = previous
  })
  delete process.env.PARALLEL_WORK_NODE
  assert.equal(resolveNode('/explicit/node'), '/explicit/node')
  process.env.PARALLEL_WORK_NODE = '/env/node'
  assert.equal(resolveNode(), '/env/node')
})
