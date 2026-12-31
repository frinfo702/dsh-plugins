import fs from 'node:fs'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { Broker } from './broker.js'
import { ParallelWorkError } from './errors.js'
import { runMcpServer } from './mcp.js'
import { resolveRoom } from './room.js'
import {
  HARNESSES,
  applyCommand,
  buildSetupCommand,
  genericSnippet,
  renderCommand,
} from './setup.js'

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..')
const VERSION = JSON.parse(fs.readFileSync(path.join(ROOT, 'package.json'), 'utf8')).version

const USAGE = `parallel-work ${VERSION}

Peer-to-peer messaging for agents across DeepSeek Harness, Claude Code, Codex,
agy, and other MCP-capable harnesses.

Commands:
  mcp                         Run the MCP stdio server (started by another harness)
  setup <harness...>          Print MCP setup commands; add --apply to register them
  peers                       List active peers in a workspace room

Harnesses for setup:
  claude-code, codex, agy, all, generic

Options:
  --home <dir>                Broker state directory (default ~/.parallel-work)
  --room <name>               Join a named room instead of deriving one from the workspace
  --cwd <dir>                 Workspace directory for room derivation
  --name <peer>               Peer name for mcp
  --harness <label>           Harness label for mcp
  --server-name <name>        MCP server name for setup (default parallel-work)
  --node <path>               Node executable to put in MCP configurations
  --apply                     Run the setup commands instead of printing them
  --all                       Include inactive peers for peers
  --help, -h                  Show this help
  --version, -v               Show the version
`

/** Parse a command's options and positional arguments. */
function parseArgs(args, valueOptions, booleanOptions) {
  const values = {}
  const flags = new Set()
  const positional = []
  for (let i = 0; i < args.length; i += 1) {
    const arg = args[i]
    if (arg === '--') {
      positional.push(...args.slice(i + 1))
      break
    }
    if (valueOptions.has(arg)) {
      const value = args[i + 1]
      if (value === undefined || value.startsWith('--')) {
        throw new ParallelWorkError(`${arg} requires a value`, 'INVALID_ARGUMENT')
      }
      values[arg.slice(2)] = value
      i += 1
      continue
    }
    if (booleanOptions.has(arg)) {
      flags.add(arg)
      continue
    }
    if (arg.startsWith('-')) throw new ParallelWorkError(`unknown option ${arg}`, 'INVALID_ARGUMENT')
    positional.push(arg)
  }
  return { values, flags, positional }
}

/** Print active peers for a room. */
async function listPeers(options) {
  const resolved = resolveRoom({ cwd: options.cwd, explicit: options.room, home: options.home })
  const broker = new Broker({ home: resolved.home })
  try {
    const peers = broker.listPeers(resolved.id, { includeInactive: options.all === true })
    process.stdout.write(`Room: ${resolved.id}\nWorkspace: ${resolved.root}\nState: ${resolved.home}\n`)
    if (peers.length === 0) {
      process.stdout.write('No active peers.\n')
      return
    }
    process.stdout.write('\n')
    for (const peer of peers) {
      const status = peer.active ? 'active' : 'inactive'
      process.stdout.write(`${peer.name}\t${peer.harness}\t${peer.transport}\t${status}\t${peer.lastSeenAt}\n`)
    }
  } finally {
    broker.close()
  }
}

/** Set up MCP entries for one or more harnesses. */
async function setup(harnesses, options) {
  const selected = harnesses.length === 0 ? ['all'] : harnesses
  const expanded = selected.includes('all')
    ? ['claude-code', 'codex', 'agy']
    : selected
  const optionsForSetup = {
    node: options.node,
    serverName: options.serverName,
    entry: options.entry,
    home: options.home,
    room: options.room,
  }
  let failed = false
  for (const harness of expanded) {
    if (harness === 'generic') {
      process.stdout.write(`${genericSnippet(optionsForSetup)}\n`)
      continue
    }
    if (!HARNESSES.includes(harness)) {
      throw new ParallelWorkError(`unsupported harness "${harness}"; choose ${HARNESSES.join(', ')}, all, or generic`, 'INVALID_HARNESS')
    }
    const command = buildSetupCommand(harness, optionsForSetup)
    if (!options.apply) {
      process.stdout.write(`${harness}:\n  ${renderCommand(command)}\n`)
      continue
    }
    process.stdout.write(`Configuring ${harness}...\n`)
    const status = applyCommand(command)
    if (status !== 0) {
      process.stderr.write(`Setup failed for ${harness} (exit ${status}).\n`)
      failed = true
    }
  }
  if (failed) process.exitCode = 1
}

/**
 * Run the CLI.
 * @param {string[]} argv - Arguments after the executable.
 */
export async function runCli(argv) {
  const args = [...argv]
  if (args.length === 0 || args[0] === '--help' || args[0] === '-h' || args[0] === 'help') {
    process.stdout.write(USAGE)
    return
  }
  if (args[0] === '--version' || args[0] === '-v') {
    process.stdout.write(`${VERSION}\n`)
    return
  }
  const command = args.shift()
  if (command === 'mcp') {
    const { values, flags, positional } = parseArgs(
      args,
      new Set(['--home', '--room', '--name', '--harness', '--cwd']),
      new Set(['--help', '-h']),
    )
    if (flags.has('--help') || flags.has('-h')) {
      process.stdout.write('Usage: parallel-work mcp [--home DIR] [--room NAME] [--name PEER] [--harness LABEL]\n')
      return
    }
    if (positional.length > 0) throw new ParallelWorkError(`unexpected argument ${positional[0]}`, 'INVALID_ARGUMENT')
    await runMcpServer({
      home: values.home,
      room: values.room,
      name: values.name,
      harness: values.harness,
      cwd: values.cwd,
    })
    return
  }
  if (command === 'setup') {
    const { values, flags, positional } = parseArgs(
      args,
      new Set(['--home', '--room', '--node', '--server-name']),
      new Set(['--apply', '--help', '-h']),
    )
    if (flags.has('--help') || flags.has('-h')) {
      process.stdout.write('Usage: parallel-work setup [claude-code|codex|agy|all|generic] [--apply] [--node PATH] [--server-name NAME]\n')
      return
    }
    await setup(positional, { ...values, apply: flags.has('--apply') })
    return
  }
  if (command === 'peers') {
    const { values, flags, positional } = parseArgs(
      args,
      new Set(['--home', '--room', '--cwd']),
      new Set(['--all', '--help', '-h']),
    )
    if (flags.has('--help') || flags.has('-h')) {
      process.stdout.write('Usage: parallel-work peers [--home DIR] [--room NAME] [--cwd DIR] [--all]\n')
      return
    }
    if (positional.length > 0) throw new ParallelWorkError(`unexpected argument ${positional[0]}`, 'INVALID_ARGUMENT')
    await listPeers({ ...values, all: flags.has('--all') })
    return
  }
  throw new ParallelWorkError(`unknown command "${command}"; run parallel-work --help`, 'UNKNOWN_COMMAND')
}
