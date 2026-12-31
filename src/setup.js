import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { spawnSync } from 'node:child_process'
import { fileURLToPath } from 'node:url'
import { ParallelWorkError } from './errors.js'

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..')
const ENTRY = path.join(ROOT, 'bin', 'parallel-work.js')
export const HARNESSES = ['claude-code', 'codex', 'agy']

/** Choose a Node executable that survives the shell that started the setup. */
export function resolveNode(explicit) {
  if (explicit) return path.resolve(explicit)
  if (process.env.PARALLEL_WORK_NODE) return path.resolve(process.env.PARALLEL_WORK_NODE)
  if (process.versions.electron) return 'node'
  const stableAlias = path.join(os.homedir(), '.local', 'share', 'fnm', 'aliases', 'default', 'bin', 'node')
  if (process.execPath.includes('fnm_multishells') && fs.existsSync(stableAlias)) return stableAlias
  return process.execPath
}

/** Build the command that registers the MCP server in one harness. */
export function buildSetupCommand(harness, options = {}) {
  const node = resolveNode(options.node)
  const entry = options.entry ?? ENTRY
  const serverName = options.serverName ?? 'parallel-work'
  const bridgeArgs = ['mcp', '--harness', harness]
  if (options.home) bridgeArgs.push('--home', path.resolve(options.home))
  if (options.room) bridgeArgs.push('--room', options.room)
  if (harness === 'claude-code') {
    return {
      command: 'claude',
      args: ['mcp', 'add', '--scope', 'user', serverName, '--', node, entry, ...bridgeArgs],
    }
  }
  if (harness === 'codex') {
    return {
      command: 'codex',
      args: ['mcp', 'add', serverName, '--', node, entry, ...bridgeArgs],
    }
  }
  if (harness === 'agy') {
    return {
      command: 'agy',
      args: ['mcp', 'add', serverName, node, entry, ...bridgeArgs],
    }
  }
  throw new ParallelWorkError(`unsupported harness "${harness}"; choose ${HARNESSES.join(', ')}, or generic`, 'INVALID_HARNESS')
}

/** Return a portable MCP JSON snippet for any other harness. */
export function genericSnippet(options = {}) {
  const node = resolveNode(options.node)
  const entry = options.entry ?? ENTRY
  const serverName = options.serverName ?? 'parallel-work'
  const bridgeArgs = [entry, 'mcp', '--harness', 'other']
  if (options.home) bridgeArgs.push('--home', path.resolve(options.home))
  if (options.room) bridgeArgs.push('--room', options.room)
  return JSON.stringify({
    mcpServers: {
      [serverName]: {
        command: node,
        args: bridgeArgs,
      },
    },
  }, null, 2)
}

/** Quote one argument for display in a POSIX shell. */
export function shellQuote(value) {
  return /^[A-Za-z0-9_./:@%+=,-]+$/.test(value) ? value : `'${value.replace(/'/g, `'\\''`)}'`
}

/** Render a command as one copy-pasteable line. */
export function renderCommand(command) {
  return [command.command, ...command.args].map(shellQuote).join(' ')
}

/** Run a setup command and return its exit status. */
export function applyCommand(command) {
  const result = spawnSync(command.command, command.args, { stdio: 'inherit' })
  if (result.error) throw new ParallelWorkError(`could not run ${command.command}: ${result.error.message}`, 'SETUP_FAILED')
  return result.status ?? 1
}
