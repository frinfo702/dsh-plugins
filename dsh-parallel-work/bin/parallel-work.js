#!/usr/bin/env node
import { runCli } from '../src/cli.js'

runCli(process.argv.slice(2)).catch(error => {
  process.stderr.write(`parallel-work: ${error instanceof Error ? error.message : String(error)}\n`)
  process.exitCode = 1
})
