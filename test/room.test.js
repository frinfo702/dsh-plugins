import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import test from 'node:test'
import { findProjectRoot, normalizeRoomId, resolveHome, resolveRoom, roomIdFor } from '../src/room.js'

test('project roots and rooms are stable from nested directories', t => {
  const base = fs.mkdtempSync(path.join(os.tmpdir(), 'parallel-work-room-'))
  t.after(() => fs.rmSync(base, { recursive: true, force: true }))
  const repo = path.join(base, 'repo')
  const nested = path.join(repo, 'src', 'deep')
  fs.mkdirSync(nested, { recursive: true })
  fs.mkdirSync(path.join(repo, '.git'))

  assert.equal(findProjectRoot(nested), fs.realpathSync(repo))
  const fromRoot = resolveRoom({ cwd: repo, home: path.join(base, 'state') })
  const fromNested = resolveRoom({ cwd: nested, home: path.join(base, 'state') })
  assert.equal(fromRoot.id, fromNested.id)
  assert.equal(fromRoot.root, fromNested.root)
  assert.match(fromRoot.id, /^repo-[0-9a-f]{8}$/)
  assert.equal(fromNested.home, path.join(base, 'state'))
})

test('directories without a project marker get their own room', t => {
  const base = fs.mkdtempSync(path.join(os.tmpdir(), 'parallel-work-room-'))
  t.after(() => fs.rmSync(base, { recursive: true, force: true }))
  const first = path.join(base, 'first')
  const second = path.join(base, 'second')
  fs.mkdirSync(first)
  fs.mkdirSync(second)
  assert.notEqual(roomIdFor(first), roomIdFor(second))
  assert.equal(findProjectRoot(first), fs.realpathSync(first))
})

test('explicit rooms are shared and normalized', t => {
  const base = fs.mkdtempSync(path.join(os.tmpdir(), 'parallel-work-room-'))
  t.after(() => fs.rmSync(base, { recursive: true, force: true }))
  const one = path.join(base, 'one')
  const two = path.join(base, 'two')
  fs.mkdirSync(one)
  fs.mkdirSync(two)
  assert.equal(resolveRoom({ cwd: one, explicit: 'Shared Room', home: base }).id, 'shared-room')
  assert.equal(resolveRoom({ cwd: two, explicit: 'Shared Room', home: base }).id, 'shared-room')
  assert.throws(() => normalizeRoomId('   '), /room must contain at least one letter or digit/)
})

test('state home honors explicit values and the environment override', t => {
  const previous = process.env.PARALLEL_WORK_HOME
  t.after(() => {
    if (previous === undefined) delete process.env.PARALLEL_WORK_HOME
    else process.env.PARALLEL_WORK_HOME = previous
  })
  process.env.PARALLEL_WORK_HOME = '/tmp/parallel-work-env'
  assert.equal(resolveHome(), '/tmp/parallel-work-env')
  assert.equal(resolveHome('/tmp/explicit'), '/tmp/explicit')
})

test('room honors the environment override when no explicit room is given', t => {
  const previous = process.env.PARALLEL_WORK_ROOM
  t.after(() => {
    if (previous === undefined) delete process.env.PARALLEL_WORK_ROOM
    else process.env.PARALLEL_WORK_ROOM = previous
  })
  process.env.PARALLEL_WORK_ROOM = 'Env Room'
  assert.equal(resolveRoom({ cwd: '/tmp', home: '/tmp/state' }).id, 'env-room')
  assert.equal(resolveRoom({ cwd: '/tmp', home: '/tmp/state', explicit: 'arg-room' }).id, 'arg-room')
})
