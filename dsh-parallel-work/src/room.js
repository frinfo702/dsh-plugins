import { createHash } from 'node:crypto'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { ParallelWorkError } from './errors.js'

const ROOM_ID = /^[a-z0-9][a-z0-9_-]{0,63}$/
const PROJECT_MARKERS = ['.git', '.hg', '.jj']

/** Convert arbitrary text into a short lowercase room slug. */
function slugify(value, fallback) {
  const slug = String(value)
    .normalize('NFKD')
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, '-')
    .replace(/^-+|-+$/g, '')
    .slice(0, 40)
  return slug || fallback
}

/** Resolve the directory that holds broker state. */
export function resolveHome(explicit) {
  const raw = explicit || process.env.PARALLEL_WORK_HOME || path.join(os.homedir(), '.parallel-work')
  return path.resolve(raw)
}

/**
 * Find the nearest project root for a directory. A directory without a
 * version-control marker is its own root, which keeps unrelated folders apart.
 * @param {string} start - Directory to begin at.
 * @returns {string} Absolute canonical project root.
 */
export function findProjectRoot(start) {
  let dir = path.resolve(start)
  try {
    dir = fs.realpathSync(dir)
  } catch {
    // A missing directory is still a meaningful identity for a room.
  }
  const fallback = dir
  for (;;) {
    if (PROJECT_MARKERS.some(marker => fs.existsSync(path.join(dir, marker)))) return dir
    const parent = path.dirname(dir)
    if (parent === dir) return fallback
    dir = parent
  }
}

/**
 * Normalize an explicitly requested room name.
 * @param {string} value - User-supplied room name.
 * @returns {string} Room identifier accepted by the broker.
 */
export function normalizeRoomId(value) {
  const id = slugify(value, '')
  if (!ROOM_ID.test(id)) {
    throw new ParallelWorkError('room must contain at least one letter or digit', 'INVALID_ROOM')
  }
  return id
}

/**
 * Derive a stable room for a workspace or return an explicit room unchanged.
 * @param {string} root - Project root.
 * @param {string | undefined} explicit - Optional shared room name.
 * @returns {string} Room identifier.
 */
export function roomIdFor(root, explicit) {
  if (explicit !== undefined && explicit !== null && String(explicit).trim() !== '') {
    return normalizeRoomId(explicit)
  }
  const canonical = findProjectRoot(root)
  const name = slugify(path.basename(canonical), 'workspace').slice(0, 32)
  const digest = createHash('sha256').update(canonical).digest('hex').slice(0, 8)
  return `${name}-${digest}`
}

/**
 * Resolve the broker home, project root, and room for one process.
 * @param {{ cwd?: string, explicit?: string, home?: string }} [options]
 * @returns {{ id: string, root: string, home: string }}
 */
export function resolveRoom(options = {}) {
  const root = findProjectRoot(options.cwd ?? process.cwd())
  const home = resolveHome(options.home)
  const explicit = options.explicit || process.env.PARALLEL_WORK_ROOM
  return { id: roomIdFor(root, explicit), root, home }
}
