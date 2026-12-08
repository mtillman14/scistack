/**
 * THE hash of the frontend source a bundle is built from: the one owner of
 * "which source built this bundle" (.claude/plan-e2e-bundle-freshness.md).
 *
 * vite.config.ts stamps it into <outDir>/BUILD_SOURCE.json at build time;
 * scistack-gui/tests/test_bundle_freshness.py runs this script and compares,
 * so a committed bundle older than its source fails a test instead of being
 * what the browser tests (and a release) quietly exercise. Neither side
 * hashes on its own.
 *
 * Inputs: every file under INPUTS, minus tests and dotfiles (.DS_Store), in
 * sorted posix-path order; sha256 over "path\0bytes\0" for each, with
 * CRLF read as LF.
 *
 * Usage: node scripts/source-hash.mjs          -> prints {"hash", "files"}
 */

import { createHash } from 'node:crypto'
import { readFileSync, readdirSync, statSync } from 'node:fs'
import { dirname, join, relative, sep } from 'node:path'
import { fileURLToPath } from 'node:url'

export const ROOT = join(dirname(fileURLToPath(import.meta.url)), '..')

/** What a bundle is built from, relative to frontend/. */
export const INPUTS = ['src', 'index.html', 'package.json', 'package-lock.json', 'tsconfig.json', 'vite.config.ts']

/** Tests are not in the bundle: editing one must not demand a rebuild. */
function counts(rel) {
  const name = rel.split('/').pop()
  return !name.startsWith('.') && !/\.test\.[cm]?[jt]sx?$/.test(name)
}

function walk(abs) {
  if (!statSync(abs).isDirectory()) return [abs]
  return readdirSync(abs).flatMap(name => walk(join(abs, name)))
}

/** {hash, files: {posix path: sha256}}, the files for naming what changed. */
export function sourceHash(root = ROOT) {
  const paths = INPUTS
    .flatMap(input => walk(join(root, input)))
    .map(abs => relative(root, abs).split(sep).join('/'))
    .filter(counts)
    .sort()
  const all = createHash('sha256')
  const files = {}
  for (const rel of paths) {
    // CRLF -> LF: a Windows checkout (core.autocrlf) is the same source,
    // and build-on-windows.ps1 bundles must match on Linux CI. Every input
    // is text.
    const bytes = Buffer.from(readFileSync(join(root, rel), 'latin1').replace(/\r\n/g, '\n'), 'latin1')
    files[rel] = createHash('sha256').update(bytes).digest('hex')
    all.update(rel).update('\0').update(bytes).update('\0')
  }
  return { hash: all.digest('hex'), files }
}

if (process.argv[1] && fileURLToPath(import.meta.url) === process.argv[1]) {
  process.stdout.write(JSON.stringify(sourceHash()) + '\n')
}
