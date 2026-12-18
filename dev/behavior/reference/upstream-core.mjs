import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { readFileSync, readdirSync, writeFileSync } from 'node:fs'

// These six files need @hirez_io/observer-spy, absent from the benchmark lock.
const excluded = [
  'casts/__tests__/user.test.ts',
  'event-store/__tests__/event-store.test.ts',
  'event-store/__tests__/expiration-manager.test.ts',
  'observable/__tests__/keyed-router.test.ts',
  'observable/__tests__/map-events-to-store.test.ts',
  'observable/__tests__/watch-event-updates.test.ts'
]
const base = 'ts/packages/core/src/'
const all = readdirSync(base, { recursive: true }).filter(p => p.endsWith('.test.ts')).sort()
assert.equal(all.length, 75, 'Pinned core file inventory changed')
const needsObserver = all.filter(p => readFileSync(base + p, 'utf8').includes('@hirez_io/observer-spy'))
assert.deepEqual(needsObserver, excluded, 'Revisit explicit dependency exclusions')
const selected = all.filter(p => !excluded.includes(p))
assert.equal(selected.length, 69)
for (const file of excluded) console.error('Excluded missing @hirez_io/observer-spy: ' + base + file)
writeFileSync('upstream.config.mjs', 'export default { test: { maxWorkers: 1 } }\n')
execFileSync('node_modules/.bin/vitest', [
  'run', '--config', 'upstream.config.mjs', '--reporter=json', '--outputFile=upstream-results.json',
  ...selected.map(p => base + p)
], { stdio: ['ignore', 2, 2] })
const result = JSON.parse(readFileSync('upstream-results.json', 'utf8'))
assert.equal(result.success, true)
assert.equal(result.testResults.length, 69)
assert.equal(result.numTotalTests, 922)
assert.equal(result.numPassedTests, 922)
assert.equal(result.numPendingTests, 0)
assert.equal(result.numTodoTests, 0)
assert.deepEqual(result.testResults.map(r => r.name.split(base)[1]).sort(), selected)
for (const file of result.testResults) {
  assert.equal(file.status, 'passed')
  for (const test of file.assertionResults) assert.equal(test.status, 'passed')
}
console.error('Upstream-only control: 69 files, 922 passed, 6 excluded. No Rust coverage claim.')
