import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { appendFileSync, writeFileSync } from 'node:fs'
import { it } from 'vitest'
import { EventStore } from 'applesauce-core'
import { initNostrWasm } from 'nostr-wasm'

const count = Number(process.env.COUNT)
const rounds = Number(process.env.ROUNDS)
const pairs = Number(process.env.PAIRS)

it('compares verified imports and matching ordered feed IDs', async () => {
  const wasm = await initNostrWasm()
  // Published test keys. Unique seconds avoid the known tie-order difference.
  const keys = Array.from({length: 8}, (_, i) => {
    const key = new Uint8Array(32)
    key[31] = i + 1
    return key
  })
  const rows = Array.from({length: count}, (_, i) => {
    const event = { kind: 1, created_at: 1700000000 + i, tags: [], content: 'note ' + i }
    wasm.finalizeEvent(event, keys[i % keys.length])
    return event
  })
  let seed = 13
  for (let i = rows.length - 1; i > 0; i--) {
    seed = (Math.imul(1664525, seed) + 1013904223) >>> 0
    const j = seed % (i + 1)
    ;[rows[i], rows[j]] = [rows[j], rows[i]]
  }
  const input = JSON.stringify(rows)
  writeFileSync('events.json', input)
  const author = rows[0].pubkey
  const ids = events => events.map(e => e.id)
  const sorted = [...rows].sort((a,b) => b.created_at - a.created_at)
  const subset = rows.slice(0, 1024)
  const selected = ids(subset)
  const expected = {
    all: ids(sorted),
    exact: ids(subset.sort((a,b) => b.created_at - a.created_at).slice(0, 50)),
    dense: ids(sorted.slice(0, 50)),
    sparse: ids(sorted.filter(e => e.pubkey === author).slice(0, 50))
  }
  const verifyEvent = event => {
    try { wasm.verifyEvent(event); return true } catch { return false }
  }
  for (const mode of ['wasm', 'js']) {
    const options = mode === 'js' ? {} : { verifyEvent }
    const bad = JSON.parse(input)[0]
    bad.content += '!'
    assert.ok(!new EventStore(options).add(bad))
    const samples = []
    for (let i = -1; i < pairs; i++) {
      const store = new EventStore(options)
      const start = performance.now()
      for (const row of JSON.parse(input)) {
        if (!store.add(row)) throw Error('valid event rejected')
      }
      const elapsed = performance.now() - start
      assert.deepEqual(ids(store.getTimeline({kinds:[1]})), expected.all)
      function read(filter, wanted) {
        assert.deepEqual(ids(store.getTimeline(filter)), wanted)
        const start = performance.now()
        for (let n = 0; n < rounds; n++) {
          assert.equal(store.getTimeline(filter).length, wanted.length)
        }
        return performance.now() - start
      }
      const ts = {
        import: elapsed,
        dense: read({kinds:[1],limit:50}, expected.dense),
        sparse: read({kinds:[1],authors:[author],limit:50}, expected.sparse),
        exact: read({kinds:[1],ids:selected,limit:50}, expected.exact)
      }
      const result = JSON.parse(execFileSync('./measure', {
        encoding: 'utf8', maxBuffer: 8 << 20, env: {...process.env, AUTHOR: author, EXACT_IDS: "1"}
      }))
      assert.deepEqual(result.all, expected.all)
      for (const key of ['dense','sparse','exact']) assert.deepEqual(result[key].ids, expected[key])
      if (i < 0) continue
      const rust = { import: result.import, dense: result.dense.ms, sparse: result.sparse.ms, exact: result.exact.ms }
      appendFileSync('samples.jsonl', JSON.stringify({mode, i, ts, rust}) + '\n')
      samples.push({ts, rust})
    }
    for (const key of ['import','dense','sparse','exact']) {
      const ratios = samples.map(s => s.ts[key] / s.rust[key]).sort((a,b) => a - b)
      const median = (ratios[(pairs-1)>>1] + ratios[pairs>>1]) / 2
      appendFileSync('summary.jsonl', JSON.stringify({mode, key, median, min:ratios[0], max:ratios.at(-1)}) + '\n')
    }
  }
}, 3600000)
