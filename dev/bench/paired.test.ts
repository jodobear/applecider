import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { appendFileSync, writeFileSync } from 'node:fs'
import { it } from 'vitest'
import { EventStore } from 'applesauce-core'
import { initNostrWasm } from 'nostr-wasm'
import type { Filter } from 'nostr-tools'

const count = Number(process.env.COUNT)
const rounds = Number(process.env.ROUNDS)
const pairs = Number(process.env.PAIRS)

it('compares verified imports and matching ordered feed IDs', async () => {
  const wasm = await initNostrWasm()
  // Published test keys. Unique seconds avoid the known tie-order difference.
  const many = process.env.MANY_AUTHORS === '1'
  const keys = Array.from({length: many ? count : 8}, (_, i) => {
    const key = new Uint8Array(32)
    new DataView(key.buffer).setUint32(28, i + 1)
    return key
  })
  const rows = Array.from({length: count}, (_, i) => {
    const tags = []
    if (many) {
      if (i % 2 === 0) tags.push(['r', 'https://example.org/' + i])
      if (i % 4 === 0) tags.push(['t', 'common'])
      if (i % 128 === 0) tags.push(['t', 'rare'])
    }
    const event = { kind: 1, created_at: 1700000000 + i, tags, content: 'note ' + i }
    wasm.finalizeEvent(event, keys[i % keys.length])
    return event
  })
  let seed = Number(process.env.SHUFFLE_SEED)
  for (let i = rows.length - 1; i > 0; i--) {
    seed = (Math.imul(1664525, seed) + 1013904223) >>> 0
    // Modulo repeats low-bit patterns shared by the author and tag cycles.
    const j = Math.floor((seed / 0x100000000) * (i + 1))
    ;[rows[i], rows[j]] = [rows[j], rows[i]]
  }
  const input = JSON.stringify(rows)
  writeFileSync('events.json', input)
  const author = rows[0].pubkey
  const ids = events => events.map(e => e.id)
  const sorted = [...rows].sort((a,b) => b.created_at - a.created_at)
  const subset = rows.slice(0, 1024)
  const selected = ids(subset)
  // Unique timestamps let an independent sort settle every page.
  const queries: Record<string, Filter> = {
    dense: {kinds:[1],limit:50},
    sparse: {kinds:[1],authors:[author],limit:50},
    exact: {kinds:[1],ids:selected,limit:50}
  }
  const expected: Record<string, string[]> = {
    all: ids(sorted),
    exact: ids(subset.sort((a,b) => b.created_at - a.created_at).slice(0, 50)),
    dense: ids(sorted.slice(0, 50)),
    sparse: ids(sorted.filter(e => e.pubkey === author).slice(0, 50))
  }
  if (many) {
    const authors = rows.slice(0, 1024).map(e => e.pubkey)
    assert.equal(new Set(authors).size, authors.length)
    queries.group = {kinds:[1], authors, limit:50}
    // Each author wrote exactly one event.
    expected.group = expected.exact
    for (const topic of ['common', 'rare', 'absent']) {
      queries[topic] = {kinds:[1], authors, '#t':[topic], limit:50}
      expected[topic] = ids(subset.filter(e => e.tags.some(t => t[0] === 't' && t[1] === topic)).slice(0, 50))
    }
  }
  writeFileSync('queries.json', JSON.stringify(Object.entries(queries)))
  const measureRust = () => JSON.parse(execFileSync('./measure', ['--paired'], {
    encoding: 'utf8', maxBuffer: 8 << 20
  }))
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
      const first = process.env.RUST_FIRST === '1' ? measureRust() : undefined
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
      const ts: Record<string, number> = {import: elapsed}
      for (const [key, filter] of Object.entries(queries)) ts[key] = read(filter, expected[key])
      const result = first ?? measureRust()
      assert.deepEqual(result.all, expected.all)
      const rust: Record<string, number> = {import: result.import}
      for (const key of Object.keys(queries)) {
        assert.deepEqual(result[key].ids, expected[key])
        rust[key] = result[key].ms
      }
      if (i < 0) continue
      appendFileSync('samples.jsonl', JSON.stringify({mode, i, ts, rust}) + '\n')
      samples.push({ts, rust})
    }
    for (const key of ['import', ...Object.keys(queries)]) {
      const ratios = samples.map(s => s.ts[key] / s.rust[key]).sort((a,b) => a - b)
      const median = (ratios[(pairs-1)>>1] + ratios[pairs>>1]) / 2
      appendFileSync('summary.jsonl', JSON.stringify({mode, key, median, min:ratios[0], max:ratios.at(-1)}) + '\n')
    }
  }
}, 3600000)
