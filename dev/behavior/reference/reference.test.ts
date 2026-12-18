import assert from 'node:assert/strict'
import { readFileSync, writeFileSync, readdirSync } from 'node:fs'
import { it } from 'vitest'
import { ReadonlySigner } from 'applesauce-signers/signers/readonly-signer'
import { EventStore } from 'applesauce-core'
import { matchFilter } from 'applesauce-core/helpers/filter'
import { getSeenRelays } from 'applesauce-core/helpers/relays'
import { getProfileContent, isValidProfile } from 'applesauce-core/helpers/profile'
import { getTagValue } from 'applesauce-core/helpers/event'
import { processTags, isTTag } from 'applesauce-core/helpers/tags'
import { ProfileModel } from 'applesauce-core/models/profile'
import { TimelineModel } from 'applesauce-core/models/timeline'
import { ProfileFactory } from 'applesauce-core/factories/profile'
import { getArticleTitle, getArticlePublished, isValidArticle } from 'applesauce-common/helpers/article'
import { getMediaAttachmentURLsFromContent } from 'applesauce-content/helpers/media'
import { parseRelayCountResponse } from 'applesauce-relay/helpers/count'
import { fromAbortSignal } from 'applesauce-relay/helpers/abort'

const read = path => JSON.parse(readFileSync(path, 'utf8'))
const cases = read('cases.json')
const fixtures = read('events.json')
const event = name => structuredClone(fixtures[name])
const label = e => Object.keys(fixtures).find(name => fixtures[name].id === e.id)
const base = () => ({...event('LOW_42'), tags:[['t','cat'],['t','black'],['long','v'],['empty','']]})
const filters = {
  'filter-kind': {kinds:[0]}, 'filter-wrong-kind': {kinds:[1]},
  'filter-empty-authors': {authors:[]}, 'filter-inclusive-time': {since:42,until:42},
  'filter-limit-zero': {limit:0}, 'filter-and-tags': {'&t':['cat','black']},
  'filter-and-missing': {'&t':['cat','white']}, 'filter-or-tags': {'#t':['white','cat']},
  'filter-empty-tag': {'#t':[]}, 'filter-until-zero': {until:0}, 'filter-long-tag': {'#long':['v']}
}
const observations: Record<string, unknown> = {}
const adapters: Record<string, () => unknown> = Object.fromEntries(Object.entries(filters).map(([id, f]) => [id, () => matchFilter(f, base())]))
function storeCase(fn) {
  const store = new EventStore()
  try { return fn(store) } finally { store.dispose() }
}
Object.assign(adapters, {
  'replacement-invalid-source': () => storeCase(store => {
    store.add(event('LOW_42'),'wss://a.example/')
    const bad = event('LOW_42'); bad.content += '!'
    store.add(bad,'wss://bad.example/')
    return [...getSeenRelays(store.getEvent(fixtures.LOW_42.id))!].sort()
  }),
  'signed-verification': () => [false,true].map(tamper => storeCase(store => {
    const e = event('NOTE_60'); if(tamper) e.content += '!'; return store.add(e) !== null
  })),
  'duplicate-sources': () => storeCase(store => {
    store.add(event('NOTE_60'),'wss://a.example/')
    store.add(event('NOTE_60'),'wss://a.example/')
    store.add(event('NOTE_60'),'wss://b.example/')
    return [...getSeenRelays(store.getEvent(fixtures.NOTE_60.id))!].sort()
  }),
  'timeline-distinct-seconds': () => storeCase(store => {
    store.keepOldVersions = true
    for(const name of ['OLD_41','LOW_42','NOTE_60']) store.add(event(name))
    // Keep all metadata versions for this read; default replacement tested separately.
    return store.getTimeline({}).map(label)
  }),
  'timeline-tie-order': () => storeCase(store => {
    store.keepOldVersions = true
    const snapshots: string[][] = []
    const sub = store.model(TimelineModel, {}, {includeOldVersion:true,batchWindow:false}).subscribe(rows => snapshots.push(rows.map(label)))
    store.add(event('LOW_42')); store.add(event('HIGH_42')); sub.unsubscribe()
    return snapshots.at(-1)
  }),
  'profile-winner': () => storeCase(store => {
    store.add(event('HIGH_42'));store.add(event('LOW_42'))
    return label(store.getReplaceable(0,fixtures.LOW_42.pubkey))
  }),
  'profile-history': () => storeCase(store => {
    store.add(event('OLD_41'));store.add(event('LOW_42'))
    return store.getTimeline({kinds:[0]}).map(label)
  }),
  'profile-content': () => getProfileContent(event('LOW_42'))?.name,
  'profile-invalid-json': () => isValidProfile(event('BROKEN_43')),
  'profile-normalization': () => getProfileContent({...base(),content:'{"website":"example.org"}'})?.website,
  'tag-empty-value': () => getTagValue(base(),'empty') === '',
  'store-callback-stop': () => storeCase(store => {
    let calls = 0; const sub = store.insert$.subscribe(() => calls++)
    store.add(event('LOW_42'));sub.unsubscribe();store.add(event('NOTE_60'));return calls
  }),
  'profile-derived-model': () => storeCase(store => {
    const names: unknown[] = []
    const sub = store.model(ProfileModel, fixtures.LOW_42.pubkey).subscribe(profile => names.push(profile?.name ?? null))
    store.add(event('LOW_42'));store.add(event('BROKEN_43'));sub.unsubscribe();store.add(event('STRAY_D_44'));return names
  }),
  'profile-factory': async () => {
    const template = await ProfileFactory.create().name('Alice').about('hi').created(123)
    return {...template,content:JSON.parse(template.content)}
  },
  'article-tags': () => {
    const e = {...base(),kind:30023,content:'Body',tags:[['title','Title']]}
    return {title:getArticleTitle(e),published:getArticlePublished(e),valid:isValidArticle(e)}
  },
  'content-media': () => getMediaAttachmentURLsFromContent('image https://example.org/' + 'ab'.repeat(32) + '.png'),
  'relay-count-valid': () => parseRelayCountResponse({count:0,approximate:false}),
  'relay-count-invalid': () => [-1,0.5].map(count => {try {parseRelayCountResponse({count});return false} catch {return true}}),
  'relay-abort-unsubscribe': () => {
    const controller = new AbortController();let next=0,complete=0
    const sub = fromAbortSignal(controller.signal).subscribe({next:()=>next++,complete:()=>complete++})
    sub.unsubscribe();controller.abort();return [next,complete]
  },
  'relay-abort-lifecycle': () => {
    const controller = new AbortController();let next=0,complete=0
    fromAbortSignal(controller.signal).subscribe({next:()=>next++,complete:()=>complete++})
    controller.abort();controller.abort();return [next,complete]
  },
  'readonly-signer': async () => {
    const signer = new ReadonlySigner(fixtures.LOW_42.pubkey)
    let rejected = false
    try { await signer.signEvent() } catch { rejected = true }
    return {key:await signer.getPublicKey(),rejected}
  },
  'tag-pipeline': () => processTags([['t'],['t',''],['t','cat'],['p','bob']], tag => isTTag(tag) ? tag[1] : undefined)
})

it('checks all pinned package names and declared entrypoints/exports', () => {
  const inventory = read('inventory.json')
  const missing = new Set<string>()
  assert.deepEqual(readdirSync('ts/packages').sort(),Object.keys(inventory).sort())
  for(const [name, expected] of Object.entries(inventory)) {
    const pkg = read('ts/packages/' + name + '/package.json')
    assert.deepEqual({name:pkg.name,main:pkg.main ?? null,exports:pkg.exports ?? null},expected)
    const files = readdirSync('ts/packages/' + name + '/src', {recursive:true})
    const declarations = [pkg.main, ...Object.values(pkg.exports ?? {}).flatMap(entry => entry === null ? [] : typeof entry === 'string' ? [entry] : Object.values(entry))]
    for (const declaration of declarations) {
      const source = declaration.replace(/^\.?\/dist\//, '').replace(/^(dist\/)/, '').replace(/(\.d\.ts|\.js)$/, '')
      const pattern = new RegExp('^' + source.split('*').join('[^/]+') + '$')
      if (!files.some(file => pattern.test(file.replace(/\.tsx?$/, '')))) missing.add(name + ':' + declaration)
    }
  }
  // Pinned upstream manifest declares types exports without a source file.
  assert.deepEqual([...missing].sort(), ['wallet-connect:./dist/types.d.ts','wallet-connect:./dist/types.js'])
})
it('executes every registered upstream case against independent expectations', async () => {
  assert.equal(new Set(cases.map(c=>c.id)).size,cases.length)
  assert.deepEqual(Object.keys(adapters).sort(),cases.map(c=>c.id).sort())
  for(const row of cases) {
    const actual = await adapters[row.id]()
    assert.deepEqual(actual,row.ts,row.id)
    observations[row.id] = actual
  }
  writeFileSync('observed.json',JSON.stringify(observations)+'\n')
})
