import { resolve } from 'node:path'
const base = resolve('ts/packages/core/src')
export default {
  resolve: { alias: [
    { find: /^applesauce-core$/, replacement: base + '/index.ts' },
    { find: /^applesauce-core\//, replacement: base + '/' }
  ] }
}
