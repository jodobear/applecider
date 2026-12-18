import { resolve } from 'node:path'
const names = ['core', 'common', 'content', 'relay', 'signers']
export default {
  resolve: { alias: names.flatMap(name => [
    { find: new RegExp('^applesauce-' + name + '$'), replacement: resolve('ts/packages/' + name + '/src/index.ts') },
    { find: new RegExp('^applesauce-' + name + '/'), replacement: resolve('ts/packages/' + name + '/src') + '/' }
  ]) },
  test: { maxWorkers: 1 }
}
