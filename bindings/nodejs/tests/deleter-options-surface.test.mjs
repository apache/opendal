/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

import { readFileSync } from 'node:fs'
import path from 'node:path'

import { assert, describe, expect, test } from 'vitest'

import { Operator } from '../index.mjs'

// `DeleterOptions` and the remove methods as `generated.d.ts` declares them.
// Callers pass these options as object literals or implement the interface
// structurally, so each member must stay with its type and stay optional, and
// a new member must be added here on purpose.
const FROZEN_MEMBERS = ['concurrent?: number']

const FROZEN_SIGNATURES = [
  'remove(paths: Array<string>, options?: DeleterOptions | undefined | null): Promise<void>',
  'removeSync(paths: Array<string>, options?: DeleterOptions | undefined | null): void',
]

const REMOVES = [
  ['remove', (op, paths, options) => op.remove(paths, options)],
  ['removeSync', async (op, paths, options) => op.removeSync(paths, options)],
]

function declared(kind, name) {
  const dts = readFileSync(path.resolve(__dirname, '../generated.d.ts'), 'utf8')
  const body = dts.match(new RegExp(`^export ${kind} ${name} \\{\\n([\\s\\S]*?)^\\}`, 'm'))
  assert.ok(body, `generated.d.ts declares ${kind} ${name}`)
  return body[1]
    .split('\n')
    .filter((line) => /^ {2}\w/.test(line))
    .map((line) => line.trim())
}

describe('DeleterOptions keeps its surface', () => {
  const op = new Operator('memory')
  let n = 0
  const fresh = () => `deleter-options-surface-${++n}`

  test('declares exactly the frozen members', () => {
    assert.sameMembers(declared('interface', 'DeleterOptions'), FROZEN_MEMBERS)
  })

  for (const signature of FROZEN_SIGNATURES) {
    test(signature, () => {
      assert.include(declared('declare class', 'Operator'), signature)
    })
  }

  for (const [method, remove] of REMOVES) {
    test(`${method} deletes every path with any concurrent`, async () => {
      // Which `concurrent` reaches core is not observable on memory; the
      // generator test `test_deleter_options_conversion` pins its conversion.
      for (const options of [undefined, {}, { concurrent: 0 }, { concurrent: 4 }]) {
        const paths = [fresh(), fresh(), fresh()]
        for (const path of paths) {
          op.writeSync(path, 'content')
        }
        await remove(op, paths, options)
        for (const path of paths) {
          assert.isFalse(op.existsSync(path), JSON.stringify(options))
        }
      }
    })

    test(`${method} rejects an invalid concurrent`, async () => {
      const path = fresh()
      op.writeSync(path, 'content')
      for (const concurrent of [1.5, -1, 2 ** 32]) {
        await expect(remove(op, [path], { concurrent })).rejects.toThrowError(
          'concurrent must be an integer between 0 and 4294967295',
        )
      }
      assert.isTrue(op.existsSync(path))
    })
  }
})
