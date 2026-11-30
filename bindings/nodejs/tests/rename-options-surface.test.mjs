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

import { mkdtempSync, readFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import path from 'node:path'

import { assert, describe, expect, test } from 'vitest'

import { Operator } from '../index.mjs'

// `RenameOptions` and the rename methods as `generated.d.ts` declares them.
// Callers pass these options as object literals or implement the interface
// structurally, so each member must stay with its type and stay optional, and
// a new member must be added here on purpose.
const FROZEN_MEMBERS = ['ifNotExists?: boolean']

const FROZEN_SIGNATURES = [
  'rename(from: string, to: string, options?: RenameOptions | undefined | null): Promise<void>',
  'renameSync(from: string, to: string, options?: RenameOptions | undefined | null): void',
]

const RENAMES = [
  ['rename', (op, from, to, options) => op.rename(from, to, options)],
  ['renameSync', async (op, from, to, options) => op.renameSync(from, to, options)],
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

describe('RenameOptions keeps its surface', () => {
  // Memory cannot rename, so these tests rename on `fs`. It supports
  // `ifNotExists` on Linux only.
  const op = new Operator('fs', { root: mkdtempSync(path.join(tmpdir(), 'opendal-rename-options-')) })
  let n = 0
  const fresh = () => `rename-options-surface-${++n}`

  test('declares exactly the frozen members', () => {
    assert.sameMembers(declared('interface', 'RenameOptions'), FROZEN_MEMBERS)
  })

  for (const signature of FROZEN_SIGNATURES) {
    test(signature, () => {
      assert.include(declared('declare class', 'Operator'), signature)
    })
  }

  for (const [method, rename] of RENAMES) {
    test(`${method} with ifNotExists`, async () => {
      const [from, to] = [fresh(), fresh()]
      op.writeSync(from, 'new')
      op.writeSync(to, 'old')
      if (op.capability().renameWithIfNotExists) {
        await expect(rename(op, from, to, { ifNotExists: true })).rejects.toThrowError(
          /^ConditionNotMatch \(permanent\) at rename\b/,
        )
        const free = fresh()
        await rename(op, from, free, { ifNotExists: true })
        assert.equal(op.readSync(free).toString(), 'new')
      } else {
        // The option reaches core as `if_not_exists`, which this service does
        // not support.
        await expect(rename(op, from, to, { ifNotExists: true })).rejects.toThrowError(
          /^Unsupported \(permanent\) at rename\b.* with the arguments if_not_exists\./,
        )
        assert.equal(op.readSync(from).toString(), 'new')
      }
      assert.equal(op.readSync(to).toString(), 'old')
    })

    test(`${method} without ifNotExists overwrites the destination`, async () => {
      for (const options of [undefined, {}, { ifNotExists: false }]) {
        const [from, to] = [fresh(), fresh()]
        op.writeSync(from, 'new')
        op.writeSync(to, 'old')
        await rename(op, from, to, options)
        assert.equal(op.readSync(to).toString(), 'new', JSON.stringify(options))
      }
    })
  }
})
