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

// `RestoreOptions` and the restore methods as `generated.d.ts` declares them.
// Callers pass these options as object literals or implement the interface
// structurally, so each member must stay with its type and stay optional, and
// a new member must be added here on purpose.
const FROZEN_MEMBERS = ['version?: string', 'ifNotExists?: boolean']

const FROZEN_SIGNATURES = [
  'restore(path: string, options?: RestoreOptions | undefined | null): Promise<void>',
  'restoreSync(path: string, options?: RestoreOptions | undefined | null): void',
]

const RESTORES = [
  ['restore', (op, path, options) => op.restore(path, options)],
  ['restoreSync', async (op, path, options) => op.restoreSync(path, options)],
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

describe('RestoreOptions keeps its surface', () => {
  const op = new Operator('memory')

  test('declares exactly the frozen members', () => {
    assert.sameMembers(declared('interface', 'RestoreOptions'), FROZEN_MEMBERS)
  })

  for (const signature of FROZEN_SIGNATURES) {
    test(signature, () => {
      assert.include(declared('declare class', 'Operator'), signature)
    })
  }

  for (const [method, restore] of RESTORES) {
    test(`${method} passes version and ifNotExists to core`, async () => {
      // Core rejects `ifNotExists` without a `version` before it checks the
      // service, so this works on memory, which cannot restore.
      await expect(restore(op, 'file', { ifNotExists: true })).rejects.toThrowError(
        /^ConfigInvalid \(permanent\) at restore\b.* if_not_exists requires a restore version/,
      )
      for (const options of [
        undefined,
        {},
        { ifNotExists: false },
        { version: 'v1' },
        { version: 'v1', ifNotExists: true },
      ]) {
        await expect(restore(op, 'file', options)).rejects.toThrowError(/^Unsupported \(permanent\) at restore\b/)
      }
    })
  }
})
