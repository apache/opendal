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

// `DeleteOptions` and the delete methods as `generated.d.ts` declares them.
// Callers pass these options as object literals or implement the interface
// structurally, so each member must stay with its type and stay optional, and
// a new member must be added here on purpose.
//
// Each member comes with a value of its type, the core option it sets, and
// the capability that core checks for that option. A service without the
// capability must reject the delete naming the core option.
const FROZEN_MEMBERS = [
  ['version?: string', 'v1', 'version', 'deleteWithVersion'],
  ['recursive?: boolean', true, 'recursive', 'deleteWithRecursive'],
  ['ifMatch?: string', '"etag"', 'if_match', 'deleteWithIfMatch'],
  ['ifNoneMatch?: string', '"etag"', 'if_none_match', 'deleteWithIfNoneMatch'],
  ['ifVersionMatch?: string', '7', 'if_version_match', 'deleteWithIfVersionMatch'],
  ['ifVersionNotMatch?: string', '7', 'if_version_not_match', 'deleteWithIfVersionNotMatch'],
  // Core derives a condition from `ifNotChanged`; its own test below covers it.
  ['ifNotChanged?: Metadata', null, 'if_not_changed', null],
]

const FROZEN_SIGNATURES = [
  'delete(path: string, options?: DeleteOptions | undefined | null): Promise<void>',
  'deleteSync(path: string, options?: DeleteOptions | undefined | null): void',
]

const DELETES = [
  ['delete', (op, path, options) => op.delete(path, options)],
  ['deleteSync', async (op, path, options) => op.deleteSync(path, options)],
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

describe('DeleteOptions keeps its historical surface', () => {
  const op = new Operator('memory')

  test('declares exactly the frozen members', () => {
    assert.sameMembers(
      declared('interface', 'DeleteOptions'),
      FROZEN_MEMBERS.map(([member]) => member),
    )
  })

  for (const signature of FROZEN_SIGNATURES) {
    test(signature, () => {
      assert.include(declared('declare class', 'Operator'), signature)
    })
  }

  for (const [member, value, coreOption, capability] of FROZEN_MEMBERS.filter(([, value]) => value !== null)) {
    const [, field] = member.match(/^(\w+)\?: /)
    const options = { [field]: value }

    for (const [method, del] of DELETES) {
      test(`${method} with ${member}`, async () => {
        const file = `delete-options-surface/${method}-${field}`
        const missing = `delete-options-surface/${method}-${field}-missing`
        op.writeSync(file, 'content')

        if (op.capability()[capability]) {
          // The delete accepts a value of the declared type, and a missing
          // path is a successful no-op.
          await del(op, file, options)
          assert.isFalse(op.existsSync(file))
          await del(op, missing, options)
        } else {
          // The option reaches core as `coreOption`, which this service does
          // not support, so the delete fails even for a missing path.
          const unsupported = new RegExp(
            `^Unsupported \\(permanent\\) at delete\\b.* with the arguments ${coreOption}\\.`,
          )
          await expect(del(op, file, options)).rejects.toThrowError(unsupported)
          await expect(del(op, missing, options)).rejects.toThrowError(unsupported)
          assert.isTrue(op.existsSync(file))
        }
      })
    }
  }

  for (const [method, del] of DELETES) {
    test(`${method} passes ifNotChanged to core`, async () => {
      const file = `delete-options-surface/${method}-if-not-changed`
      const metadata = op.writeSync(file, 'content')
      // Memory metadata has neither a version nor an ETag, so core cannot
      // derive a condition from it.
      await expect(del(op, file, { ifNotChanged: metadata })).rejects.toThrowError(
        /^ConfigInvalid \(permanent\) at delete\b.* if_not_changed requires a version or a non-weak ETag/,
      )
      // A value that is not a `Metadata` fails before core sees it. napi
      // converts it before `delete` returns a promise, so `delete` throws.
      await expect((async () => del(op, file, { ifNotChanged: { etag: '"etag"' } }))()).rejects.toThrowError(
        'Failed to recover `Metadata` type',
      )
      assert.isTrue(op.existsSync(file))
    })

    test(`${method} deletes descendants only with recursive`, async () => {
      const dir = `delete-options-surface/${method}-dir/`
      op.writeSync(`${dir}child`, 'content')

      // Without `recursive`, the delete targets only the directory itself;
      // memory refuses to delete a directory that still has children.
      for (const options of [undefined, {}, { recursive: false }]) {
        await del(op, dir, options).catch(() => {})
        assert.isTrue(op.existsSync(`${dir}child`), JSON.stringify(options))
      }

      await del(op, dir, { recursive: true })
      assert.isFalse(op.existsSync(`${dir}child`))
    })
  }
})
