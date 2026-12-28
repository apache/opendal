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

import { mkdtempSync } from 'node:fs'
import { tmpdir } from 'node:os'
import path from 'node:path'

import { assert, describe, expect, test } from 'vitest'

import { Operator } from '../index.mjs'
import { declared } from './declarations.mjs'

const content = '0123456789abcdef'

// `CopyOptions` and the copy methods as `generated.d.ts` declares them.
// Callers pass these options as object literals or implement the interface
// structurally, so each member must stay with its type and stay optional, and
// a new member must be added here on purpose.
//
// Each member comes with a value of its type and the core option it sets.
// When core checks a capability for that option, the capability is listed
// too, and a service without it must reject the copy naming the core option.
// Otherwise the copy must copy the content.
const FROZEN_MEMBERS = [
  ['ifNotExists?: boolean', true, 'if_not_exists', 'copyWithIfNotExists'],
  ['ifMatch?: string', '"etag"', 'if_match', 'copyWithIfMatch'],
  ['ifNoneMatch?: string', '"etag"', 'if_none_match', 'copyWithIfNoneMatch'],
  ['ifVersionMatch?: string', '7', 'if_version_match', 'copyWithIfVersionMatch'],
  ['ifVersionNotMatch?: string', '7', 'if_version_not_match', 'copyWithIfVersionNotMatch'],
  // Core derives a condition from `ifNotChanged`; its own test below covers it.
  ['ifNotChanged?: Metadata', null, 'if_not_changed', null],
  ['sourceVersion?: string', 'v1', 'source_version', 'copyWithSourceVersion'],
  ['replaceMetadata?: boolean', true, 'replace_metadata', 'copyWithReplaceMetadata'],
  // These fields require explicit opt-in. The tests below cover that check.
  ['userMetadata?: Record<string, string>', null, 'user_metadata', 'copyWithUserMetadata'],
  ['contentType?: string', null, 'content_type', null],
  ['contentLanguage?: string', null, 'content_language', null],
  ['contentDisposition?: string', null, 'content_disposition', null],
  ['contentEncoding?: string', null, 'content_encoding', null],
  ['cacheControl?: string', null, 'cache_control', null],
  ['sourceContentLengthHint?: bigint', 16n, 'source_content_length_hint', null],
  ['concurrent?: number', 4, 'concurrent', null],
  ['chunk?: bigint', 4n, 'chunk', null],
]

const FROZEN_SIGNATURES = [
  'copy(from: string, to: string, options?: CopyOptions | undefined | null): Promise<void>',
  'copySync(from: string, to: string, options?: CopyOptions | undefined | null): void',
]

const COPIES = [
  ['copy', (op, from, to, options) => op.copy(from, to, options)],
  ['copySync', async (op, from, to, options) => op.copySync(from, to, options)],
]

describe('CopyOptions keeps its surface', () => {
  // Memory cannot copy, so these tests copy on `fs`.
  const op = new Operator('fs', { root: mkdtempSync(path.join(tmpdir(), 'opendal-copy-options-')) })
  const source = 'source'
  op.writeSync(source, content)
  let n = 0
  const fresh = () => `copy-options-surface-${++n}`

  test('declares exactly the frozen members', () => {
    assert.sameMembers(
      declared('interface', 'CopyOptions'),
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

    for (const [method, copy] of COPIES) {
      test(`${method} with ${member}`, async () => {
        const target = fresh()
        if (capability === null || op.capability()[capability]) {
          // The copy accepts a value of the declared type.
          await copy(op, source, target, options)
          assert.equal((await op.read(target)).toString(), content)
        } else {
          // The option reaches core as `coreOption`, which this service does
          // not support.
          const unsupported = new RegExp(
            `^Unsupported \\(permanent\\) at copy\\b.* with the arguments ${coreOption}\\.`,
          )
          await expect(copy(op, source, target, options)).rejects.toThrowError(unsupported)
          assert.isFalse(op.existsSync(target))
        }
      })
    }
  }

  for (const [method, copy] of COPIES) {
    test(`${method} requires opting in before checking for the same path`, async () => {
      for (const options of [
        { userMetadata: {} },
        { contentType: '' },
        { contentLanguage: 'en' },
        { contentDisposition: 'attachment' },
        { contentEncoding: 'gzip' },
        { cacheControl: 'no-store' },
      ]) {
        await expect(copy(op, source, source, options)).rejects.toThrowError(
          /^ConfigInvalid .*copy metadata options require replace_metadata=true/,
        )
      }
      assert.equal((await op.read(source)).toString(), content)
    })

    test(`${method} passes ifNotChanged to core`, async () => {
      const target = fresh()
      const metadata = op.writeSync(target, 'old')
      // `fs` metadata has neither a version nor an ETag, so core cannot
      // derive a condition from it.
      await expect(copy(op, source, target, { ifNotChanged: metadata })).rejects.toThrowError(
        /^ConfigInvalid \(permanent\) at copy\b.* if_not_changed requires a version or a non-weak ETag/,
      )
      // A value that is not a `Metadata` fails before core sees it. napi
      // converts it before `copy` returns a promise, so `copy` throws.
      await expect((async () => copy(op, source, target, { ifNotChanged: { etag: '"etag"' } }))()).rejects.toThrowError(
        'Failed to recover `Metadata` type',
      )
      assert.equal((await op.read(target)).toString(), 'old')
    })

    test(`${method} rejects invalid values in core's order`, async () => {
      // Which `sourceContentLengthHint`, `concurrent`, and `chunk` reach core
      // is not observable on `fs`; the generator test
      // `test_copy_options_conversion` pins their conversion.
      const invalid = {
        sourceContentLengthHint: -1n,
        concurrent: 1.5,
        chunk: 1n << 64n,
      }
      for (const [field, message] of [
        ['sourceContentLengthHint', 'sourceContentLengthHint must not be negative'],
        ['concurrent', 'concurrent must be an integer between 0 and 4294967295'],
        ['chunk', 'chunk must not be greater than 18446744073709551615'],
      ]) {
        await expect(copy(op, source, fresh(), invalid)).rejects.toThrowError(message)
        delete invalid[field]
      }
      assert.deepEqual(invalid, {})
    })
  }
})
