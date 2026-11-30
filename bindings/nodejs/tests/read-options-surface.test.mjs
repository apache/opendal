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

const content = '0123456789abcdef'

// `ReadOptions` and the read methods as `generated.d.ts` declares them.
// Callers pass these options as object literals or implement the interface
// structurally, so each member must stay with its type and stay optional, and
// a new member must be added here on purpose.
//
// Each member comes with a value of its type and the core option it sets.
// When core checks a capability for that option, the capability is listed
// too, and a service without it must reject the read naming the core option.
// Otherwise the read must return the listed content.
const FROZEN_MEMBERS = [
  ['version?: string', 'v1', 'version', 'readWithVersion', content],
  ['concurrent?: number', 4, 'concurrent', null, content],
  ['chunk?: number', 3, 'chunk', null, content],
  ['gap?: bigint', 1n, 'gap', null, content],
  ['offset?: bigint', 10n, 'range', null, 'abcdef'],
  ['size?: bigint', 4n, 'range', null, '0123'],
  ['ifMatch?: string', '"etag"', 'if_match', 'readWithIfMatch', content],
  ['ifNoneMatch?: string', '"etag"', 'if_none_match', 'readWithIfNoneMatch', content],
  ['ifModifiedSince?: string', new Date(0).toISOString(), 'if_modified_since', 'readWithIfModifiedSince', content],
  ['ifUnmodifiedSince?: string', '2100-01-01T00:00:00Z', 'if_unmodified_since', 'readWithIfUnmodifiedSince', content],
  ['contentType?: string', 'text/plain', 'override_content_type', null, content],
  ['cacheControl?: string', 'no-cache', 'override_cache_control', null, content],
  ['contentDisposition?: string', 'attachment', 'override_content_disposition', null, content],
  ['limit?: bigint', 4n, 'limit', null, '0123'],
  ['ifVersionMatch?: string', '7', 'if_version_match', 'readWithIfVersionMatch', content],
  ['ifVersionNotMatch?: string', '7', 'if_version_not_match', 'readWithIfVersionNotMatch', content],
  ['contentLengthHint?: bigint', 16n, 'content_length_hint', null, content],
]

const FROZEN_SIGNATURES = [
  'read(path: string, options?: ReadOptions | undefined | null): Promise<Buffer>',
  'readSync(path: string, options?: ReadOptions | undefined | null): Buffer',
  // The `ReadOptions` docs say that `presignRead` takes no options, so the
  // response header overrides cannot reach a presigned read.
  'presignRead(path: string, expires: number): Promise<PresignedRequest>',
]

const READS = [
  ['read', (op, path, options) => op.read(path, options)],
  ['readSync', async (op, path, options) => op.readSync(path, options)],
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

describe('ReadOptions keeps its historical surface', () => {
  const op = new Operator('memory')
  const file = 'read-options-surface'
  op.writeSync(file, content)

  test('declares exactly the frozen members', () => {
    assert.sameMembers(
      declared('interface', 'ReadOptions'),
      FROZEN_MEMBERS.map(([member]) => member),
    )
  })

  for (const signature of FROZEN_SIGNATURES) {
    test(signature, () => {
      assert.include(declared('declare class', 'Operator'), signature)
    })
  }

  for (const [member, value, coreOption, capability, expected] of FROZEN_MEMBERS) {
    const [, field] = member.match(/^(\w+)\?: /)
    const options = { [field]: value }

    for (const [method, read] of READS) {
      test(`${method} with ${member}`, async () => {
        if (capability === null || op.capability()[capability]) {
          // The read accepts a value of the declared type.
          assert.equal((await read(op, file, options)).toString(), expected)
        } else {
          // The option reaches core as `coreOption`, which this service does
          // not support.
          const unsupported = new RegExp(
            `^Unsupported \\(permanent\\) at read\\b.* with the arguments ${coreOption}\\.`,
          )
          await expect(read(op, file, options)).rejects.toThrowError(unsupported)
        }
      })
    }
  }

  for (const [method, read] of READS) {
    test(`${method} converts each member as main did`, async () => {
      // `offset` and `size` select one byte range together.
      assert.equal((await read(op, file, { offset: 3n, size: 4n })).toString(), '3456')
      assert.equal((await read(op, file, { chunk: 0, concurrent: 0 })).toString(), content)
      assert.equal((await read(op, file, { chunk: 4, concurrent: 2 })).toString(), content)
      // `chunk` reaches core: only a chunked read checks an offset past the
      // end against the file size on memory, and a zero `chunk` reads as if
      // it were omitted.
      assert.equal((await read(op, file, { offset: 100n })).length, 0)
      assert.equal((await read(op, file, { offset: 100n, chunk: 0 })).length, 0)
      await expect(read(op, file, { offset: 100n, chunk: 4 })).rejects.toThrowError(/^RangeNotSatisfied \(permanent\)/)
      // `gap` ignores its sign and the bits above 64, as main did.
      assert.equal((await read(op, file, { gap: -1n })).toString(), content)
      assert.equal((await read(op, file, { gap: 1n << 64n })).toString(), content)
      // An empty range returns no bytes without accessing storage.
      assert.equal((await read(op, `${file}-missing`, { size: 0n })).length, 0)
    })

    test(`${method} applies limit and contentLengthHint as core documents`, async () => {
      // `limit` accepts EOF after a valid starting byte, and a zero `limit`
      // returns no bytes without accessing storage.
      assert.equal((await read(op, file, { offset: 14n, limit: 4n })).toString(), 'ef')
      assert.equal((await read(op, file, { offset: 2n, size: 6n, limit: 3n })).toString(), '234')
      assert.equal((await read(op, `${file}-missing`, { limit: 0n })).length, 0)
      await expect(read(op, file, { offset: 16n, limit: 1n })).rejects.toThrowError(/^RangeNotSatisfied \(permanent\)/)
      for (const options of [{ chunk: 4 }, { concurrent: 2 }]) {
        await expect(read(op, file, { limit: 2n, ...options })).rejects.toThrowError(
          /^ConfigInvalid \(permanent\) .* read limit cannot be combined with chunk or concurrent reads/,
        )
      }
      // A chunked read trusts `contentLengthHint` instead of stating the file.
      assert.equal((await read(op, file, { chunk: 4, contentLengthHint: 8n })).toString(), '01234567')
    })

    test(`${method} rejects invalid values in main's order`, async () => {
      const invalid = {
        offset: -1n,
        size: 1n << 64n,
        limit: -1n,
        ifModifiedSince: 'not-a-date',
        ifUnmodifiedSince: 'not-a-date',
        contentLengthHint: 1n << 64n,
        concurrent: 1.5,
      }
      for (const [field, message] of [
        ['offset', 'offset must not be negative'],
        ['size', 'size must not be greater than 18446744073709551615'],
        ['limit', 'limit must not be negative'],
        ['ifModifiedSince', 'ifModifiedSince must be an ISO 8601 timestamp'],
        ['ifUnmodifiedSince', 'ifUnmodifiedSince must be an ISO 8601 timestamp'],
        ['contentLengthHint', 'contentLengthHint must not be greater than 18446744073709551615'],
        ['concurrent', 'concurrent must be an integer between 0 and 4294967295'],
      ]) {
        await expect(read(op, file, invalid)).rejects.toThrowError(message)
        delete invalid[field]
      }
      assert.deepEqual(invalid, {})
    })
  }
})
