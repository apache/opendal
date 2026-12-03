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

// `ReaderOptions` and the reader methods as `generated.d.ts` declares them.
// Callers pass these options as object literals or implement the interface
// structurally, so each member must stay with its type and stay optional, and
// a new member must be added here on purpose.
//
// Each member comes with a value of its type and the core option it sets.
// When core checks a capability for that option, the capability is listed
// too, and a service without it must reject the reader naming the core
// option. Otherwise the reader must return the whole file.
const FROZEN_MEMBERS = [
  ['version?: string', 'v1', 'version', 'readWithVersion'],
  ['concurrent?: number', 4, 'concurrent', null],
  ['chunk?: number', 3, 'chunk', null],
  ['prefetch?: number', 2, 'prefetch', null],
  ['gap?: bigint', 1n, 'gap', null],
  ['ifMatch?: string', '"etag"', 'if_match', 'readWithIfMatch'],
  ['ifNoneMatch?: string', '"etag"', 'if_none_match', 'readWithIfNoneMatch'],
  ['ifModifiedSince?: string', new Date(0).toISOString(), 'if_modified_since', 'readWithIfModifiedSince'],
  ['ifUnmodifiedSince?: string', '2100-01-01T00:00:00Z', 'if_unmodified_since', 'readWithIfUnmodifiedSince'],
  ['ifVersionMatch?: string', '7', 'if_version_match', 'readWithIfVersionMatch'],
  ['ifVersionNotMatch?: string', '7', 'if_version_not_match', 'readWithIfVersionNotMatch'],
  ['contentLengthHint?: bigint', 16n, 'content_length_hint', null],
]

const FROZEN_SIGNATURES = [
  'reader(path: string, options?: ReaderOptions | undefined | null): Promise<Reader>',
  'readerSync(path: string, options?: ReaderOptions | undefined | null): BlockingReader',
]

const READERS = [
  ['reader', async (op, path, options) => op.reader(path, options)],
  ['readerSync', async (op, path, options) => op.readerSync(path, options)],
]

// Read a `Reader` or `BlockingReader` to its end.
async function readAll(reader) {
  const chunks = []
  for (;;) {
    const buf = Buffer.alloc(5)
    const n = Number(await reader.read(buf))
    if (n === 0) {
      return Buffer.concat(chunks).toString()
    }
    chunks.push(buf.subarray(0, n))
  }
}

function declared(kind, name) {
  const dts = readFileSync(path.resolve(__dirname, '../generated.d.ts'), 'utf8')
  const body = dts.match(new RegExp(`^export ${kind} ${name} \\{\\n([\\s\\S]*?)^\\}`, 'm'))
  assert.ok(body, `generated.d.ts declares ${kind} ${name}`)
  return body[1]
    .split('\n')
    .filter((line) => /^ {2}\w/.test(line))
    .map((line) => line.trim())
}

describe('ReaderOptions keeps its historical surface', () => {
  const op = new Operator('memory')
  const file = 'reader-options-surface'
  const missing = `${file}-missing`
  op.writeSync(file, content)

  test('declares exactly the frozen members', () => {
    assert.sameMembers(
      declared('interface', 'ReaderOptions'),
      FROZEN_MEMBERS.map(([member]) => member),
    )
  })

  for (const signature of FROZEN_SIGNATURES) {
    test(signature, () => {
      assert.include(declared('declare class', 'Operator'), signature)
    })
  }

  for (const [member, value, coreOption, capability] of FROZEN_MEMBERS) {
    const [, field] = member.match(/^(\w+)\?: /)
    const options = { [field]: value }

    for (const [method, open] of READERS) {
      test(`${method} with ${member}`, async () => {
        if (capability === null || op.capability()[capability]) {
          // The reader accepts a value of the declared type.
          assert.equal(await readAll(await open(op, file, options)), content)
        } else {
          // The option reaches core as `coreOption`, which this service does
          // not support.
          const unsupported = new RegExp(
            `^Unsupported \\(permanent\\) at read\\b.* with the arguments ${coreOption}\\.`,
          )
          await expect(open(op, file, options)).rejects.toThrowError(unsupported)
        }
      })
    }
  }

  for (const [method, open] of READERS) {
    test(`${method} reads with chunk, concurrent, and prefetch, and converts chunk and gap as main did`, async () => {
      // Which `concurrent` and `prefetch` reach core is not observable on
      // memory; the generator test `test_reader_options_conversion` pins
      // their conversion.
      assert.equal(await readAll(await open(op, file, { chunk: 0, concurrent: 0, prefetch: 0 })), content)
      assert.equal(await readAll(await open(op, file, { chunk: 4, concurrent: 2, prefetch: 1 })), content)
      // `chunk` reaches core: only a reader with a positive `chunk` stats the
      // file before it returns, and a zero `chunk` reads as if it were
      // omitted.
      await expect(open(op, missing, { chunk: 4 })).rejects.toThrowError(/^NotFound \(permanent\) at stat\b/)
      for (const options of [{}, { chunk: 0 }]) {
        const reader = await open(op, missing, options)
        await expect(readAll(reader)).rejects.toThrowError(/^NotFound \(permanent\) at read\b/)
      }
      // `gap` ignores its sign and the bits above 64, as main did.
      assert.equal(await readAll(await open(op, file, { gap: -1n })), content)
      assert.equal(await readAll(await open(op, file, { gap: 1n << 64n })), content)
    })

    test(`${method} with chunk trusts contentLengthHint instead of stating the file`, async () => {
      assert.equal(await readAll(await open(op, file, { chunk: 4, contentLengthHint: 8n })), '01234567')
      const reader = await open(op, missing, { chunk: 4, contentLengthHint: 8n })
      await expect(readAll(reader)).rejects.toThrowError(/^NotFound \(permanent\) at read\b/)
    })

    test(`${method} rejects invalid values in main's order`, async () => {
      const invalid = {
        ifModifiedSince: 'not-a-date',
        ifUnmodifiedSince: 'not-a-date',
        contentLengthHint: -1n,
        concurrent: 1.5,
      }
      for (const [field, message] of [
        ['ifModifiedSince', 'ifModifiedSince must be an ISO 8601 timestamp'],
        ['ifUnmodifiedSince', 'ifUnmodifiedSince must be an ISO 8601 timestamp'],
        ['contentLengthHint', 'contentLengthHint must not be negative'],
        ['concurrent', 'concurrent must be an integer between 0 and 4294967295'],
      ]) {
        await expect(open(op, file, invalid)).rejects.toThrowError(message)
        delete invalid[field]
      }
      assert.deepEqual(invalid, {})
    })
  }
})
