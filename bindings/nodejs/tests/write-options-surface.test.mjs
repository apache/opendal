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
import { CHECK_DIGESTS } from './utils.mjs'

const content = '0123456789abcdef'

// `WriteOptions` and the write methods as `generated.d.ts` declares them.
// Callers pass these options as object literals or implement the interface
// structurally, so each member must stay with its type and stay optional, and
// a new member must be added here on purpose.
//
// Each member comes with a value of its type and the core option it sets.
// When core checks a capability for that option, the capability is listed
// too, and a service without it must reject the write naming the core
// option. Otherwise the write must store the content.
const FROZEN_MEMBERS = [
  ['append?: boolean', true, 'append', 'writeCanAppend'],
  ['chunk?: bigint', 3n, 'chunk', null],
  ['contentType?: string', 'text/plain', 'content_type', null],
  ['contentDisposition?: string', 'attachment', 'content_disposition', null],
  ['cacheControl?: string', 'no-store', 'cache_control', null],
  ['contentEncoding?: string', 'identity', 'content_encoding', null],
  ['userMetadata?: Record<string, string>', { key: 'value' }, 'user_metadata', null],
  ['ifMatch?: string', '"etag"', 'if_match', 'writeWithIfMatch'],
  ['ifNoneMatch?: string', '"etag"', 'if_none_match', 'writeWithIfNoneMatch'],
  ['ifNotExists?: boolean', true, 'if_not_exists', 'writeWithIfNotExists'],
  ['concurrent?: number', 4, 'concurrent', null],
  ['contentLanguage?: string', 'fr-CA, en', 'content_language', null],
  ['expires?: number', 60, 'expires', 'writeWithExpires'],
  ['ifVersionMatch?: string', '7', 'if_version_match', 'writeWithIfVersionMatch'],
  ['ifVersionNotMatch?: string', '7', 'if_version_not_match', 'writeWithIfVersionNotMatch'],
  // Core derives a condition from `ifNotChanged`; its own test below covers it.
  ['ifNotChanged?: Metadata', null, 'if_not_changed', null],
  ["checksum?: 'any' | Checksum['algorithm'] | Checksum", 'any', 'checksum', 'writeWithChecksum'],
]

// The checksum algorithm names that Python's `ChecksumAlgorithm` accepts.
const CHECKSUM_ALGORITHMS = Object.keys(CHECK_DIGESTS)

const FROZEN_SIGNATURES = [
  'write(path: string, content: Buffer | string, options?: WriteOptions | undefined | null): Promise<Metadata>',
  'writeSync(path: string, content: Buffer | string, options?: WriteOptions | undefined | null): Metadata',
  'writer(path: string, options?: WriteOptions | undefined | null): Promise<Writer>',
  'writerSync(path: string, options?: WriteOptions | undefined | null): BlockingWriter',
]

// Each entry point writes `data` in one call and, for a writer, closes it.
const WRITERS = [
  ['write', async (op, path, data, options) => op.write(path, data, options)],
  ['writeSync', async (op, path, data, options) => op.writeSync(path, data, options)],
  [
    'writer',
    async (op, path, data, options) => {
      const writer = await op.writer(path, options)
      await writer.write(data)
      await writer.close()
    },
  ],
  [
    'writerSync',
    async (op, path, data, options) => {
      const writer = op.writerSync(path, options)
      writer.write(data)
      writer.close()
    },
  ],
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

describe('WriteOptions keeps its historical surface', () => {
  const op = new Operator('memory')
  let n = 0
  const fresh = () => `write-options-surface-${++n}`

  test('declares exactly the frozen members', () => {
    assert.sameMembers(
      declared('interface', 'WriteOptions'),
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

    for (const [method, write] of WRITERS) {
      test(`${method} with ${member}`, async () => {
        const path = fresh()
        if (capability === null || op.capability()[capability]) {
          // The write accepts a value of the declared type.
          await write(op, path, content, options)
          assert.equal((await op.read(path)).toString(), content)
        } else {
          // The option reaches core as `coreOption`, which this service does
          // not support.
          const unsupported = new RegExp(
            `^Unsupported \\(permanent\\) at write\\b.* with the arguments ${coreOption}\\.`,
          )
          await expect(write(op, path, content, options)).rejects.toThrowError(unsupported)
          await expect(op.read(path)).rejects.toThrowError(/^NotFound /)
        }
      })
    }
  }

  for (const [method, write] of WRITERS) {
    test(`${method} stores the metadata options under their core names`, async () => {
      const path = fresh()
      const userMetadata = { MixedCase: 'v1', lower: 'v2' }
      await write(op, path, content, {
        contentType: 'text/x-probe',
        contentDisposition: 'attachment; filename="probe.txt"',
        cacheControl: 'max-age=60',
        contentEncoding: 'identity',
        contentLanguage: 'fr-CA, en',
        userMetadata,
      })
      // `stat` and `statSync` return what the write stored.
      for (const metadata of [await op.stat(path), op.statSync(path)]) {
        assert.equal(metadata.contentType, 'text/x-probe')
        assert.equal(metadata.contentDisposition, 'attachment; filename="probe.txt"')
        assert.equal(metadata.cacheControl, 'max-age=60')
        assert.equal(metadata.contentEncoding, 'identity')
        assert.equal(metadata.contentLanguage, 'fr-CA, en')
        assert.deepEqual(metadata.userMetadata, userMetadata)
      }
    })

    test(`${method} converts ifNotExists, chunk, and concurrent as main did`, async () => {
      // `ifNotExists` reaches core: it keeps an existing file, and an omitted
      // or `false` value overwrites it.
      const path = fresh()
      await op.write(path, 'old')
      await expect(write(op, path, content, { ifNotExists: true })).rejects.toThrowError(
        /^ConditionNotMatch \(permanent\) at write\b/,
      )
      assert.equal((await op.read(path)).toString(), 'old')
      await write(op, path, content, { ifNotExists: false, append: false })
      assert.equal((await op.read(path)).toString(), content)
      // `chunk` ignores its sign and the bits above 64, and a zero `chunk` or
      // `concurrent` writes as if it were omitted. Which `chunk` and
      // `concurrent` reach core is not observable on memory; the generator
      // test `test_write_options_conversion` pins their conversion.
      for (const options of [
        { chunk: 0n, concurrent: 0 },
        { chunk: -1n },
        { chunk: 1n << 64n },
        { chunk: 4n, concurrent: 2 },
      ]) {
        const path = fresh()
        await write(op, path, content, options)
        assert.equal((await op.read(path)).toString(), content)
      }
    })

    test(`${method} rejects an invalid concurrent as main did`, async () => {
      for (const concurrent of [1.5, -1, 2 ** 32]) {
        await expect(write(op, fresh(), content, { concurrent })).rejects.toThrowError(
          'concurrent must be an integer between 0 and 4294967295',
        )
      }
    })

    test(`${method} passes ifNotChanged to core`, async () => {
      const path = fresh()
      const metadata = await op.write(path, 'old')
      // Memory metadata has neither a version nor an ETag, so core cannot
      // derive a condition from it.
      await expect(write(op, path, content, { ifNotChanged: metadata })).rejects.toThrowError(
        /^ConfigInvalid \(permanent\) at write\b.* if_not_changed requires a version or a non-weak ETag/,
      )
      // A value that is not a `Metadata` fails before core sees it.
      await expect(write(op, path, content, { ifNotChanged: { etag: '"etag"' } })).rejects.toThrowError(
        'Failed to recover `Metadata` type',
      )
      assert.equal((await op.read(path)).toString(), 'old')
    })

    test(`${method} rejects an invalid expires as presign does`, async () => {
      for (const expires of [0, 1.5, -1, 2 ** 32]) {
        await expect(write(op, fresh(), content, { expires })).rejects.toThrowError(
          'expires must be an integer between 1 and 4294967295',
        )
      }
    })
  }

  test('declares Checksum with the checksum algorithm names', () => {
    assert.sameMembers(declared('interface', 'Checksum'), [
      `algorithm: ${CHECKSUM_ALGORITHMS.map((name) => `'${name}'`).join(' | ')}`,
      'value: Buffer',
    ])
  })

  for (const [method, write] of WRITERS) {
    test(`${method} passes each checksum form to core`, async () => {
      // Memory has no `writeWithChecksum`, so a form that converts fails in
      // core, which names the option.
      const unsupported = /^Unsupported \(permanent\) at write\b.* with the arguments checksum\./
      for (const checksum of [
        'any',
        ...CHECKSUM_ALGORITHMS,
        ...CHECKSUM_ALGORITHMS.map((algorithm) => ({ algorithm, value: Buffer.from(CHECK_DIGESTS[algorithm], 'hex') })),
      ]) {
        const path = fresh()
        await expect(write(op, path, content, { checksum }), JSON.stringify(checksum)).rejects.toThrowError(unsupported)
        await expect(op.read(path)).rejects.toThrowError(/^NotFound /)
      }
    })

    test(`${method} rejects an expected digest of the wrong length`, async () => {
      const path = fresh()
      await expect(
        write(op, path, content, {
          checksum: { algorithm: 'crc64nvme', value: Buffer.from(CHECK_DIGESTS.crc32c, 'hex') },
        }),
      ).rejects.toThrowError(/^ConfigInvalid \(permanent\) at write\b/)
      await expect(op.read(path)).rejects.toThrowError(/^NotFound /)
    })

    test(`${method} rejects an unknown checksum`, async () => {
      // Core `WriteChecksum::Fast` is not exposed.
      for (const checksum of ['fast', 'CRC32C', 'crc32']) {
        await expect(write(op, fresh(), content, { checksum })).rejects.toThrowError(
          "checksum must be one of 'any', 'crc32c', 'crc64nvme', 'crc64ecma', 'md5', 'sha1', 'sha256'",
        )
      }
      for (const algorithm of ['any', 'fast', 'crc32']) {
        await expect(
          write(op, fresh(), content, { checksum: { algorithm, value: Buffer.from([1, 2, 3, 4]) } }),
        ).rejects.toThrowError(
          "checksum.algorithm must be one of 'crc32c', 'crc64nvme', 'crc64ecma', 'md5', 'sha1', 'sha256'",
        )
      }
      for (const checksum of [4, { algorithm: 'crc32c' }, { algorithm: 'crc32c', value: 'e3069283' }]) {
        await expect(write(op, fresh(), content, { checksum })).rejects.toThrowError(
          'Value is none of these types `String`, `Checksum`,  on WriteOptions.checksum',
        )
      }
    })
  }

  test('writer and writerSync check options without accessing storage', async () => {
    // An unsupported condition fails when the writer is created.
    const unsupported = /^Unsupported \(permanent\) at write\b.* with the arguments if_match\./
    await expect(op.writer(fresh(), { ifMatch: '"etag"' })).rejects.toThrowError(unsupported)
    expect(() => op.writerSync(fresh(), { ifMatch: '"etag"' })).toThrowError(unsupported)

    // A false condition surfaces from the returned writer. Memory reports it
    // when closing.
    const path = fresh()
    await op.write(path, 'old')
    const writer = await op.writer(path, { ifNotExists: true })
    await writer.write(content)
    await expect(writer.close()).rejects.toThrowError(/^ConditionNotMatch \(permanent\) at write\b/)
    const blockingWriter = op.writerSync(path, { ifNotExists: true })
    blockingWriter.write(content)
    expect(() => blockingWriter.close()).toThrowError(/^ConditionNotMatch \(permanent\) at write\b/)
    assert.equal((await op.read(path)).toString(), 'old')
  })
})
