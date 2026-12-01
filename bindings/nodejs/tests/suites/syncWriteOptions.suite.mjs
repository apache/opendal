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

import { randomUUID } from 'node:crypto'
import { setTimeout } from 'node:timers/promises'
import { test, describe, expect, assert } from 'vitest'

import { EntryMode, Metadata } from '../../index.mjs'
import { CHECK_DIGESTS, CHECK_INPUT, generateBytes, generateFixedBytes } from '../utils.mjs'

/**
 * @param {import("../../index").Operator} op
 */
export function run(op, scheme) {
  const capability = op.capability()
  // Core checks named algorithms and multipart `'any'` writes on these schemes only.
  const s3Checksums = scheme === 's3' || scheme === 'seaweedfs'
  // The pinned MinIO fixture lacks CRC64NVME, which `'any'` selects.
  const minioWithoutCrc64nvme = scheme === 'minio' && process.env.OPENDAL_TEST_MINIO_WITHOUT_CRC64NVME === 'true'

  describe.runIf(capability.read && capability.write && capability.stat)('sync writeOptions test', () => {
    test.runIf(capability.writeCanMulti)('write with concurrent', () => {
      const size = 3 * 1024 * 1024
      const filename = `random_file_${randomUUID()}`
      const content = generateFixedBytes(size)

      op.writeSync(filename, content, {
        concurrent: 2,
        chunk: BigInt(1024 * 1024),
      })

      const bs = op.readSync(filename)
      assert.equal(Buffer.compare(bs, content), 0)

      op.deleteSync(filename)
    })

    test.runIf(capability.writeWithIfNotExists)('write with if not exists', () => {
      const size = 3 * 1024 * 1024
      const filename = `random_file_${randomUUID()}`
      const content = generateFixedBytes(size)

      const meta = op.writeSync(filename, content, {
        ifNotExists: true,
      })
      assert.instanceOf(meta, Metadata)

      expect(() => op.writeSync(filename, content, { ifNotExists: true })).toThrowError('ConditionNotMatch')

      op.deleteSync(filename)
    })

    test.runIf(capability.writeWithCacheControl)('write with cache control', () => {
      const filename = `random_file_${randomUUID()}`
      const content = generateBytes()

      const target_cache_control = 'no-cache, no-store, max-age=300'
      op.writeSync(filename, content, {
        cacheControl: target_cache_control,
      })

      const meta = op.statSync(filename)
      expect(meta.mode).toBe(EntryMode.FILE)
      expect(meta.cacheControl).toBe(target_cache_control)

      op.deleteSync(filename)
    })

    test.runIf(capability.writeWithContentType)('write with content type', () => {
      const filename = `random_file_${randomUUID()}`
      const content = generateBytes()

      const target_content_type = 'application/json'
      op.writeSync(filename, content, {
        contentType: target_content_type,
      })

      const meta = op.statSync(filename)
      expect(meta.mode).toBe(EntryMode.FILE)
      expect(meta.contentLength).toBe(BigInt(content.length))

      op.deleteSync(filename)
    })

    test.runIf(capability.writeWithContentDisposition)('write with content disposition', () => {
      const filename = `random_file_${randomUUID()}`
      const content = generateBytes()

      const target_content_disposition = 'attachment; filename="filename.jpg"'
      op.writeSync(filename, content, {
        contentDisposition: target_content_disposition,
      })

      const meta = op.statSync(filename)
      expect(meta.mode).toBe(EntryMode.FILE)
      expect(meta.contentDisposition).toBe(target_content_disposition)
      expect(meta.contentLength).toBe(BigInt(content.length))

      op.deleteSync(filename)
    })

    test.runIf(capability.writeWithContentEncoding)('write with content encoding', () => {
      const filename = `random_file_${randomUUID()}`
      const content = generateBytes()

      const target_content_encoding = 'gzip'
      op.writeSync(filename, content, {
        contentEncoding: target_content_encoding,
      })

      const meta = op.statSync(filename)
      expect(meta.mode).toBe(EntryMode.FILE)
      expect(meta.contentEncoding).toBe(target_content_encoding)

      op.deleteSync(filename)
    })

    test.runIf(capability.writeWithUserMetadata)('write with user metadata', () => {
      const filename = `random_file_${randomUUID()}`
      const content = generateBytes()

      const target_user_metadata = {
        location: 'everywhere',
      }
      op.writeSync(filename, content, {
        userMetadata: target_user_metadata,
      })

      const meta = op.statSync(filename)
      expect(meta.mode).toBe(EntryMode.FILE)
      expect(meta.userMetadata).toStrictEqual(target_user_metadata)

      op.deleteSync(filename)
    })

    test.runIf(capability.writeWithExpires)('write with expires', async () => {
      const filename = `random_file_${randomUUID()}`

      // `expires` is in seconds, so the file outlives 500 ms and expires
      // within a few seconds.
      op.writeSync(filename, generateBytes(), { expires: 3 })
      await setTimeout(500)
      expect(op.existsSync(filename)).toBe(true)
      await expect.poll(() => op.existsSync(filename), { timeout: 5000, interval: 100 }).toBe(false)
    })

    test.runIf(capability.writeWithIfMatch)('write with if match', () => {
      const filenameA = `random_file_${randomUUID()}`
      const filenameB = `random_file_${randomUUID()}`
      const contentA = generateBytes()
      const contentB = generateBytes()

      op.writeSync(filenameA, contentA)
      op.writeSync(filenameB, contentB)

      const metaA = op.statSync(filenameA)
      const etagA = metaA.etag
      const metaB = op.statSync(filenameB)
      const etagB = metaB.etag

      const meta = op.writeSync(filenameA, contentA, { ifMatch: etagA })
      assert.instanceOf(meta, Metadata)

      expect(() => op.writeSync(filenameA, contentA, { ifMatch: etagB })).toThrowError('ConditionNotMatch')

      op.deleteSync(filenameA)
      op.deleteSync(filenameB)
    })

    test.runIf(capability.writeWithIfNoneMatch)('write with if none match', () => {
      const filename = `random_file_${randomUUID()}`
      const content = generateBytes()

      op.writeSync(filename, content)
      const meta = op.statSync(filename)

      expect(() => op.writeSync(filename, content, { ifNoneMatch: meta.etag })).toThrowError('ConditionNotMatch')

      op.deleteSync(filename)
    })

    test.runIf(capability.writeCanAppend)('write with append', () => {
      const filename = `random_file_${randomUUID()}`
      const contentOne = generateBytes()
      const contentTwo = generateBytes()

      op.writeSync(filename, contentOne, { append: true })
      const meta = op.statSync(filename)

      expect(meta.contentLength).toBe(BigInt(contentOne.length))

      op.writeSync(filename, contentTwo, { append: true })

      const ds = op.readSync(filename)
      expect(contentOne.length + contentTwo.length).toBe(ds.length)
      expect(contentOne.length).toEqual(ds.subarray(0, contentOne.length).length)
      expect(contentTwo.length).toEqual(ds.subarray(contentOne.length).length)

      op.deleteSync(filename)
    })

    test.runIf(capability.writeCanAppend)('write with append returns metadata', () => {
      const filename = `random_file_${randomUUID()}`
      const contentOne = generateBytes()
      const contentTwo = generateBytes()

      op.writeSync(filename, contentOne, { append: true })
      const meta = op.writeSync(filename, contentTwo, { append: true })
      const statMeta = op.statSync(filename)
      expect(meta).toStrictEqual(statMeta)

      op.deleteSync(filename)
    })

    test.runIf(capability.writeWithIfVersionMatch && capability.writeWithIfVersionNotMatch)(
      'write with version conditions',
      () => {
        const filename = `random_file_${randomUUID()}`
        op.writeSync(filename, generateBytes())
        const stale = op.statSync(filename).version
        expect(stale).toBeTypeOf('string')
        op.writeSync(filename, generateBytes())
        const current = op.statSync(filename).version
        expect(current).toBeTypeOf('string')

        expect(() => op.writeSync(filename, generateBytes(), { ifVersionMatch: stale })).toThrowError(
          'ConditionNotMatch',
        )
        expect(() => op.writeSync(filename, generateBytes(), { ifVersionNotMatch: current })).toThrowError(
          'ConditionNotMatch',
        )
        op.writeSync(filename, generateBytes(), { ifVersionNotMatch: stale })
        const latest = op.statSync(filename).version
        const content = generateBytes()
        op.writeSync(filename, content, { ifVersionMatch: latest })
        assert.equal(Buffer.compare(op.readSync(filename), content), 0)

        op.deleteSync(filename)
      },
    )

    test.runIf(capability.writeWithIfMatch || capability.writeWithIfVersionMatch)('write with if not changed', () => {
      const filename = `random_file_${randomUUID()}`
      op.writeSync(filename, generateBytes())
      const stale = op.statSync(filename)
      op.writeSync(filename, generateBytes())
      const current = op.statSync(filename)

      expect(() => op.writeSync(filename, generateBytes(), { ifNotChanged: stale })).toThrowError('ConditionNotMatch')
      const content = generateBytes()
      op.writeSync(filename, content, { ifNotChanged: current })
      assert.equal(Buffer.compare(op.readSync(filename), content), 0)

      op.deleteSync(filename)
    })
  })

  describe.runIf(capability.read && capability.write && capability.writeWithChecksum)(
    'sync write checksum test',
    () => {
      const versions = (path) =>
        capability.listWithVersions
          ? op
              .listSync(path, { versions: true })
              .filter((entry) => entry.path() === path)
              .map((entry) => entry.metadata().version)
          : []
      const writeWithWriter = (path, content, options) => {
        const writer = op.writerSync(path, options)
        writer.write(content)
        writer.close()
      }

      test.runIf(s3Checksums)('write verifies an expected checksum before commit', () => {
        const path = `random_file_${randomUUID()}`
        let verified = 0
        for (const [algorithm, digest] of Object.entries(CHECK_DIGESTS)) {
          const checksum = { algorithm, value: Buffer.from(digest, 'hex') }
          let written
          try {
            written = op.writeSync(path, CHECK_INPUT, { checksum })
          } catch (error) {
            // The service does not verify this algorithm.
            expect(error.message).toMatch(/^Unsupported /)
            continue
          }
          verified++
          expect(written.checksum).toEqual(checksum)
          const before = versions(path)

          // A wrong digest fails before commit and keeps the stored file.
          const wrong = Buffer.from(digest, 'hex')
          wrong[0] ^= 0xff
          const options = { checksum: { algorithm, value: wrong } }
          expect(() => op.writeSync(path, 'tampered', options)).toThrowError(/^ChecksumMismatch /)
          expect(() => writeWithWriter(path, 'tampered', options)).toThrowError(/^ChecksumMismatch /)
          expect(op.readSync(path).toString()).toBe(CHECK_INPUT)
          expect(versions(path)).toEqual(before)
          if (written.version !== null) {
            expect(op.statSync(path).version).toBe(written.version)
          }
        }
        expect(verified).toBeGreaterThan(0)

        op.deleteSync(path)
      })

      test.runIf(s3Checksums)('write returns the digest of the named algorithm', () => {
        const path = `random_file_${randomUUID()}`
        let verified = 0
        for (const [algorithm, digest] of Object.entries(CHECK_DIGESTS)) {
          let written
          try {
            written = op.writeSync(path, CHECK_INPUT, { checksum: algorithm })
          } catch (error) {
            expect(error.message).toMatch(/^Unsupported /)
            continue
          }
          verified++
          expect(written.checksum).toEqual({ algorithm, value: Buffer.from(digest, 'hex') })
        }
        expect(verified).toBeGreaterThan(0)

        op.deleteSync(path)
      })

      test.runIf(!minioWithoutCrc64nvme)('write with any checksum', () => {
        const path = `random_file_${randomUUID()}`
        op.writeSync(path, CHECK_INPUT, { checksum: 'any' })
        expect(op.readSync(path).toString()).toBe(CHECK_INPUT)
        writeWithWriter(path, 'OpenDAL', { checksum: 'any' })
        expect(op.readSync(path).toString()).toBe('OpenDAL')

        op.deleteSync(path)
      })

      test.runIf(s3Checksums && capability.writeCanMulti)('write parts with any checksum', () => {
        const path = `random_file_${randomUUID()}`
        const part = capability.writeMultiMinSize ?? 5n * 1024n * 1024n
        const content = generateFixedBytes(Number(part) * 2 + 1)
        op.writeSync(path, content, { checksum: 'any', chunk: part })
        assert.equal(Buffer.compare(op.readSync(path), content), 0)

        op.deleteSync(path)
      })
    },
  )
}
