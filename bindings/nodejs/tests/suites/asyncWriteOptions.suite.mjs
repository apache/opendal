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

  describe.runIf(capability.read && capability.write && capability.stat)('async writeOptions test', () => {
    test.runIf(capability.writeCanMulti)('write with concurrent', async () => {
      const size = 3 * 1024 * 1024
      const filename = `random_file_${randomUUID()}`
      const content = generateFixedBytes(size)

      await op.write(filename, content, {
        concurrent: 2,
        chunk: BigInt(1024 * 1024),
      })

      const bs = await op.read(filename)
      assert.equal(Buffer.compare(bs, content), 0)

      await op.delete(filename)
    })

    test.runIf(capability.writeWithIfNotExists)('write with if not exists', async () => {
      const size = 3 * 1024 * 1024
      const filename = `random_file_${randomUUID()}`
      const content = generateFixedBytes(size)

      const meta = await op.write(filename, content, {
        ifNotExists: true,
      })
      assert.instanceOf(meta, Metadata)

      await expect(op.write(filename, content, { ifNotExists: true })).rejects.toThrowError('ConditionNotMatch')

      await op.delete(filename)
    })

    test.runIf(capability.writeWithCacheControl)('write with cache control', async () => {
      const filename = `random_file_${randomUUID()}`
      const content = generateBytes()

      const target_cache_control = 'no-cache, no-store, max-age=300'
      await op.write(filename, content, {
        cacheControl: target_cache_control,
      })

      const meta = await op.stat(filename)
      expect(meta.mode).toBe(EntryMode.FILE)
      expect(meta.cacheControl).toBe(target_cache_control)

      await op.delete(filename)
    })

    test.runIf(capability.writeWithContentType)('write with content type', async () => {
      const filename = `random_file_${randomUUID()}`
      const content = generateBytes()

      const target_content_type = 'application/json'
      await op.write(filename, content, {
        contentType: target_content_type,
      })

      const meta = await op.stat(filename)
      expect(meta.mode).toBe(EntryMode.FILE)
      expect(meta.contentLength).toBe(BigInt(content.length))

      await op.delete(filename)
    })

    test.runIf(capability.writeWithContentDisposition)('write with content disposition', async () => {
      const filename = `random_file_${randomUUID()}`
      const content = generateBytes()

      const target_content_disposition = 'attachment; filename="filename.jpg"'
      await op.write(filename, content, {
        contentDisposition: target_content_disposition,
      })

      const meta = await op.stat(filename)
      expect(meta.mode).toBe(EntryMode.FILE)
      expect(meta.contentDisposition).toBe(target_content_disposition)
      expect(meta.contentLength).toBe(BigInt(content.length))

      await op.delete(filename)
    })

    test.runIf(capability.writeWithContentEncoding)('write with content encoding', async () => {
      const filename = `random_file_${randomUUID()}`
      const content = generateBytes()

      const target_content_encoding = 'gzip'
      await op.write(filename, content, {
        contentEncoding: target_content_encoding,
      })

      const meta = await op.stat(filename)
      expect(meta.mode).toBe(EntryMode.FILE)
      expect(meta.contentEncoding).toBe(target_content_encoding)

      await op.delete(filename)
    })

    test.runIf(capability.writeWithUserMetadata)('write with user metadata', async () => {
      const filename = `random_file_${randomUUID()}`
      const content = generateBytes()

      const target_user_metadata = {
        location: 'everywhere',
      }
      await op.write(filename, content, {
        userMetadata: target_user_metadata,
      })

      const meta = await op.stat(filename)
      expect(meta.mode).toBe(EntryMode.FILE)
      expect(meta.userMetadata).toStrictEqual(target_user_metadata)

      await op.delete(filename)
    })

    test.runIf(capability.writeWithExpires)('write with expires', async () => {
      const filename = `random_file_${randomUUID()}`

      // `expires` is in seconds, so the file outlives 500 ms and expires
      // within a few seconds.
      await op.write(filename, generateBytes(), { expires: 3 })
      await setTimeout(500)
      expect(await op.exists(filename)).toBe(true)
      await expect.poll(() => op.exists(filename), { timeout: 5000, interval: 100 }).toBe(false)
    })

    test.runIf(capability.writeWithIfMatch)('write with if match', async () => {
      const filenameA = `random_file_${randomUUID()}`
      const filenameB = `random_file_${randomUUID()}`
      const contentA = generateBytes()
      const contentB = generateBytes()

      await op.write(filenameA, contentA)
      await op.write(filenameB, contentB)

      const metaA = await op.stat(filenameA)
      const etagA = metaA.etag
      const metaB = await op.stat(filenameB)
      const etagB = metaB.etag

      const meta = await op.write(filenameA, contentA, { ifMatch: etagA })
      assert.instanceOf(meta, Metadata)

      await expect(op.write(filenameA, contentA, { ifMatch: etagB })).rejects.toThrowError('ConditionNotMatch')

      await op.delete(filenameA)
      await op.delete(filenameB)
    })

    test.runIf(capability.writeWithIfNoneMatch)('write with if none match', async () => {
      const filename = `random_file_${randomUUID()}`
      const content = generateBytes()

      await op.write(filename, content)
      const meta = await op.stat(filename)

      await expect(op.write(filename, content, { ifNoneMatch: meta.etag })).rejects.toThrowError('ConditionNotMatch')

      await op.delete(filename)
    })

    test.runIf(capability.writeCanAppend)('write with append', async () => {
      const filename = `random_file_${randomUUID()}`
      const contentOne = generateBytes()
      const contentTwo = generateBytes()

      await op.write(filename, contentOne, { append: true })
      const meta = await op.stat(filename)

      expect(meta.contentLength).toBe(BigInt(contentOne.length))

      await op.write(filename, contentTwo, { append: true })

      const ds = await op.read(filename)
      expect(contentOne.length + contentTwo.length).toBe(ds.length)
      expect(contentOne.length).toEqual(ds.subarray(0, contentOne.length).length)
      expect(contentTwo.length).toEqual(ds.subarray(contentOne.length).length)

      await op.delete(filename)
    })

    test.runIf(capability.writeCanAppend)('write with append returns metadata', async () => {
      const filename = `random_file_${randomUUID()}`
      const contentOne = generateBytes()
      const contentTwo = generateBytes()

      await op.write(filename, contentOne, { append: true })
      const meta = await op.write(filename, contentTwo, { append: true })
      const statMeta = await op.stat(filename)
      expect(meta).toStrictEqual(statMeta)

      await op.delete(filename)
    })

    test.runIf(capability.writeWithIfVersionMatch && capability.writeWithIfVersionNotMatch)(
      'write with version conditions',
      async () => {
        const filename = `random_file_${randomUUID()}`
        await op.write(filename, generateBytes())
        const stale = (await op.stat(filename)).version
        expect(stale).toBeTypeOf('string')
        await op.write(filename, generateBytes())
        const current = (await op.stat(filename)).version
        expect(current).toBeTypeOf('string')

        await expect(op.write(filename, generateBytes(), { ifVersionMatch: stale })).rejects.toThrowError(
          'ConditionNotMatch',
        )
        await expect(op.write(filename, generateBytes(), { ifVersionNotMatch: current })).rejects.toThrowError(
          'ConditionNotMatch',
        )
        await op.write(filename, generateBytes(), { ifVersionNotMatch: stale })
        const latest = (await op.stat(filename)).version
        const content = generateBytes()
        await op.write(filename, content, { ifVersionMatch: latest })
        assert.equal(Buffer.compare(await op.read(filename), content), 0)

        await op.delete(filename)
      },
    )

    test.runIf(capability.writeWithIfMatch || capability.writeWithIfVersionMatch)(
      'write with if not changed',
      async () => {
        const filename = `random_file_${randomUUID()}`
        await op.write(filename, generateBytes())
        const stale = await op.stat(filename)
        await op.write(filename, generateBytes())
        const current = await op.stat(filename)

        await expect(op.write(filename, generateBytes(), { ifNotChanged: stale })).rejects.toThrowError(
          'ConditionNotMatch',
        )
        const content = generateBytes()
        await op.write(filename, content, { ifNotChanged: current })
        assert.equal(Buffer.compare(await op.read(filename), content), 0)

        await op.delete(filename)
      },
    )
  })

  describe.runIf(capability.read && capability.write && capability.writeWithChecksum)(
    'async write checksum test',
    () => {
      const versions = async (path) =>
        capability.listWithVersions
          ? (await op.list(path, { versions: true }))
              .filter((entry) => entry.path() === path)
              .map((entry) => entry.metadata().version)
          : []
      const writeWithWriter = async (path, content, options) => {
        const writer = await op.writer(path, options)
        await writer.write(content)
        await writer.close()
      }

      test.runIf(s3Checksums)('write verifies an expected checksum before commit', async () => {
        const path = `random_file_${randomUUID()}`
        let verified = 0
        for (const [algorithm, digest] of Object.entries(CHECK_DIGESTS)) {
          const checksum = { algorithm, value: Buffer.from(digest, 'hex') }
          let written
          try {
            written = await op.write(path, CHECK_INPUT, { checksum })
          } catch (error) {
            // The service does not verify this algorithm.
            expect(error.message).toMatch(/^Unsupported /)
            continue
          }
          verified++
          expect(written.checksum).toEqual(checksum)
          const before = await versions(path)

          // A wrong digest fails before commit and keeps the stored file.
          const wrong = Buffer.from(digest, 'hex')
          wrong[0] ^= 0xff
          const options = { checksum: { algorithm, value: wrong } }
          await expect(op.write(path, 'tampered', options)).rejects.toThrowError(/^ChecksumMismatch /)
          await expect(writeWithWriter(path, 'tampered', options)).rejects.toThrowError(/^ChecksumMismatch /)
          expect((await op.read(path)).toString()).toBe(CHECK_INPUT)
          expect(await versions(path)).toEqual(before)
          if (written.version !== null) {
            expect((await op.stat(path)).version).toBe(written.version)
          }
        }
        expect(verified).toBeGreaterThan(0)

        await op.delete(path)
      })

      test.runIf(s3Checksums)('write returns the digest of the named algorithm', async () => {
        const path = `random_file_${randomUUID()}`
        let verified = 0
        for (const [algorithm, digest] of Object.entries(CHECK_DIGESTS)) {
          let written
          try {
            written = await op.write(path, CHECK_INPUT, { checksum: algorithm })
          } catch (error) {
            expect(error.message).toMatch(/^Unsupported /)
            continue
          }
          verified++
          expect(written.checksum).toEqual({ algorithm, value: Buffer.from(digest, 'hex') })
        }
        expect(verified).toBeGreaterThan(0)

        await op.delete(path)
      })

      test.runIf(!minioWithoutCrc64nvme)('write with any checksum', async () => {
        const path = `random_file_${randomUUID()}`
        await op.write(path, CHECK_INPUT, { checksum: 'any' })
        expect((await op.read(path)).toString()).toBe(CHECK_INPUT)
        await writeWithWriter(path, 'OpenDAL', { checksum: 'any' })
        expect((await op.read(path)).toString()).toBe('OpenDAL')

        await op.delete(path)
      })

      test.runIf(s3Checksums && capability.writeCanMulti)('write parts with any checksum', async () => {
        const path = `random_file_${randomUUID()}`
        const part = capability.writeMultiMinSize ?? 5n * 1024n * 1024n
        const content = generateFixedBytes(Number(part) * 2 + 1)
        await op.write(path, content, { checksum: 'any', chunk: part })
        assert.equal(Buffer.compare(await op.read(path), content), 0)

        await op.delete(path)
      })
    },
  )
}
