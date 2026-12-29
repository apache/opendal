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
import { assert, describe, expect, test } from 'vitest'
import { runChecksum } from '../suites/writeOptions.suite.mjs'
import { CHECK_DIGESTS, CHECK_INPUT, generateFixedBytes, setupValue } from '../utils.mjs'

export function run(capability, adapter, provider) {
  const { mode, bind, expectError } = adapter
  const minio = provider === 'minio'
  // The pinned MinIO fixture lacks CRC64NVME, which 'any' selects.
  describe.skipIf(minio && setupValue('OPENDAL_TEST_MINIO_WITHOUT_CRC64NVME') === 'true')(
    `${mode} S3 default checksum`,
    () => {
      runChecksum(capability, adapter)
    },
  )

  const del = bind('delete')
  const list = bind('list')
  const read = bind('read')
  const stat = bind('stat')
  const write = bind('write')
  const openWriter = bind('writer')
  describe.runIf(capability.read && capability.write && capability.writeWithChecksum)(`${mode} S3 checksums`, () => {
    const versions = async (path) =>
      capability.listWithVersions
        ? (await list(path, { versions: true }))
            .filter((entry) => entry.path() === path)
            .map((entry) => entry.metadata().version)
        : []
    const writeWithWriter =
      mode === 'sync'
        ? (path, content, options) => {
            const writer = openWriter(path, options)
            writer.write(content)
            writer.close()
          }
        : async (path, content, options) => {
            const writer = await openWriter(path, options)
            await writer.write(content)
            await writer.close()
          }

    test.runIf(!minio)('write verifies an expected checksum before commit', async () => {
      const path = `random_file_${randomUUID()}`
      let verified = 0
      for (const [algorithm, digest] of Object.entries(CHECK_DIGESTS)) {
        const checksum = { algorithm, value: Buffer.from(digest, 'hex') }
        let written
        try {
          written = await write(path, CHECK_INPUT, { checksum })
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
        await expectError(() => write(path, 'tampered', options)).toThrowError(/^ChecksumMismatch /)
        await expectError(() => writeWithWriter(path, 'tampered', options)).toThrowError(/^ChecksumMismatch /)
        expect((await read(path)).toString()).toBe(CHECK_INPUT)
        expect(await versions(path)).toEqual(before)
        if (written.version !== null) {
          expect((await stat(path)).version).toBe(written.version)
        }
      }
      expect(verified).toBeGreaterThan(0)

      await del(path)
    })

    test.runIf(!minio)('write returns the digest of the named algorithm', async () => {
      const path = `random_file_${randomUUID()}`
      let verified = 0
      for (const [algorithm, digest] of Object.entries(CHECK_DIGESTS)) {
        let written
        try {
          written = await write(path, CHECK_INPUT, { checksum: algorithm })
        } catch (error) {
          expect(error.message).toMatch(/^Unsupported /)
          continue
        }
        verified++
        expect(written.checksum).toEqual({ algorithm, value: Buffer.from(digest, 'hex') })
      }
      expect(verified).toBeGreaterThan(0)

      await del(path)
    })

    test.runIf(!minio && capability.writeCanMulti)('write parts with any checksum', async () => {
      const path = `random_file_${randomUUID()}`
      const part = capability.writeMultiMinSize ?? 5n * 1024n * 1024n
      const content = generateFixedBytes(Number(part) * 2 + 1)
      await write(path, content, { checksum: 'any', chunk: part })
      assert.equal(Buffer.compare(await read(path), content), 0)

      await del(path)
    })
  })
}
