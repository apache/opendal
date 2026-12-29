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
import { Readable, Writable } from 'node:stream'
import { finished, pipeline } from 'node:stream/promises'
import { onTestFinished, test } from 'vitest'
import { ErrorKind } from '../../index.mjs'
import { generateFixedBytes } from '../utils.mjs'

export function run(op) {
  describe('async tests', () => {
    test('async stat not exist files', async () => {
      const filename = `random_file_${randomUUID()}`

      await expect(op.stat(filename)).rejects.toMatchObject({
        kind: ErrorKind.NotFound,
        message: expect.stringContaining('NotFound'),
      })
    })

    test.runIf(op.capability().write && op.capability().stat)('stat exposes every metadata accessor', async () => {
      const filename = `random_file_${randomUUID()}`
      await op.write(filename, generateFixedBytes(16))

      const meta = await op.stat(filename)
      assert.isTrue(meta.isFile())
      assert.isFalse(meta.isDirectory())
      assert.isFalse(meta.isDeleted())
      assert.equal(meta.contentLength, 16n)
      for (const value of [meta.isCurrent(), meta.contentLanguage, meta.cacheControl, meta.version]) {
        assert.notStrictEqual(value, undefined)
      }

      await op.delete(filename)
    })

    test.runIf(op.capability().read && op.capability().write && op.capability().writeCanMulti)(
      'reader/writer stream pipeline',
      async () => {
        const filename = `random_file_${randomUUID()}`
        const buf = generateFixedBytes(5 * 1024 * 1024)
        const rs = Readable.from(buf, {
          highWaterMark: 5 * 1024 * 1024, // to buffer 5MB data to read
        })
        const w = await op.writer(filename)
        const ws = w.createWriteStream()
        await pipeline(rs, ws)

        await finished(ws)

        const t = await op.stat(filename)
        assert.equal(t.contentLength, buf.length)

        const content = await op.read(filename)
        assert.equal(Buffer.compare(content, buf), 0) // 0 means equal

        await op.delete(filename)
      },
    )

    test.runIf(op.capability().read && op.capability().write)('read stream', async () => {
      let c = generateFixedBytes(3 * 1024 * 1024)
      const filename = `random_file_${randomUUID()}`

      await op.write(filename, c)

      const r = await op.reader(filename)
      const rs = r.createReadStream()
      let chunks = []
      await pipeline(
        rs,
        new Writable({
          write(chunk, encoding, callback) {
            chunks.push(chunk)
            callback()
          },
        }),
      )

      await finished(rs)
      const buf = Buffer.concat(chunks)
      assert.equal(Buffer.compare(buf, c), 0)

      op.deleteSync(filename)
    })

    test.runIf(op.capability().read && op.capability().write)('write with behavior', async () => {
      const initial = Buffer.from('hello world')
      const filename = `random_file_${randomUUID()}`

      const capability = op.capability()
      if (capability.delete) {
        onTestFinished(() => op.delete(filename))
      }

      const options = {
        append: capability.writeCanAppend,
        chunk: 1024n * 1024n,
        contentType: 'text/plain',
        contentDisposition: 'attachment;filename=test.txt',
        cacheControl: 'public, max-age=31536000, immutable',
      }

      await op.write(filename, initial, options)
      expect(await op.read(filename)).toEqual(initial)

      if (capability.writeCanMulti) {
        const next = Buffer.from('second write')
        const writer = await op.writer(filename, options)
        await writer.write(next)
        await writer.close()
        const expected = options.append ? Buffer.concat([initial, next]) : next
        expect(await op.read(filename)).toEqual(expected)
      }
    })

    test.runIf(op.capability().list)('test check', async () => {
      await op.check()
    })
  })
}
