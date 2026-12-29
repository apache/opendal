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
import { Readable } from 'node:stream'
import { finished, pipeline } from 'node:stream/promises'
import { test } from 'vitest'
import { generateFixedBytes } from '../utils.mjs'

export function run(op) {
  describe('sync tests', () => {
    test('sync stat not exist files', () => {
      const filename = `random_file_${randomUUID()}`

      assert.throws(() => op.statSync(filename), /NotFound/)
    })

    test.runIf(op.capability().read && op.capability().write && op.capability().writeCanMulti)(
      'blocking reader/writer stream pipeline',
      async () => {
        const filename = `random_file_${randomUUID()}`
        const buf = generateFixedBytes(5 * 1024 * 1024)
        const rs = Readable.from(buf, {
          highWaterMark: 5 * 1024 * 1024, // to buffer 5MB data to read
        })
        const w = op.writerSync(filename)
        const ws = w.createWriteStream()
        await pipeline(rs, ws)
        await finished(ws)

        const t = op.statSync(filename)
        assert.equal(t.contentLength, BigInt(buf.length))

        const content = op.readSync(filename)
        assert.equal(Buffer.compare(content, buf), 0) // 0 means equal

        op.deleteSync(filename)
      },
    )

    test.runIf(op.capability().read && op.capability().write)('blocking write with behavior', ({ onTestFinished }) => {
      const initial = Buffer.from('hello world')
      const filename = `random_file_${randomUUID()}`

      const capability = op.capability()
      if (capability.delete) {
        onTestFinished(() => op.deleteSync(filename))
      }

      const options = {
        append: capability.writeCanAppend,
        chunk: 1024n * 1024n,
        contentType: 'text/plain',
        contentDisposition: 'attachment;filename=test.txt',
        cacheControl: 'public, max-age=31536000, immutable',
      }

      op.writeSync(filename, initial, options)
      expect(op.readSync(filename)).toEqual(initial)

      if (capability.writeCanMulti) {
        const next = Buffer.from('second write')
        const writer = op.writerSync(filename, options)
        writer.write(next)
        writer.close()
        const expected = options.append ? Buffer.concat([initial, next]) : next
        expect(op.readSync(filename)).toEqual(expected)
      }
    })

    test.runIf(op.capability().list)('blocking check', () => {
      op.checkSync()
    })
  })

  const capability = op.capability()
  describe.runIf(capability.read && capability.write && capability.delete)('blocking read streams', () => {
    for (const [name, size, highWaterMark] of [
      ['read with a positive high water mark', 3 * 1024 * 1024, 64 * 1024],
      ['read with a zero high water mark', 11, 0],
      ['read an empty object with a zero high water mark', 0, 0],
    ]) {
      test.runIf(size > 0 || capability.writeCanEmpty)(name, async ({ onTestFinished }) => {
        const content = Buffer.alloc(size, 'hello world')
        const filename = `random_file_${randomUUID()}`
        await op.write(filename, content)
        onTestFinished(() => op.deleteSync(filename))

        const stream = op.readerSync(filename).createReadStream({ highWaterMark })
        const chunks = []
        for await (const chunk of stream) {
          chunks.push(chunk)
        }

        const output = Buffer.concat(chunks)
        expect(output.length).toBe(content.length)
        expect(output.equals(content)).toBe(true)
        expect(stream.readableEnded).toBe(true)
      })
    }
  })
}
