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

import { once } from 'node:events'
import { finished } from 'node:stream/promises'
import { test } from 'vitest'
import { Operator } from '../index.mjs'

describe('sync I/O', () => {
  test('a blocking read error destroys the stream', async () => {
    const memory = new Operator('memory')
    const reader = memory.readerSync('missing')
    const originalRead = reader.read.bind(reader)
    let readCalls = 0
    reader.read = (buf) => {
      readCalls += 1
      return originalRead(buf)
    }

    const stream = reader.createReadStream()
    let closed = false
    stream.on('close', () => {
      closed = true
    })

    const ended = finished(stream)
    stream.resume()
    await expect(ended).rejects.toThrow('NotFound')
    expect(stream.destroyed).toBe(true)
    expect(stream.errored?.message).toContain('NotFound')
    expect(closed).toBe(true)
    expect(stream.reader).toBeNull()
    expect(stream.read()).toBeNull()
    expect(readCalls).toBe(1)
  })

  test('blocking write stream respects string encodings with decodeStrings: false', async () => {
    const memory = new Operator('memory')
    const ws = memory.writerSync('encoded.bin').createWriteStream({ decodeStrings: false })
    ws.write('68656c6c6f', 'hex')
    ws.write('aGVsbG8=', 'base64')
    ws.write('hi', 'utf16le')
    ws.write('\xff', 'latin1')
    ws.write('utf8', 'utf8')
    ws.write(Buffer.from('!'))
    ws.end(new Uint8Array([63]))

    await finished(ws)

    const expected = Buffer.concat([
      Buffer.from('hello'),
      Buffer.from('hello'),
      Buffer.from('hi', 'utf16le'),
      Buffer.from([0xff]),
      Buffer.from('utf8'),
      Buffer.from('!?'),
    ])
    expect(memory.readSync('encoded.bin')).toEqual(expected)
  })

  test('blocking write stream destroy releases writer without closing', async () => {
    const memory = new Operator('memory')
    const writer = memory.writerSync('aborted.bin')
    let closeCalled = false
    const originalClose = writer.close.bind(writer)
    writer.close = () => {
      closeCalled = true
      return originalClose()
    }

    const ws = writer.createWriteStream()
    const closed = once(ws, 'close')
    ws.destroy()
    await closed

    expect(ws.destroyed).toBe(true)
    expect(closeCalled).toBe(false)
    expect(memory.existsSync('aborted.bin')).toBe(false)
  })

  test('blocking write stream aborts the writer after a failed close', async () => {
    const memory = new Operator('memory')
    memory.writeSync('existing.bin', 'old')
    const writer = memory.writerSync('existing.bin', { ifNotExists: true })
    const ws = writer.createWriteStream()
    ws.end('new')
    await expect(finished(ws)).rejects.toThrow(/^ConditionNotMatch\b/)

    expect(() => writer.write('again')).toThrow(/^Unexpected\b.*\bafter abort has started\b/)
    expect(memory.readSync('existing.bin').toString()).toBe('old')
  })

  test('blocking writer abort releases an unfinished write', () => {
    const memory = new Operator('memory')
    const writer = memory.writerSync('aborted-direct.bin')
    writer.write('hello')
    writer.abort()
    expect(memory.existsSync('aborted-direct.bin')).toBe(false)
    expect(() => writer.close()).toThrow(/^Unexpected\b.*\bafter abort has started\b/)

    // A failed close leaves the writer to abort.
    memory.writeSync('existing-direct.bin', 'old')
    const failed = memory.writerSync('existing-direct.bin', { ifNotExists: true })
    failed.write('new')
    expect(() => failed.close()).toThrow(/^ConditionNotMatch\b/)
    failed.abort()
    expect(() => failed.write('again')).toThrow(/^Unexpected\b.*\bafter abort has started\b/)
    expect(memory.readSync('existing-direct.bin').toString()).toBe('old')
  })
})
