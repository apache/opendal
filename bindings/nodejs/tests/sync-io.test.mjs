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
import { mkdtemp, readdir, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { Readable } from 'node:stream'
import { finished, pipeline } from 'node:stream/promises'
import { test, vi } from 'vitest'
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
    expect(() => originalClose()).toThrow(/^Unexpected\b.*\bafter abort has started\b/)
  })

  test('blocking write stream aborts staged fs writes on destroy, pipeline error, and write failure', async ({
    onTestFinished,
  }) => {
    const root = await mkdtemp(join(tmpdir(), 'opendal-blocking-ws-'))
    onTestFinished(() => rm(root, { recursive: true, force: true }))
    const stage = join(root, 'stage')
    const op = new Operator('fs', { root, atomic_write_dir: stage })

    // Explicit destroy after a partial write removes the staged file and aborts the writer.
    {
      const writer = op.writerSync('destroy.bin')
      const ws = writer.createWriteStream()
      ws.write('partial')
      expect((await readdir(stage)).length).toBe(1)

      const closed = once(ws, 'close')
      ws.destroy()
      await closed

      expect(await readdir(stage)).toEqual([])
      expect(op.existsSync('destroy.bin')).toBe(false)
      expect(() => writer.close()).toThrow(/^Unexpected\b.*\bafter abort has started\b/)
    }

    // Upstream pipeline failure after a partial write aborts the writer and preserves the upstream error.
    {
      const writer = op.writerSync('pipeline.bin')
      const ws = writer.createWriteStream()
      const upstreamError = new Error('upstream boom')
      const source = Readable.from(
        (async function* () {
          yield Buffer.from('partial')
          throw upstreamError
        })(),
      )

      await expect(pipeline(source, ws)).rejects.toBe(upstreamError)
      expect(await readdir(stage)).toEqual([])
      expect(op.existsSync('pipeline.bin')).toBe(false)
      expect(() => writer.write('more')).toThrow(/^Unexpected\b.*\bafter abort has started\b/)
    }

    // A write failure after a partial write aborts the writer and preserves the write error.
    {
      const writer = op.writerSync('write-fail.bin')
      const originalWrite = writer.write.bind(writer)
      const writeError = new Error('write boom')
      let calls = 0
      writer.write = (chunk) => {
        calls += 1
        if (calls === 2) throw writeError
        return originalWrite(chunk)
      }

      const ws = writer.createWriteStream()
      const done = finished(ws)
      ws.write('first')
      ws.write('second')
      await expect(done).rejects.toBe(writeError)
      expect(await readdir(stage)).toEqual([])
      expect(op.existsSync('write-fail.bin')).toBe(false)
      expect(() => writer.close()).toThrow(/^Unexpected\b.*\bafter abort has started\b/)
    }
  })

  test.for(['before construction', 'after construction', 'cleanup failure', 'normal finish'])(
    'blocking write stream handles a signal with staged fs data (%s)',
    async (scenario, { onTestFinished }) => {
      const root = await mkdtemp(join(tmpdir(), 'opendal-blocking-ws-'))
      onTestFinished(() => rm(root, { recursive: true, force: true }))
      const stage = join(root, 'stage')
      const op = new Operator('fs', { root, atomic_write_dir: stage })
      op.writeSync('file', 'original')
      const writer = op.writerSync('file')
      writer.write('prefix')
      expect(await readdir(stage)).toHaveLength(1)

      const abort = writer.abort.bind(writer)
      writer.abort = vi.fn(abort)
      if (scenario === 'cleanup failure') {
        writer.abort.mockImplementation(() => {
          throw new Error('cleanup failed')
        })
      }

      const controller = new AbortController()
      const reason = new Error('cancelled')
      if (scenario === 'before construction' || scenario === 'cleanup failure') controller.abort(reason)
      const ws = writer.createWriteStream({ signal: controller.signal })
      if (scenario === 'after construction') controller.abort(reason)

      if (scenario === 'normal finish') {
        const done = finished(ws)
        ws.end('suffix')
        await done
        expect(writer.abort).not.toHaveBeenCalled()
        expect(await readdir(stage)).toEqual([])
        expect(op.readSync('file')).toEqual(Buffer.from('prefixsuffix'))
        return
      }

      const error = ws.errored
      const emitted = vi.fn()
      ws.on('error', emitted)
      const closed = new Promise((resolve) => ws.once('close', resolve))
      expect(ws.destroyed).toBe(true)
      expect(writer.abort).toHaveBeenCalledOnce()
      await closed
      expect(emitted.mock.calls[0][0]).toBe(error)
      expect(error.code).toBe('ABORT_ERR')
      expect(error.cause).toBe(reason)
      expect(writer.abort).toHaveBeenCalledOnce()
      expect(op.readSync('file')).toEqual(Buffer.from('original'))
      if (scenario === 'cleanup failure') {
        expect(await readdir(stage)).toHaveLength(1)
        abort()
      } else {
        expect(await readdir(stage)).toEqual([])
        expect(() => writer.write('more')).toThrow(/^Unexpected\b.*\bafter abort has started\b/)
        expect(() => writer.close()).toThrow(/^Unexpected\b.*\bafter abort has started\b/)
      }
    },
  )

  test('blocking write stream preserves lifecycle and abort invariants across state combinations', async () => {
    const memory = new Operator('memory')
    let index = 0

    for (const autoDestroy of [true, false]) {
      for (const writeCount of [0, 1, 2]) {
        for (const endMode of ['end', 'destroy', 'destroyWithError']) {
          for (const failAt of ['none', 'write', 'close']) {
            for (const failAbort of [false, true]) {
              if (failAt === 'write' && writeCount === 0) continue
              if (failAt === 'close' && endMode !== 'end') continue

              index += 1
              const path = `prop_${index}.bin`
              const writer = memory.writerSync(path)
              const originalWrite = writer.write.bind(writer)
              const originalClose = writer.close.bind(writer)
              const originalAbort = writer.abort.bind(writer)

              const writeError = new Error(`write-error-${index}`)
              const closeError = new Error(`close-error-${index}`)
              const abortError = new Error(`abort-error-${index}`)
              const destroyError = new Error(`destroy-error-${index}`)

              let writeCalls = 0
              let committed = false
              let abortCalls = 0

              writer.write = (chunk) => {
                writeCalls += 1
                if (failAt === 'write' && writeCalls === writeCount) throw writeError
                return originalWrite(chunk)
              }
              writer.close = () => {
                if (failAt === 'close') throw closeError
                const meta = originalClose()
                committed = true
                return meta
              }
              writer.abort = () => {
                abortCalls += 1
                if (failAbort) {
                  // Still exercise the real writer abort so subsequent operations fail.
                  originalAbort()
                  throw abortError
                }
                return originalAbort()
              }

              const ws = writer.createWriteStream({ autoDestroy })
              const done = finished(ws).then(
                () => ({ ok: true }),
                (error) => ({ ok: false, error }),
              )

              for (let i = 0; i < writeCount; i += 1) {
                ws.write(`c${i}`)
              }

              if (endMode === 'end' && failAt !== 'write') {
                ws.end()
              } else if (endMode === 'destroyWithError') {
                if (!ws.destroyed) ws.destroy(destroyError)
              } else if (!ws.destroyed) {
                ws.destroy()
              }

              if (!autoDestroy && !ws.destroyed) {
                expect(abortCalls).toBe(0)
                if (endMode === 'end' && failAt === 'none') {
                  await expect(done).resolves.toEqual({ ok: true })
                  ws.destroy()
                } else {
                  ws.destroy()
                }
              }

              const outcome = await done
              if (!ws.closed) {
                await once(ws, 'close')
              }

              expect(abortCalls).toBe(committed ? 0 : 1)
              expect(memory.existsSync(path)).toBe(committed)

              let expectedError = null
              if (endMode === 'destroyWithError') expectedError = destroyError
              else if (failAt === 'write') expectedError = writeError
              else if (failAt === 'close') expectedError = closeError
              else if (!committed && failAbort) expectedError = abortError

              if (expectedError) {
                expect(outcome.ok).toBe(false)
                expect(outcome.error).toBe(expectedError)
              } else if (!committed && endMode === 'destroy') {
                expect(outcome.ok).toBe(false)
                expect(outcome.error?.code).toBe('ERR_STREAM_PREMATURE_CLOSE')
              } else {
                expect(outcome.ok).toBe(true)
              }

              if (!committed) {
                expect(() => originalClose()).toThrow(/^Unexpected\b.*\bafter abort has started\b/)
              }
            }
          }
        }
      }
    }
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
