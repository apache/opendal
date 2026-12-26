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
import { createServer } from 'node:http'
import { setImmediate } from 'node:timers/promises'
import { ErrorKind, Operator } from 'opendal'
import { expect, onTestFinished, test, vi } from 'vitest'

test('pull reads only on demand and chunks remain independent after EOF', async () => {
  const op = new Operator('memory')
  const bytes = Buffer.alloc(128 * 1024, 42)
  await op.write('file', bytes)
  const reader = await op.reader('file')
  const read = vi.spyOn(reader, 'readChunk')
  const stream = reader.createReadableStream().getReader()
  await setImmediate()
  expect(read).not.toHaveBeenCalled()
  const first = await stream.read()
  await setImmediate()
  expect(read).toHaveBeenCalledTimes(1)
  const second = await stream.read()
  expect((await stream.read()).done).toBe(true)
  expect(Buffer.concat([first.value, second.value]).equals(bytes)).toBe(true)
  first.value.fill(0)
  expect(second.value[0]).toBe(42)
  expect((await op.read('file')).equals(bytes)).toBe(true)
  await expect(reader.readChunk(1)).rejects.toThrow('closed')
})

test('aborting a pipe releases a pending native read and aborts its destination', async () => {
  const server = createServer()
  server.listen(0, '127.0.0.1')
  onTestFinished(() => {
    server.closeAllConnections()
    server.close()
  })
  await once(server, 'listening')
  const op = new Operator('http', { endpoint: `http://127.0.0.1:${server.address().port}` })
  const reader = await op.reader('pending')
  const writer = await new Operator('memory').writer('target')
  const controller = new AbortController()
  const requested = once(server, 'request')
  const pipe = reader.createReadableStream().pipeTo(writer.createWritableStream(), { signal: controller.signal })
  const [, response] = await requested
  const closed = once(response, 'close')
  controller.abort(new Error('stop'))
  await expect(pipe).rejects.toBe(controller.signal.reason)
  await closed
  await expect(reader.readChunk(1)).rejects.toThrow('closed')
  await expect(writer.close()).rejects.toThrow('after abort')
}, 10000)

test('abort waits for a pending write and skips queued chunks', async () => {
  const op = new Operator('memory')
  const writer = await op.writer('target')
  let release
  const blocked = new Promise((resolve) => {
    release = resolve
  })
  const write = writer.write.bind(writer)
  const writes = vi.spyOn(writer, 'write').mockImplementation(async (chunk) => {
    await blocked
    await write(chunk)
  })
  const abort = vi.spyOn(writer, 'abort')
  const sink = writer.createWritableStream().getWriter()
  const pending = sink.write(Uint8Array.of(1))
  const queued = sink.write(Uint8Array.of(2))
  await setImmediate()
  expect(sink.desiredSize).toBeLessThanOrEqual(0)
  expect(writes).toHaveBeenCalledTimes(1)
  const reason = new Error('stop')
  const cancelled = sink.abort(reason)
  const rejected = expect(queued).rejects.toBe(reason)
  expect(abort).not.toHaveBeenCalled()
  release()
  await Promise.all([pending, cancelled, rejected])
  expect(writes).toHaveBeenCalledTimes(1)
  expect(abort).toHaveBeenCalledTimes(1)
  expect(await op.exists('target')).toBe(false)
})

test('read and commit failures retain storage errors and abort unfinished uploads', async () => {
  const op = new Operator('memory')
  const missing = (await op.reader('missing')).createReadableStream()
  const writer = await op.writer('target')
  await expect(missing.pipeTo(writer.createWritableStream())).rejects.toMatchObject({ kind: ErrorKind.NotFound })
  await expect(writer.close()).rejects.toThrow('after abort')

  await op.write('target', 'old')
  const conditional = await op.writer('target', { ifNotExists: true })
  const sink = conditional.createWritableStream().getWriter()
  await sink.write(new TextEncoder().encode('new'))
  await expect(sink.close()).rejects.toMatchObject({ kind: ErrorKind.ConditionNotMatch })
  await expect(conditional.close()).rejects.toThrow('after abort')
  expect((await op.read('target')).toString()).toBe('old')
})

test('a failed write attempts cleanup even if the stream itself is already errored', async () => {
  const writer = await new Operator('memory').writer('target')
  const sink = writer.createWritableStream().getWriter()
  await expect(sink.write(new Uint16Array(2))).rejects.toThrow(TypeError)
  await expect(writer.close()).rejects.toThrow('after abort')
})
