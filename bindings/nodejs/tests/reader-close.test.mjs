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
import { describe, expect, test } from 'vitest'
import { isOpenDALError, Operator } from '../index.mjs'

async function startStallingServer(onTestFinished, initialChunk = 'hello', totalLength = 1024 * 1024) {
  const openResponses = new Set()
  let activeGets = 0
  let getClosedCount = 0
  let onGetClosed = null

  const server = createServer((req, res) => {
    if (req.method === 'HEAD') {
      res.writeHead(200, { 'Content-Length': String(totalLength) }).end()
      return
    }
    activeGets += 1
    openResponses.add(res)
    let recordedClose = false
    const recordClose = () => {
      if (recordedClose) return
      recordedClose = true
      openResponses.delete(res)
      getClosedCount += 1
      if (onGetClosed) {
        const resolve = onGetClosed
        onGetClosed = null
        resolve()
      }
    }
    req.on('close', recordClose)
    res.on('close', recordClose)

    res.writeHead(200, { 'Content-Length': String(totalLength) })
    res.write(initialChunk)
  })

  server.listen(0, '127.0.0.1')
  await once(server, 'listening')

  onTestFinished(async () => {
    for (const res of openResponses) {
      res.destroy()
    }
    await new Promise((resolve) => server.close(resolve))
  })

  return {
    endpoint: `http://127.0.0.1:${server.address().port}`,
    get activeGets() {
      return activeGets
    },
    waitForUpstreamClose() {
      if (getClosedCount > 0) return Promise.resolve()
      return new Promise((resolve, reject) => {
        const timer = setTimeout(() => {
          onGetClosed = null
          reject(new Error('timed out waiting for upstream HTTP connection to close'))
        }, 5000)
        onGetClosed = () => {
          clearTimeout(timer)
          resolve()
        }
      })
    },
  }
}

function expectCancelledError(error) {
  expect(error).toBeInstanceOf(Error)
  expect(error.code).toBe('Cancelled')
  expect(isOpenDALError(error)).toBe(false)
}

describe('Reader.close()', () => {
  test('is idempotent and rejects subsequent reads with Cancelled instead of EOF', async () => {
    const op = new Operator('memory')
    await op.write('file.txt', 'hello world')

    const reader = await op.reader('file.txt')
    expect((await reader.readChunk(5)).toString()).toBe('hello')

    await expect(reader.close()).resolves.toBeUndefined()
    await expect(reader.close()).resolves.toBeUndefined()

    await expect(reader.readChunk(5)).rejects.toSatisfy((error) => {
      expectCancelledError(error)
      return true
    })
    await expect(reader.read(Buffer.alloc(5))).rejects.toSatisfy((error) => {
      expectCancelledError(error)
      return true
    })
    await expect(reader.read(Buffer.alloc(0))).rejects.toSatisfy((error) => {
      expectCancelledError(error)
      return true
    })
    await expect(reader.readChunk(0)).rejects.toMatchObject({ code: 'InvalidArg' })
  })

  test('calling close() synchronously before readChunk() rejects the read without racing', async () => {
    const op = new Operator('memory')
    await op.write('file.txt', 'abcdef')
    const reader = await op.reader('file.txt')

    const closing = reader.close()
    const reading = reader.readChunk(6).then(
      () => {
        throw new Error('expected readChunk to reject')
      },
      (error) => error,
    )

    await expect(closing).resolves.toBeUndefined()
    expectCancelledError(await reading)
  })

  test('destroying createReadStream() does not close the underlying Reader', async () => {
    const op = new Operator('memory')
    await op.write('file.txt', 'abcdefgh')
    const reader = await op.reader('file.txt')

    const stream = reader.createReadStream({ highWaterMark: 4 })
    const first = await new Promise((resolve, reject) => {
      stream.once('data', resolve)
      stream.once('error', reject)
    })
    expect(first.toString()).toBe('abcd')

    const closed = once(stream, 'close')
    stream.destroy()
    await closed

    // Reader stays usable after stream.destroy().
    expect((await reader.readChunk(8)).toString()).toBe('efgh')
    expect(await reader.readChunk(8)).toBeNull()
    await reader.close()
  })

  test('cancels in-flight readChunk and queued read and releases upstream HTTP request', async ({ onTestFinished }) => {
    const server = await startStallingServer(onTestFinished)
    const op = new Operator('http', { endpoint: server.endpoint })
    const reader = await op.reader('/stream.bin')

    expect((await reader.readChunk(5)).toString()).toBe('hello')
    expect(server.activeGets).toBe(1)

    const inFlight = reader.readChunk(1024).then(
      () => {
        throw new Error('expected in-flight readChunk to reject')
      },
      (error) => error,
    )
    const sentinel = Buffer.alloc(16, 0xaa)
    const queued = reader.read(sentinel).then(
      () => {
        throw new Error('expected queued read to reject')
      },
      (error) => error,
    )

    const closeResults = await Promise.all([reader.close(), reader.close()])
    expect(closeResults).toEqual([undefined, undefined])

    expectCancelledError(await inFlight)
    expectCancelledError(await queued)
    expect(sentinel.equals(Buffer.alloc(16, 0xaa))).toBe(true)

    await server.waitForUpstreamClose()
  })

  test('cancels in-flight read() into destination buffer and releases upstream HTTP request', async ({
    onTestFinished,
  }) => {
    const server = await startStallingServer(onTestFinished)
    const op = new Operator('http', { endpoint: server.endpoint })
    const reader = await op.reader('/read-buf.bin')

    const initial = Buffer.alloc(5)
    expect(await reader.read(initial)).toBe(5n)
    expect(initial.toString()).toBe('hello')

    const dest = Buffer.alloc(32, 0x55)
    const pending = reader.read(dest).then(
      () => {
        throw new Error('expected in-flight read to reject')
      },
      (error) => error,
    )

    await reader.close()
    expectCancelledError(await pending)
    expect(dest.equals(Buffer.alloc(32, 0x55))).toBe(true)

    await server.waitForUpstreamClose()
  })

  test('proxy disconnect pattern (stream.destroy then reader.close) cancels in-flight read cleanly', async ({
    onTestFinished,
  }) => {
    const server = await startStallingServer(onTestFinished)
    const op = new Operator('http', { endpoint: server.endpoint })
    const reader = await op.reader('/proxy.bin')

    const stream = reader.createReadStream({ highWaterMark: 5 })
    const errors = []
    stream.on('error', (error) => errors.push(error))

    const first = await new Promise((resolve, reject) => {
      stream.once('data', resolve)
      stream.once('error', reject)
    })
    expect(first.toString()).toBe('hello')

    // Resume so Node triggers the next _read() which stalls on the upstream server.
    stream.resume()
    await new Promise((resolve) => setTimeout(resolve, 25))

    const streamClosed = once(stream, 'close')
    stream.destroy()
    await reader.close()
    await streamClosed

    expect(errors).toEqual([])
    await server.waitForUpstreamClose()
  })

  test('closing reader while createReadStream() is active destroys the stream with Cancelled', async ({
    onTestFinished,
  }) => {
    const server = await startStallingServer(onTestFinished)
    const op = new Operator('http', { endpoint: server.endpoint })
    const reader = await op.reader('/active-stream.bin')

    const stream = reader.createReadStream({ highWaterMark: 5 })
    const first = await new Promise((resolve, reject) => {
      stream.once('data', resolve)
      stream.once('error', reject)
    })
    expect(first.toString()).toBe('hello')

    const streamError = once(stream, 'error')
    stream.resume()
    await new Promise((resolve) => setTimeout(resolve, 25))

    await reader.close()
    const [error] = await streamError
    expectCancelledError(error)
    expect(stream.destroyed).toBe(true)
    await server.waitForUpstreamClose()
  })
})
