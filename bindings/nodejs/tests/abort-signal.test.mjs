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

import { execFileSync } from 'node:child_process'
import { getEventListeners, once } from 'node:events'
import { readFileSync } from 'node:fs'
import { mkdtemp, rm } from 'node:fs/promises'
import { createServer } from 'node:http'
import { createRequire } from 'node:module'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { Worker } from 'node:worker_threads'
import { expect, test } from 'vitest'

import opendal, { ErrorKind, Operator, isOpenDALError } from 'opendal'

const require = createRequire(import.meta.url)
const packageDirectory = fileURLToPath(new URL('../', import.meta.url))
const generatedDtsPath = fileURLToPath(new URL('../generated.d.ts', import.meta.url))

function asyncOperatorMethodsFromDts() {
  const source = readFileSync(generatedDtsPath, 'utf8')
  const classMatch = source.match(/export declare class Operator \{([\s\S]*?)^\}/m)
  expect(classMatch).toBeTruthy()
  const methods = []
  for (const match of classMatch[1].matchAll(/^\s+(\w+)\((.*)\):\s*Promise</gm)) {
    methods.push({ name: match[1], params: match[2] })
  }
  return methods
}

async function stall(onTestFinished) {
  const server = createServer()
  server.listen(0, '127.0.0.1')
  await once(server, 'listening')
  onTestFinished(() => {
    server.closeAllConnections()
    server.close()
  })
  return { server, endpoint: `http://127.0.0.1:${server.address().port}` }
}

test.for([
  ['default', undefined],
  ['custom', new Error('stop the download')],
])(
  'aborting an HTTP read closes its socket and preserves the %s reason',
  async ([, reason], { onTestFinished }) => {
    const { server, endpoint } = await stall(onTestFinished)
    const controller = new AbortController()
    const { signal } = controller
    const requested = once(server, 'request')
    const pending = new Operator('http', { endpoint }).read('slow', { signal })
    const [request] = await requested
    const disconnected = once(request.socket, 'close')
    controller.abort(reason)
    if (reason === undefined) expect(signal.reason.name).toBe('AbortError')
    await expect(pending).rejects.toBe(signal.reason)
    await disconnected
    expect(getEventListeners(signal, 'abort')).toHaveLength(0)
  },
  5000,
)

test('a pre-aborted read rejects before converting options or sending a request', async ({ onTestFinished }) => {
  const { server, endpoint } = await stall(onTestFinished)
  const op = new Operator('http', { endpoint })
  const reason = { cancelled: true }
  let requests = 0
  server.on('request', (_, response) => {
    requests++
    response.end()
  })
  let converted = false
  await expect(
    op.read('slow', {
      signal: AbortSignal.abort(reason),
      get offset() {
        converted = true
        return 0n
      },
    }),
  ).rejects.toBe(reason)
  expect(converted).toBe(false)
  expect(requests).toBe(0)
})

test('aborting during option conversion prevents the first poll of a write', async () => {
  const op = new Operator('memory')
  const controller = new AbortController()
  const { signal } = controller
  const write = op.write('file', 'content', {
    signal,
    get contentType() {
      controller.abort('cancelled')
      return 'text/plain'
    },
  })
  await expect(write).rejects.toBe('cancelled')
  expect(await op.exists('file')).toBe(false)
  expect(getEventListeners(signal, 'abort')).toHaveLength(0)
})

test('all asynchronous Operator methods respect pre-aborted signals and keep their names', async () => {
  const op = new Operator('memory')
  const signal = AbortSignal.abort('cancelled')
  const cases = {
    check: [],
    createDir: ['dir/'],
    exists: ['file'],
    stat: ['file'],
    read: ['file'],
    reader: ['file'],
    write: ['file', 'content'],
    writer: ['file'],
    copy: ['file', 'copy'],
    rename: ['file', 'renamed'],
    compose: [['file'], 'composed'],
    delete: ['file'],
    remove: [['file']],
    removeAll: ['dir/'],
    restore: ['file'],
    list: ['dir/'],
    lister: ['dir/'],
    presignRead: ['file', 60],
    presignWrite: ['file', 60],
    presignStat: ['file', 60],
    presignDelete: ['file', 60],
  }
  const declaredAsync = asyncOperatorMethodsFromDts()
  expect(declaredAsync.map((m) => m.name).sort()).toEqual(Object.keys(cases).sort())
  for (const { name, params } of declaredAsync) {
    expect(params, `${name} should declare signal?: AbortSignal`).toMatch(/signal\?: AbortSignal/)
    expect(Operator.prototype[name].name).toBe(name)
  }
  for (const [name, args] of Object.entries(cases)) {
    await expect(op[name](...args, { signal }), name).rejects.toBe(signal.reason)
  }
})

test('a live signal preserves filesystem operations and their options', async ({ onTestFinished }) => {
  const root = await mkdtemp(join(tmpdir(), 'opendal-abort-'))
  onTestFinished(() => rm(root, { recursive: true, force: true }))
  const op = new Operator('fs', { root })
  const { signal } = new AbortController()
  await op.write('file', 'content', { signal })
  expect((await op.stat('file', { signal })).contentLength).toBe(7n)
  expect((await op.read('file', { signal, offset: 3n })).toString()).toBe('tent')
  await op.copy('file', 'copy', { signal })
  await op.rename('copy', 'renamed', { signal })
  expect((await op.list('/', { signal })).map((entry) => entry.path()).sort()).toEqual(['/', 'file', 'renamed'])
  await op.delete('renamed', { signal })
  expect(await op.exists('renamed', { signal })).toBe(false)
  expect(getEventListeners(signal, 'abort')).toHaveLength(0)
})

test('successful and failed calls release their abort listeners and preserve error metadata', async () => {
  const op = new Operator('memory')
  const { signal } = new AbortController()
  await op.write('file', 'data', { signal })
  const missingError = await op.read('missing', { signal }).catch((err) => err)
  expect(isOpenDALError(missingError)).toBe(true)
  expect(missingError.kind).toBe(ErrorKind.NotFound)
  expect(missingError.retryStatus).toBe('Permanent')
  for (let i = 0; i < 500; i++) {
    await op.read('file', { signal })
    await expect(op.read('missing', { signal })).rejects.toThrow(/NotFound/)
  }
  expect(getEventListeners(signal, 'abort')).toHaveLength(0)
})

test('overlapping calls share one listener and preserve onabort', async () => {
  const op = new Operator('memory')
  const controller = new AbortController()
  const { signal } = controller
  let called = false
  signal.onabort = () => {
    called = true
  }
  const listeners = getEventListeners(signal, 'abort')
  const calls = Array.from({ length: 32 }, () => op.exists('file', { signal }))
  expect(getEventListeners(signal, 'abort')).toHaveLength(2)
  controller.abort(null)
  await Promise.all(calls.map((call) => expect(call).rejects.toBe(null)))
  expect(called).toBe(true)
  expect(getEventListeners(signal, 'abort')).toEqual(listeners)
})

test('invalid signals reject with TypeError and native argument errors still throw synchronously', async () => {
  const op = new Operator('memory')
  for (const signal of [{}, 'nope', null]) {
    await expect(op.exists('file', { signal })).rejects.toMatchObject({
      name: 'TypeError',
      code: 'ERR_INVALID_ARG_TYPE',
    })
  }
  const { signal } = new AbortController()
  expect(() => op.read(123)).toThrow(expect.objectContaining({ code: 'StringExpected' }))
  expect(() => op.read(123, { signal })).toThrow(expect.objectContaining({ code: 'StringExpected' }))
  expect(() => op.read('file', { offset: 'x' })).toThrow(expect.objectContaining({ code: 'BigintExpected' }))
  expect(() => op.read('file', { offset: 'x', signal })).toThrow(expect.objectContaining({ code: 'BigintExpected' }))
  expect(getEventListeners(signal, 'abort')).toHaveLength(0)
})

test('ESM named and default exports preserve abort reasons and CommonJS works in isolation', async () => {
  expect(opendal.isOpenDALError).toBe(isOpenDALError)
  for (const Constructor of [Operator, opendal.Operator]) {
    const signal = AbortSignal.abort(new Error('cancelled'))
    await expect(new Constructor('memory').read('file', { signal })).rejects.toBe(signal.reason)
  }

  // Run in a fresh CommonJS-only process so index.mjs cannot mask a missing abort.cjs hook in index.cjs.
  const script = `
    const assert = require('node:assert/strict')
    const { getEventListeners, once } = require('node:events')
    const { createServer } = require('node:http')
    const { Operator } = require('opendal')

    ;(async () => {
      const mem = new Operator('memory')
      const preReason = new Error('cjs pre-aborted')
      await assert.rejects(mem.read('missing', { signal: AbortSignal.abort(preReason) }), (err) => err === preReason)

      const server = createServer()
      server.listen(0, '127.0.0.1')
      await once(server, 'listening')
      try {
        const endpoint = 'http://127.0.0.1:' + server.address().port
        const requested = once(server, 'request')
        const controller = new AbortController()
        const pending = new Operator('http', { endpoint }).read('slow', { signal: controller.signal })
        const [request] = await requested
        const disconnected = once(request.socket, 'close')
        controller.abort(new Error('cjs live abort'))
        await assert.rejects(pending, (err) => err === controller.signal.reason)
        await disconnected
        assert.equal(getEventListeners(controller.signal, 'abort').length, 0)
      } finally {
        server.closeAllConnections()
        server.close()
      }

      // Re-evaluating abort.cjs against the shared native prototype must be idempotent.
      const before = Operator.prototype.read
      delete require.cache[require.resolve('./abort.cjs')]
      require('./abort.cjs')
      assert.equal(Operator.prototype.read, before)
    })().catch((err) => {
      console.error(err)
      process.exit(1)
    })
  `
  execFileSync(process.execPath, ['-e', script], { cwd: packageDirectory, stdio: 'inherit', timeout: 30_000 })
})

test('terminating a worker cancels its pending HTTP read with a live signal', async ({ onTestFinished }) => {
  const { server, endpoint } = await stall(onTestFinished)
  const requested = once(server, 'request')
  const worker = new Worker(
    `
      const { workerData } = require('node:worker_threads')
      const { Operator } = require(workerData.entry)
      const op = new Operator('http', { endpoint: workerData.endpoint })
      op.read('slow', { signal: new AbortController().signal })
    `,
    { eval: true, workerData: { entry: require.resolve('opendal'), endpoint } },
  )
  onTestFinished(() => worker.terminate())
  const [request] = await Promise.race([
    requested,
    once(worker, 'exit').then(([code]) => {
      throw new Error(`Worker exited before starting its request (${code})`)
    }),
  ])
  const disconnected = once(request.socket, 'close')
  expect(await worker.terminate()).toBe(1)
  await disconnected
}, 10000)
