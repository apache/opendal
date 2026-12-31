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

import { spawnSync } from 'node:child_process'
import { mkdtemp, readFile, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { fileURLToPath, pathToFileURL } from 'node:url'
import { assert, describe, test } from 'vitest'

import { ConcurrentLimitLayer, LoggingLayer, Operator, RetryLayer, ThrottleLayer, TimeoutLayer } from '../index.mjs'

const packageDirectory = fileURLToPath(new URL('../', import.meta.url))

async function waitFor(check, timeout = 2000) {
  const start = Date.now()
  while (!check()) {
    if (Date.now() - start > timeout) {
      throw new Error('timed out waiting for log events')
    }
    await new Promise((resolve) => setTimeout(resolve, 5))
  }
}

async function assertRejects(promise) {
  let rejected = false
  try {
    await promise
  } catch {
    rejected = true
  }
  assert.ok(rejected, 'expected promise to reject')
}

function assertInvalidArgument(createLayer, field) {
  let error
  try {
    createLayer()
  } catch (err) {
    error = err
  }

  assert.instanceOf(error, Error)
  assert.match(error.message, new RegExp(field))
}

describe('ThrottleLayer', () => {
  // These values become zero after N-API converts them to uint32.
  for (const value of [0, NaN, Infinity, 2 ** 32]) {
    test(`rejects bandwidth ${value}`, () => {
      assertInvalidArgument(() => new ThrottleLayer(value, 1024), 'bandwidth')
    })

    test(`rejects burst ${value}`, () => {
      assertInvalidArgument(() => new ThrottleLayer(1024, value), 'burst')
    })
  }

  test('accepts a positive bandwidth and burst', () => {
    const layer = new ThrottleLayer(1024, 2048)
    assert.ok(layer.build())
  })

  test('accepts the largest bandwidth and burst', () => {
    const layer = new ThrottleLayer(4294967295, 4294967295)
    assert.ok(layer.build())
  })
})

describe('ConcurrentLimitLayer', () => {
  for (const permits of [0, 0.5, -1, NaN, Infinity]) {
    test(`rejects ${permits} permits`, () => {
      assertInvalidArgument(() => new ConcurrentLimitLayer(permits), 'permits')
    })

    test(`rejects ${permits} httpPermits`, () => {
      const layer = new ConcurrentLimitLayer(1024)
      assertInvalidArgument(() => {
        layer.httpPermits = permits
      }, 'httpPermits')
    })
  }

  test('accepts positive permits', () => {
    const layer = new ConcurrentLimitLayer(1024)
    layer.httpPermits = 512
    assert.ok(layer.build())
  })

  test('stays usable after a rejected httpPermits', () => {
    const layer = new ConcurrentLimitLayer(1024)
    assert.throws(() => {
      layer.httpPermits = 0
    })
    assert.ok(layer.build())
  })
})

describe('RetryLayer', () => {
  test('builds with retry count, factor and fractional delays', () => {
    const layer = new RetryLayer()
    layer.maxTimes = 3
    layer.factor = 2
    layer.minDelay = 0.5
    layer.maxDelay = 25.5
    const op = new Operator('memory')
    op.writeSync('file', 'content')
    assert.equal(op.layer(layer.build()).readSync('file').toString(), 'content')
  })
})

describe('TimeoutLayer', () => {
  test('builds with fractional timeouts', () => {
    const layer = new TimeoutLayer()
    layer.timeout = 10.5
    layer.ioTimeout = 5.5
    const op = new Operator('memory')
    op.writeSync('file', 'content')
    assert.equal(op.layer(layer.build()).readSync('file').toString(), 'content')
  })
})

describe('LoggingLayer', () => {
  test('is silent with no options', () => {
    const script = `
      import { LoggingLayer, Operator } from './index.mjs'
      const op = new Operator('memory').layer(new LoggingLayer().build())
      await op.write('hello.txt', 'Hello, World!')
      await op.read('hello.txt')
    `
    const result = spawnSync(process.execPath, ['--input-type=module', '-e', script], {
      cwd: packageDirectory,
      encoding: 'utf8',
      timeout: 5000,
    })

    assert.equal(result.status, 0, result.stderr)
    assert.equal(result.stderr, '')
  })

  test('emits structured redacted events to onLog', async () => {
    const events = []
    const logging = new LoggingLayer({ onLog: (event) => events.push(event) })
    const op = new Operator('memory').layer(logging.build())

    await op.write('secret/hello.txt', 'Hello, World!')
    await op.read('secret/hello.txt')
    await assertRejects(op.stat('secret/missing.txt'))
    await waitFor(() => events.some((event) => event.operation === 'stat' && event.message === 'failed'))

    const started = events.find((event) => event.operation === 'write' && event.message === 'started')
    assert.ok(started)
    assert.equal(started.level, 'debug')
    assert.equal(started.service, 'memory')
    assert.equal(typeof started.name, 'string')
    assert.equal(started.operation, 'write')
    assert.equal(started.message, 'started')
    assert.equal(started.errorKind, undefined)

    const failed = events.find((event) => event.operation === 'stat' && event.message === 'failed')
    assert.ok(failed)
    assert.equal(failed.level, 'warn')
    assert.equal(failed.errorKind, 'NotFound')
    assert.equal(failed.error, undefined)

    const serialized = JSON.stringify(events)
    assert.isFalse(serialized.includes('secret/hello.txt'))
    assert.isFalse(serialized.includes('secret/missing.txt'))
    assert.isFalse(serialized.includes('"context"'))
  })

  test('filters events by level before enqueueing', async () => {
    const events = []
    const logging = new LoggingLayer({ level: 'warn', onLog: (event) => events.push(event) })
    const op = new Operator('memory').layer(logging.build())

    await op.write('hello.txt', 'Hello, World!')
    await op.stat('hello.txt')
    await assertRejects(op.stat('missing.txt'))
    await waitFor(() => events.some((event) => event.operation === 'stat' && event.message === 'failed'))
    await new Promise((resolve) => setTimeout(resolve, 20))

    assert.ok(events.length > 0)
    assert.ok(events.every((event) => event.level !== 'debug'))
    assert.ok(events.some((event) => event.level === 'warn' && event.errorKind === 'NotFound'))
  })

  test('onLog does not keep the event loop alive', () => {
    const script = `
      import { LoggingLayer, Operator } from './index.mjs'
      const events = []
      const op = new Operator('memory').layer(new LoggingLayer({ onLog: (event) => events.push(event) }).build())
      globalThis.op = op
      globalThis.events = events
      await op.write('hello.txt', 'Hello, World!')
    `
    const result = spawnSync(process.execPath, ['--input-type=module', '-e', script], {
      cwd: packageDirectory,
      encoding: 'utf8',
      timeout: 5000,
    })

    assert.equal(result.signal, null, 'Node.js process did not exit while the operator was reachable')
    assert.equal(result.status, 0, result.stderr)
  })

  test('writes standalone output to stderr by default', () => {
    const script = `
      import { LoggingLayer, Operator } from './index.mjs'
      const op = new Operator('memory').layer(new LoggingLayer({ output: true }).build())
      await op.write('hello.txt', 'Hello, World!')
    `
    const result = spawnSync(process.execPath, ['--input-type=module', '-e', script], {
      cwd: packageDirectory,
      encoding: 'utf8',
      timeout: 5000,
    })

    assert.equal(result.status, 0, result.stderr)
    assert.match(result.stderr, /\[debug\] service=memory name=\S*: write started/)
    assert.isFalse(result.stderr.includes('hello.txt'))
  })

  test('writes standalone output to a file URL', async () => {
    const directory = await mkdtemp(join(tmpdir(), 'opendal-logging-'))
    try {
      const file = join(directory, 'opendal log.log')
      const logging = new LoggingLayer({ output: pathToFileURL(file).href, level: 'warn' })
      const op = new Operator('memory').layer(logging.build())

      await op.write('hello.txt', 'Hello, World!')
      await assertRejects(op.stat('missing.txt'))

      const output = await readFile(file, 'utf8')
      assert.match(output, /\[warn\] service=memory name=\S*: stat failed error_kind=NotFound/)
      assert.isFalse(output.includes('[debug]'))
      assert.isFalse(output.includes('missing.txt'))
    } finally {
      await rm(directory, { recursive: true, force: true })
    }
  })

  test('rejects an unsupported output target', () => {
    for (const output of ['stdout', 'http://localhost/tmp/unexpected.log']) {
      assertInvalidArgument(() => new LoggingLayer({ output }), 'output')
    }
  })
})
