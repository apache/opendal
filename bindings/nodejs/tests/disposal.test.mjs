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

import assert from 'node:assert/strict'
import { once } from 'node:events'
import { mkdtemp, readdir, rename, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'vitest'
import { Operator } from 'opendal'

test('disposed readers report cancellation even with unread bytes', async () => {
  const op = new Operator('memory')
  op.writeSync('file', 'abc')
  const buf = Buffer.alloc(1)
  const blocking = op.readerSync('file')
  assert.equal(blocking.read(buf), 1n)
  blocking[Symbol.dispose]()
  blocking[Symbol.dispose]()
  assert.throws(() => blocking.read(buf), { code: 'Cancelled' })

  const reader = await op.reader('file')
  assert.equal(await reader.read(buf), 1n)
  await Promise.all([reader[Symbol.asyncDispose](), reader[Symbol.asyncDispose]()])
  await assert.rejects(reader.read(buf), { code: 'Cancelled' })
  await assert.rejects(reader.readChunk(1), { code: 'Cancelled' })
})

test('disposing a partially consumed lister exhausts its shared cursor', async () => {
  const op = new Operator('memory')
  op.writeSync('dir/a', 'a')
  op.writeSync('dir/b', 'b')
  const blocking = op.listerSync('dir/')
  const entries = blocking[Symbol.iterator]()
  assert.equal(entries.next().done, false)
  blocking[Symbol.dispose]()
  blocking[Symbol.dispose]()
  assert.equal(entries.next().done, true)
  assert.equal(blocking.next(), null)

  const lister = await op.lister('dir/')
  const asyncEntries = lister[Symbol.asyncIterator]()
  assert.equal((await asyncEntries.next()).done, false)
  await Promise.all([lister[Symbol.asyncDispose](), lister[Symbol.asyncDispose]()])
  assert.equal((await asyncEntries.next()).done, true)
  assert.equal(await lister.next(), null)
})

test('disposal after a failed commit releases the writer and preserves the original object', async () => {
  const op = new Operator('memory')
  op.writeSync('file', 'original')
  const options = { ifNotExists: true }
  const blocking = op.writerSync('file', options)
  blocking.write('partial')
  assert.throws(() => blocking.close(), { kind: 'ConditionNotMatch' })
  blocking[Symbol.dispose]()
  blocking[Symbol.dispose]()
  assert.throws(() => blocking.write('more'), { code: 'Cancelled' })
  assert.throws(() => blocking.close(), { code: 'Cancelled' })
  blocking.abort()

  const writer = await op.writer('file', options)
  await writer.write('partial')
  await assert.rejects(writer.close(), { kind: 'ConditionNotMatch' })
  await Promise.all([writer[Symbol.asyncDispose](), writer[Symbol.asyncDispose]()])
  await assert.rejects(writer.write('more'), { code: 'Cancelled' })
  await assert.rejects(writer.close(), { code: 'Cancelled' })
  await writer.abort()
  assert.equal(op.readSync('file').toString(), 'original')
})

test.for(['open', 'failed close'])('disposal preserves staged writes (%s)', async (state, { onTestFinished }) => {
  const root = await mkdtemp(join(tmpdir(), 'opendal-dispose-'))
  onTestFinished(() => rm(root, { recursive: true, force: true }))
  const stage = join(root, 'stage')
  const op = new Operator('fs', { root, atomic_write_dir: stage })
  const blocking = op.writerSync('sync')
  const writer = await op.writer('async')
  blocking.write('partial')
  await writer.write('partial')
  const staged = (await readdir(stage)).sort()
  assert.equal(staged.length, 2)

  if (state === 'failed close') {
    // Prevent publication, then restore the files so an implicit abort would remove them.
    const parked = join(root, 'parked')
    await rename(stage, parked)
    assert.throws(() => blocking.close(), { kind: 'NotFound' })
    await assert.rejects(writer.close(), { kind: 'NotFound' })
    await rename(parked, stage)
  }

  blocking[Symbol.dispose]()
  await writer[Symbol.asyncDispose]()
  assert.deepEqual((await readdir(stage)).sort(), staged)
  assert.equal(op.existsSync('sync'), false)
  assert.equal(op.existsSync('async'), false)
})

test('an explicit abort or stream cleanup can share a writer with a disposal scope', async () => {
  const op = new Operator('memory')
  const blocking = op.writerSync('blocking')
  blocking.abort()
  blocking[Symbol.dispose]()
  const writer = await op.writer('file')
  await writer.abort()
  await writer[Symbol.asyncDispose]()

  const streamed = await op.writer('streamed')
  const stream = streamed.createWriteStream()
  await new Promise((resolve) => stream.write('partial', resolve))
  await streamed[Symbol.asyncDispose]()
  const closed = once(stream, 'close')
  stream.destroy()
  await closed
  assert.equal(op.existsSync('streamed'), false)
})

test('only explicit abort reports cleanup failures and allows another attempt', async ({ onTestFinished }) => {
  const root = await mkdtemp(join(tmpdir(), 'opendal-dispose-'))
  onTestFinished(() => rm(root, { recursive: true, force: true }))
  // Once Fs writes directly to the destination it cannot abort the write.
  const op = new Operator('fs', { root })
  const blocking = op.writerSync('blocking')
  blocking.write('partial')
  assert.throws(() => blocking.abort(), { kind: 'Unsupported' })
  assert.throws(() => blocking.abort(), { kind: 'Unsupported' })
  assert.throws(() => blocking.close(), /after abort has started/)
  blocking[Symbol.dispose]()

  const writer = await op.writer('file')
  await writer.write('partial')
  await assert.rejects(writer.abort(), { kind: 'Unsupported' })
  await assert.rejects(writer.abort(), { kind: 'Unsupported' })
  await assert.rejects(writer.close(), /after abort has started/)
  await writer[Symbol.asyncDispose]()
})
