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
import { createRequire } from 'node:module'
import * as esm from '../index.mjs'

const require = createRequire(import.meta.url)
for (const { Operator } of [esm, require('../index.cjs')]) {
  const op = new Operator('memory')
  const bytes = Uint8Array.of(0, 255, 128, 0)
  const view = bytes.subarray(1, 3)
  op.writeSync('dir/a', view)
  const writer = op.writerSync('dir/b')
  writer.write(view)
  writer.close()
  const asyncWriter = await op.writer('dir/c')
  const pending = [asyncWriter.write(view), op.write('dir/d', view)]
  bytes.fill(42)
  await Promise.all(pending)
  await asyncWriter.close()

  const paths = []
  for await (const entry of await op.lister('dir/')) paths.push(entry.path())
  assert.deepEqual(paths.sort(), ['dir/a', 'dir/b', 'dir/c', 'dir/d'])
  assert.deepEqual([...op.listerSync('dir/')].map((entry) => entry.path()).sort(), paths)
  for (const path of paths) {
    for (const reader of [op.readerSync(path), await op.reader(path)]) {
      bytes.fill(42)
      assert.equal(await reader.read(view), 2n)
      assert.deepEqual([...bytes], [42, 255, 128, 42])
    }
  }
  assert.throws(() => op.writeSync('bad', new Uint16Array(1)))

  await asyncWriter[Symbol.asyncDispose]()
  writer[Symbol.dispose]()
  const abandoned = await op.writer('unfinished')
  await abandoned.write(view)
  await abandoned[Symbol.asyncDispose]()
  await assert.rejects(abandoned.close(), /after abort/)
  const blocking = op.writerSync('unfinished')
  blocking.write(view)
  blocking[Symbol.dispose]()
  assert.throws(() => blocking.close(), /after abort/)
  assert.equal(op.existsSync('unfinished'), false)

  const reader = await op.reader('dir/a')
  await reader[Symbol.asyncDispose]()
  await assert.rejects(reader.readChunk(2), /closed/)
  const lister = await op.lister('dir/')
  await lister[Symbol.asyncDispose]()
  await assert.rejects(lister[Symbol.asyncIterator]().next(), /closed/)
  const syncReader = op.readerSync('dir/a')
  syncReader[Symbol.dispose]()
  assert.throws(() => syncReader.read(bytes), /closed/)
  const syncLister = op.listerSync('dir/')
  syncLister[Symbol.dispose]()
  assert.throws(() => [...syncLister], /closed/)

  const payload = new Uint8Array(150000).map((_, i) => i % 251)
  await op.write('source', payload)
  const source = (await op.reader('source')).createReadableStream()
  const destination = (await op.writer('target')).createWritableStream()
  await source.pipeTo(destination)
  const response = new Response((await op.reader('target')).createReadableStream())
  assert.deepEqual(new Uint8Array(await response.arrayBuffer()), payload)
  const upload = await op.writer('cancelled')
  await upload.createWritableStream().abort()
  await assert.rejects(upload.close(), /after abort/)

  const deleter = await op.deleter({ concurrent: 2 })
  await assert.rejects(deleter.delete('target', { version: 'v1' }), { kind: 'Unsupported' })
  for (const path of paths) await deleter.delete(path)
  await deleter.close()
  assert.equal((await op.list('dir/')).length, 0)
  assert.equal(await op.exists('target'), true)

  const syncDeleter = op.deleterSync()
  assert.throws(() => syncDeleter.delete('source', { version: 'v1' }), { kind: 'Unsupported' })
  syncDeleter.delete('target')
  syncDeleter.close()
  assert.equal(op.existsSync('target'), false)
  assert.equal(op.existsSync('source'), true)
}
