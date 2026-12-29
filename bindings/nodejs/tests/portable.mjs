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
for (const { Metadata, Operator } of [esm, require('../index.cjs')]) {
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
  const metadata = await asyncWriter.close()
  assert.ok(metadata instanceof Metadata)
  assert.equal(metadata.isFile(), true)
  assert.equal(metadata.contentLength, 2n)

  const paths = []
  for await (const entry of await op.lister('dir/')) paths.push(entry.path())
  assert.deepEqual(paths.sort(), ['dir/a', 'dir/b', 'dir/c', 'dir/d'])
  assert.deepEqual([...op.listerSync('dir/')].map((entry) => entry.path()).sort(), paths)

  if (Symbol.dispose) {
    writer[Symbol.dispose]()
    const lister = op.listerSync('dir/')
    lister[Symbol.dispose]()
    assert.equal(lister.next(), null)
  }
  if (Symbol.asyncDispose) {
    await asyncWriter[Symbol.asyncDispose]()
    const lister = await op.lister('dir/')
    await lister[Symbol.asyncDispose]()
    assert.equal(await lister.next(), null)
  }

  for (const path of paths) {
    for (const [reader, dispose] of [
      [op.readerSync(path), Symbol.dispose],
      [await op.reader(path), Symbol.asyncDispose],
    ]) {
      bytes.fill(42)
      assert.equal(await reader.read(view), 2n)
      assert.deepEqual([...bytes], [42, 255, 128, 42])
      if (dispose) await reader[dispose]()
    }
  }
  assert.throws(() => op.writeSync('bad', new Uint16Array(1)))

  const payload = Uint8Array.from({ length: 128 * 1024 + 3 }, (_, i) => i % 251)
  await op.write('source', payload)
  const reader = await op.reader('source')
  assert.equal(await reader.read(view), 2n)
  const destination = (await op.writer('copy')).createWritableStream()
  await reader.createReadableStream().pipeTo(destination)
  assert.deepEqual(new Uint8Array(await op.read('copy')), payload.subarray(view.length))
  await reader.close()
  await reader.close()
  await assert.rejects(reader.readChunk(8), { code: 'Cancelled' })

  const missing = (await op.reader('missing')).createReadableStream()
  const aborted = await op.writer('aborted')
  await assert.rejects(missing.pipeTo(aborted.createWritableStream()), { kind: 'NotFound' })
  await assert.rejects(aborted.close(), { kind: 'Unexpected' })
  assert.equal(await op.exists('aborted'), false)

  const sink = (await op.writer('bad-chunk')).createWritableStream().getWriter()
  await assert.rejects(sink.write('text'), TypeError)
  assert.equal(await op.exists('bad-chunk'), false)

  // Concurrent deletion accepts the directory before Memory reports that it is not empty.
  op.createDirSync('dir/')
  const deleter = await op.deleter({ concurrent: 2 })
  await assert.rejects(deleter.delete(paths[0], { version: 'v1' }), { kind: 'Unsupported' })
  await deleter.delete('dir/')
  await assert.rejects(deleter.close(), { kind: 'Unexpected' })

  const files = op.deleterSync()
  assert.throws(() => files.delete(paths[0], { version: 'v1' }), { kind: 'Unsupported' })
  for (const path of paths) files.delete(path)
  files.close()
  assert.equal(op.existsSync('dir/'), true)
  await deleter.close()
  assert.equal(op.existsSync('dir/'), false)
}
