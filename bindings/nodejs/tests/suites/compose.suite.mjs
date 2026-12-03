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
import { test, describe, expect, assert } from 'vitest'

import { generateBytes } from '../utils.mjs'

export function run(capability, { mode, bind, expectError }, scheme) {
  const compose = bind('compose')
  const read = bind('read')
  const stat = bind('stat')
  const write = bind('write')
  const fresh = () => `random_file_${randomUUID()}`

  describe.runIf(capability.read && capability.write && capability.stat && capability.compose)(
    `${mode} compose`,
    () => {
      test('compose in source order and return the destination metadata', async () => {
        const [a, b, target] = [fresh(), fresh(), fresh()]
        const [contentA, contentB] = [generateBytes(), generateBytes()]
        await write(a, contentA)
        await write(b, contentB)

        const metadata = await compose([a, { path: a }, b], target)
        const expected = Buffer.concat([contentA, contentA, contentB])
        assert.equal(Buffer.compare(await read(target), expected), 0)
        assert.equal(metadata.contentLength, BigInt(expected.length))
      })

      test.runIf(capability.composeWithUserMetadata && capability.writeWithUserMetadata)(
        'compose with destination metadata',
        async () => {
          const [source, target] = [fresh(), fresh()]
          const content = generateBytes()
          await write(source, content, { contentType: 'application/json', userMetadata: { source: 'yes' } })

          await compose([source], target, { contentType: 'text/plain', userMetadata: { target: 'yes' } })
          const meta = await stat(target)
          assert.isTrue(meta.isFile())
          assert.equal(meta.contentLength, BigInt(content.length))
          assert.equal(Buffer.compare(await read(target), content), 0)
          if (scheme === 'gcs') {
            assert.equal(meta.contentType, 'text/plain')
          }
          assert.deepEqual(meta.userMetadata, { target: 'yes' })
        },
      )

      test.runIf(capability.composeWithIfNotExists)('compose with if not exists', async () => {
        const [source, target] = [fresh(), fresh()]
        const content = generateBytes()
        await write(source, content)

        await compose([source], target, { ifNotExists: true })
        assert.equal(Buffer.compare(await read(target), content), 0)

        const existing = generateBytes()
        await write(target, existing)
        await expectError(() => compose([source], target, { ifNotExists: true })).toThrowError('ConditionNotMatch')
        assert.equal(Buffer.compare(await read(target), existing), 0)
      })

      test.runIf(capability.composeWithIfVersionMatch)('compose with if version match', async () => {
        const [source, target] = [fresh(), fresh()]
        const content = generateBytes()
        await write(source, content)
        await write(target, generateBytes())
        const stale = (await stat(target)).version
        expect(stale).toBeTypeOf('string')
        const current = generateBytes()
        await write(target, current)
        const version = (await stat(target)).version
        expect(version).toBeTypeOf('string')

        await expectError(() => compose([source], target, { ifVersionMatch: stale })).toThrowError('ConditionNotMatch')
        assert.equal(Buffer.compare(await read(target), current), 0)
        await compose([source], target, { ifVersionMatch: version })
        assert.equal(Buffer.compare(await read(target), content), 0)
      })

      test.runIf(capability.composeWithSourceVersion)('compose a selected source version', async () => {
        const [source, other, target] = [fresh(), fresh(), fresh()]
        const [content, otherContent] = [generateBytes(), generateBytes()]
        await write(source, content)
        await write(other, otherContent)
        const metadata = await stat(source)
        const version = metadata.version
        expect(version).toBeTypeOf('string')
        await write(source, generateBytes())
        const expected = Buffer.concat([content, otherContent])

        await compose([{ path: source, version }, other], target)
        assert.equal(Buffer.compare(await read(target), expected), 0)
        // With source versions, core composes the version in `ifNotChanged`.
        await compose([{ path: source, ifNotChanged: metadata }, other], target)
        assert.equal(Buffer.compare(await read(target), expected), 0)
      })
    },
  )
}
