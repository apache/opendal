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

/**
 * @param {import("../../index").Operator} op
 */
export function run(op) {
  const capability = op.capability()
  const fresh = () => `random_file_${randomUUID()}`

  describe.runIf(capability.read && capability.write && capability.stat && capability.compose)('sync compose', () => {
    test('compose in source order and return the destination metadata', () => {
      const [a, b, target] = [fresh(), fresh(), fresh()]
      const [contentA, contentB] = [generateBytes(), generateBytes()]
      op.writeSync(a, contentA)
      op.writeSync(b, contentB)

      const metadata = op.composeSync([a, { path: a }, b], target)
      const expected = Buffer.concat([contentA, contentA, contentB])
      assert.equal(Buffer.compare(op.readSync(target), expected), 0)
      assert.equal(metadata.contentLength, BigInt(expected.length))
    })

    test.runIf(
      capability.composeWithContentType &&
        capability.composeWithUserMetadata &&
        capability.writeWithContentType &&
        capability.writeWithUserMetadata,
    )('compose with destination metadata', () => {
      const [source, target] = [fresh(), fresh()]
      op.writeSync(source, generateBytes(), { contentType: 'application/json', userMetadata: { source: 'yes' } })

      op.composeSync([source], target, { contentType: 'text/plain', userMetadata: { target: 'yes' } })
      const meta = op.statSync(target)
      assert.equal(meta.contentType, 'text/plain')
      assert.deepEqual(meta.userMetadata, { target: 'yes' })
    })

    test.runIf(capability.composeWithIfNotExists)('compose with if not exists', () => {
      const [source, target] = [fresh(), fresh()]
      const content = generateBytes()
      op.writeSync(source, content)

      op.composeSync([source], target, { ifNotExists: true })
      assert.equal(Buffer.compare(op.readSync(target), content), 0)

      const existing = generateBytes()
      op.writeSync(target, existing)
      expect(() => op.composeSync([source], target, { ifNotExists: true })).toThrowError('ConditionNotMatch')
      assert.equal(Buffer.compare(op.readSync(target), existing), 0)
    })

    test.runIf(capability.composeWithIfVersionMatch)('compose with if version match', () => {
      const [source, target] = [fresh(), fresh()]
      const content = generateBytes()
      op.writeSync(source, content)
      op.writeSync(target, generateBytes())
      const stale = op.statSync(target).version
      expect(stale).toBeTypeOf('string')
      const current = generateBytes()
      op.writeSync(target, current)
      const version = op.statSync(target).version
      expect(version).toBeTypeOf('string')

      expect(() => op.composeSync([source], target, { ifVersionMatch: stale })).toThrowError('ConditionNotMatch')
      assert.equal(Buffer.compare(op.readSync(target), current), 0)
      op.composeSync([source], target, { ifVersionMatch: version })
      assert.equal(Buffer.compare(op.readSync(target), content), 0)
    })

    test.runIf(capability.composeWithSourceVersion)('compose a selected source version', () => {
      const [source, other, target] = [fresh(), fresh(), fresh()]
      const [content, otherContent] = [generateBytes(), generateBytes()]
      op.writeSync(source, content)
      op.writeSync(other, otherContent)
      const metadata = op.statSync(source)
      const version = metadata.version
      expect(version).toBeTypeOf('string')
      op.writeSync(source, generateBytes())
      const expected = Buffer.concat([content, otherContent])

      op.composeSync([{ path: source, version }, other], target)
      assert.equal(Buffer.compare(op.readSync(target), expected), 0)
      // With source versions, core composes the version in `ifNotChanged`.
      op.composeSync([{ path: source, ifNotChanged: metadata }, other], target)
      assert.equal(Buffer.compare(op.readSync(target), expected), 0)
    })
  })
}
