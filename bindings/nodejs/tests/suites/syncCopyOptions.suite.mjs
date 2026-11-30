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

  describe.runIf(capability.read && capability.write && capability.stat && capability.copy)('sync copy options', () => {
    test.runIf(capability.copyWithIfNotExists)('copy with if not exists', () => {
      const [source, target] = [fresh(), fresh()]
      const content = generateBytes()
      op.writeSync(source, content)

      op.copySync(source, target, { ifNotExists: true })
      assert.equal(Buffer.compare(op.readSync(target), content), 0)

      const existing = generateBytes()
      op.writeSync(target, existing)
      expect(() => op.copySync(source, target, { ifNotExists: true })).toThrowError('ConditionNotMatch')
      assert.equal(Buffer.compare(op.readSync(target), existing), 0)
    })

    test.runIf(capability.copyWithIfMatch)('copy with if match', () => {
      const [source, target] = [fresh(), fresh()]
      const content = generateBytes()
      op.writeSync(source, content)
      op.writeSync(target, generateBytes())
      const meta = op.statSync(target)

      expect(() => op.copySync(source, target, { ifMatch: '"invalid_etag"' })).toThrowError('ConditionNotMatch')
      op.copySync(source, target, { ifMatch: meta.etag })
      assert.equal(Buffer.compare(op.readSync(target), content), 0)
    })

    test.runIf(capability.copyWithIfNoneMatch)('copy with if none match', () => {
      const [source, target] = [fresh(), fresh()]
      const content = generateBytes()
      op.writeSync(source, content)
      op.writeSync(target, generateBytes())
      const meta = op.statSync(target)

      expect(() => op.copySync(source, target, { ifNoneMatch: meta.etag })).toThrowError('ConditionNotMatch')
      op.copySync(source, target, { ifNoneMatch: '"invalid_etag"' })
      assert.equal(Buffer.compare(op.readSync(target), content), 0)
    })

    test.runIf(capability.copyWithIfVersionMatch && capability.copyWithIfVersionNotMatch)(
      'copy with version conditions',
      () => {
        const [source, target] = [fresh(), fresh()]
        const content = generateBytes()
        op.writeSync(source, content)
        op.writeSync(target, generateBytes())
        const stale = op.statSync(target).version
        expect(stale).toBeTypeOf('string')
        op.writeSync(target, generateBytes())
        const current = op.statSync(target).version
        expect(current).toBeTypeOf('string')

        expect(() => op.copySync(source, target, { ifVersionMatch: stale })).toThrowError('ConditionNotMatch')
        expect(() => op.copySync(source, target, { ifVersionNotMatch: current })).toThrowError('ConditionNotMatch')
        op.copySync(source, target, { ifVersionMatch: current })
        assert.equal(Buffer.compare(op.readSync(target), content), 0)
        op.copySync(source, target, { ifVersionNotMatch: stale })
      },
    )

    test.runIf(capability.copyWithIfMatch || capability.copyWithIfVersionMatch)('copy with if not changed', () => {
      const [source, target] = [fresh(), fresh()]
      const content = generateBytes()
      op.writeSync(source, content)
      op.writeSync(target, generateBytes())
      const stale = op.statSync(target)
      op.writeSync(target, generateBytes())
      const current = op.statSync(target)

      expect(() => op.copySync(source, target, { ifNotChanged: stale })).toThrowError('ConditionNotMatch')
      op.copySync(source, target, { ifNotChanged: current })
      assert.equal(Buffer.compare(op.readSync(target), content), 0)
    })

    test.runIf(capability.copyWithSourceVersion)('copy with source version', () => {
      const [source, target] = [fresh(), fresh()]
      const content = generateBytes()
      op.writeSync(source, content)
      const version = op.statSync(source).version
      expect(version).toBeTypeOf('string')
      op.writeSync(source, generateBytes())

      op.copySync(source, target, { sourceVersion: version })
      assert.equal(Buffer.compare(op.readSync(target), content), 0)
    })

    test.runIf(capability.copyWithUserMetadata && capability.copyWithContentType && capability.copyWithContentLanguage)(
      'copy with metadata replaces the destination metadata',
      () => {
        const [source, target] = [fresh(), fresh()]
        op.writeSync(source, generateBytes(), { contentType: 'text/plain', userMetadata: { source: 'yes' } })

        op.copySync(source, target, {
          contentType: 'application/json',
          contentLanguage: 'fr-CA',
          userMetadata: { target: 'yes' },
        })
        const meta = op.statSync(target)
        assert.equal(meta.contentType, 'application/json')
        assert.equal(meta.contentLanguage, 'fr-CA')
        assert.deepEqual(meta.userMetadata, { target: 'yes' })
      },
    )
  })
}
