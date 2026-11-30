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

  describe.runIf(capability.read && capability.write && capability.stat && capability.restore)(
    'async restore options',
    () => {
      test.runIf(capability.restoreWithVersion)('restore with version', async () => {
        const path = fresh()
        const content = generateBytes()
        await op.write(path, content)
        const version = (await op.stat(path)).version
        expect(version).toBeTypeOf('string')
        await op.write(path, generateBytes())

        await op.restore(path, { version })
        assert.equal(Buffer.compare(await op.read(path), content), 0)
      })

      test.runIf(capability.restoreWithVersion && capability.restoreWithIfNotExists && capability.delete)(
        'restore with if not exists',
        async () => {
          const path = fresh()
          const content = generateBytes()
          await op.write(path, content)
          const version = (await op.stat(path)).version
          expect(version).toBeTypeOf('string')
          const current = generateBytes()
          await op.write(path, current)

          await expect(op.restore(path, { version, ifNotExists: true })).rejects.toThrowError('ConditionNotMatch')
          assert.equal(Buffer.compare(await op.read(path), current), 0)

          await op.delete(path)
          await op.restore(path, { version, ifNotExists: true })
          assert.equal(Buffer.compare(await op.read(path), content), 0)
        },
      )
    },
  )
}
