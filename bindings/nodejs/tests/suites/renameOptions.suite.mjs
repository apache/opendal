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

export function run(capability, { mode, bind, expectError }) {
  const read = bind('read')
  const rename = bind('rename')
  const write = bind('write')
  const fresh = () => `random_file_${randomUUID()}`

  describe.runIf(capability.read && capability.write && capability.rename)(`${mode} rename options`, () => {
    test.runIf(capability.renameWithIfNotExists)('rename with if not exists', async () => {
      const [source, target] = [fresh(), fresh()]
      const content = generateBytes()
      const existing = generateBytes()
      await write(source, content)
      await write(target, existing)

      await expectError(() => rename(source, target, { ifNotExists: true })).toThrowError('ConditionNotMatch')
      assert.equal(Buffer.compare(await read(target), existing), 0)

      const free = fresh()
      await rename(source, free, { ifNotExists: true })
      assert.equal(Buffer.compare(await read(free), content), 0)
    })
  })
}
