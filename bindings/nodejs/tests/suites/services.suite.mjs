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

import { assert, test } from 'vitest'
import { Capability, layers } from '../../index.mjs'

export function run(operator) {
  test('get capability', () => {
    const capability = operator.capability()
    assert.instanceOf(capability, Capability)
    assert.isBoolean(capability.read)
    assert.isBoolean(capability.write)
    assert.isBoolean(capability.list)
    assert.isUndefined(capability.nonExist)
  })

  test('capability overrides apply only to the layered operator', () => {
    const read = operator.capability().read
    const layered = operator.layer(new layers.CapabilityOverrideLayer(`read=${!read}`).build())
    assert.strictEqual(layered.capability().read, !read)
    assert.strictEqual(operator.capability().read, read)
  })
}
