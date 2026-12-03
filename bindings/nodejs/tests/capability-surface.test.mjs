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

import { assert, describe, test } from 'vitest'

import { Capability, Hints, Operator, layers } from '../index.mjs'
import { declared } from './declarations.mjs'

// Previously exposed contract getters keep their TypeScript types and runtime shape.
const RETAINED_MEMBERS = [
  'get stat(): boolean',
  'get statWithIfMatch(): boolean',
  'get statWithIfNoneMatch(): boolean',
  'get statWithIfModifiedSince(): boolean',
  'get statWithIfUnmodifiedSince(): boolean',
  'get statWithVersion(): boolean',
  'get read(): boolean',
  'get readWithVersion(): boolean',
  'get readWithIfModifiedSince(): boolean',
  'get readWithIfUnmodifiedSince(): boolean',
  'get readWithIfMatch(): boolean',
  'get readWithIfNoneMatch(): boolean',
  'get write(): boolean',
  'get writeCanMulti(): boolean',
  'get writeCanEmpty(): boolean',
  'get writeCanAppend(): boolean',
  'get writeWithUserMetadata(): boolean',
  'get writeWithIfMatch(): boolean',
  'get writeWithIfNoneMatch(): boolean',
  'get writeWithIfNotExists(): boolean',
  'get writeMultiMaxSize(): bigint | null',
  'get writeMultiMinSize(): bigint | null',
  'get writeTotalMaxSize(): bigint | null',
  'get createDir(): boolean',
  'get delete(): boolean',
  'get deleteWithVersion(): boolean',
  'get copy(): boolean',
  'get rename(): boolean',
  'get list(): boolean',
  'get listWithStartAfter(): boolean',
  'get listWithRecursive(): boolean',
  'get listWithVersions(): boolean',
  'get listWithDeleted(): boolean',
  'get presign(): boolean',
  'get presignRead(): boolean',
  'get presignStat(): boolean',
  'get presignWrite(): boolean',
  'get presignDelete(): boolean',
]

function matchesType(value, type) {
  return type.split(' | ').some((t) => {
    switch (t) {
      case 'null':
        return value === null
      case 'boolean':
      case 'bigint':
        return typeof value === t
      default:
        throw new Error(`unknown type ${t}`)
    }
  })
}

describe('Capability keeps its contract getters', () => {
  const cap = new Operator('memory').capability()
  const members = declared('declare class', 'Capability')

  for (const member of RETAINED_MEMBERS) {
    const [, name, type] = member.match(/^get (\w+)\(\): (.+)$/)

    test(member, () => {
      assert.include(members, member)

      const descriptor = Object.getOwnPropertyDescriptor(Capability.prototype, name)
      assert.ok(descriptor, `Capability.prototype.${name} exists`)
      assert.isFunction(descriptor.get, `${name} is a getter`)
      assert.ok(matchesType(cap[name], type), `${name} returned ${String(cap[name])}, expected ${type}`)
    })
  }
})

test('exposes storage hints alongside capabilities', () => {
  const op = new Operator('memory')
  const layered = op.layer(
    new layers.CapabilityOverrideLayer('shared=true,file_and_dir_coexist=true,dir_stat=false').build(),
  )
  assert.instanceOf(op.hints(), Hints)
  assert.isFalse(op.hints().shared)
  assert.isTrue(layered.hints().shared)
  assert.isTrue(layered.hints().fileAndDirCoexist)
  assert.isFalse(layered.hints().dirStat)
  assert.notProperty(layered.capability(), 'shared')
  assert.notProperty(layered.capability(), 'writeWithContentType')
  assert.include(declared('declare class', 'Operator'), 'hints(): Hints')
  assert.sameMembers(declared('declare class', 'Hints'), [
    'get shared(): boolean',
    'get fileAndDirCoexist(): boolean',
    'get dirStat(): boolean',
  ])
})

test('preserves unsigned limits and derives presign', () => {
  const op = new Operator('memory')
  const limits = [
    ['write_multi_min_size', 'writeMultiMinSize'],
    ['write_multi_max_size', 'writeMultiMaxSize'],
    ['write_total_max_size', 'writeTotalMaxSize'],
    ['copy_multi_min_size', 'copyMultiMinSize'],
    ['copy_multi_max_size', 'copyMultiMaxSize'],
    ['delete_max_size', 'deleteMaxSize'],
  ]
  const max = 2n ** 64n - 1n
  const cap = op.capability()
  const members = declared('declare class', 'Capability')
  for (const [name, field] of limits) {
    const limited = op.layer(new layers.CapabilityOverrideLayer(`${name}=${max}`).build())
    assert.include(members, `get ${field}(): bigint | null`)
    assert.isNull(cap[field])
    assert.strictEqual(limited.capability()[field], max)
  }

  const presign = op.layer(new layers.CapabilityOverrideLayer('presign_delete=true').build())
  assert.isFalse(cap.presign)
  assert.isTrue(presign.capability().presignDelete)
  assert.isTrue(presign.capability().presign)
})
