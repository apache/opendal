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

import { assert, describe, expect, test } from 'vitest'

import { ErrorKind, Operator } from '../index.mjs'
import { declared } from './declarations.mjs'

// `ListOptions` and the list methods as `generated.d.ts` declares them.
// Callers pass these options as object literals or implement the interface
// structurally, so each member must stay with its type and stay optional, and
// a new member must be added here on purpose.
const FROZEN_MEMBERS = [
  'limit?: number',
  'startAfter?: string',
  'recursive?: boolean',
  'versions?: boolean',
  'deleted?: boolean',
  'glob?: string',
]

const FROZEN_SIGNATURES = [
  'list(path: string, options?: ListOptions | undefined | null): Promise<Array<Entry>>',
  'listSync(path: string, options?: ListOptions | undefined | null): Array<Entry>',
  'lister(path: string, options?: ListOptions | undefined | null): Promise<Lister>',
  'listerSync(path: string, options?: ListOptions | undefined | null): BlockingLister',
]

describe('ListOptions keeps its historical surface', () => {
  const op = new Operator('memory')
  for (const path of ['a', 'b', 'sub/c']) op.writeSync(path, 'content')
  const members = declared('interface', 'ListOptions')

  test('declares exactly the frozen members', () => {
    assert.sameMembers(members, FROZEN_MEMBERS)
  })

  for (const signature of FROZEN_SIGNATURES) {
    test(signature, () => {
      assert.include(declared('declare class', 'Operator'), signature)
    })
  }

  const topLevel = ['a', 'b', 'sub/']
  for (const [options, expected] of [
    [{ limit: 0 }, topLevel],
    [{ limit: 1 }, topLevel],
    [{ startAfter: 'a' }, ['b', 'sub/']],
    [{ recursive: false }, topLevel],
    [{ recursive: true }, ['a', 'b', 'sub/c']],
    [{ versions: false }, topLevel],
    [{ deleted: false }, topLevel],
    [{ glob: 'a' }, ['a']],
  ]) {
    test(JSON.stringify(options), async () => {
      const listed = await op.list('/', options)
      const listedSync = op.listSync('/', options)
      assert.sameMembers(
        listed.map((entry) => entry.path()),
        expected,
      )
      assert.sameMembers(
        listedSync.map((entry) => entry.path()),
        expected,
      )

      const lister = await op.lister('/', options)
      const blocking = op.listerSync('/', options)
      const paths = []
      const blockingPaths = []
      for (let i = 0; i < expected.length; i++) {
        paths.push((await lister.next()).path())
        blockingPaths.push(blocking.next().path())
      }
      assert.sameMembers(paths, expected)
      assert.sameMembers(blockingPaths, expected)
      assert.isNull(await lister.next())
      assert.isNull(blocking.next())
    })
  }

  for (const field of ['versions', 'deleted']) {
    test(`memory rejects ${field} listings`, async () => {
      const options = { [field]: true }
      const unsupported = { kind: ErrorKind.Unsupported, message: expect.stringContaining(field) }
      await expect(op.list('/', options)).rejects.toMatchObject(unsupported)
      await expect(op.lister('/', options)).rejects.toMatchObject(unsupported)
      expect(() => op.listSync('/', options)).toThrow(expect.objectContaining(unsupported))
      expect(() => op.listerSync('/', options)).toThrow(expect.objectContaining(unsupported))
    })
  }
})
