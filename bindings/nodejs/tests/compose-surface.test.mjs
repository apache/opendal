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

import { readFileSync } from 'node:fs'
import path from 'node:path'

import { assert, describe, expect, test } from 'vitest'

import { Operator, layers } from '../index.mjs'

// `ComposeOptions`, `ComposeSource`, and the compose methods as
// `generated.d.ts` declares them. Callers pass these options as object
// literals or implement the interfaces structurally, so each member must keep
// its type, and a new member must be added here on purpose.
//
// Each `ComposeOptions` member comes with a value of its type and the core
// option that core checks against a capability, or `null` when it checks none.
const FROZEN_OPTIONS = [
  ['cacheControl?: string', 'no-cache', 'cache_control'],
  ['contentType?: string', 'text/plain', 'content_type'],
  ['contentDisposition?: string', 'inline', 'content_disposition'],
  ['contentEncoding?: string', 'gzip', 'content_encoding'],
  ['userMetadata?: Record<string, string>', { key: 'value' }, 'user_metadata'],
  ['ifMatch?: string', '"etag"', 'if_match'],
  ['ifNoneMatch?: string', '"etag"', 'if_none_match'],
  ['ifVersionMatch?: string', '7', 'if_version_match'],
  ['ifVersionNotMatch?: string', '7', 'if_version_not_match'],
  ['ifNotExists?: boolean', true, 'if_not_exists'],
  // Core derives a condition from `ifNotChanged`; its own test below covers it.
  ['ifNotChanged?: Metadata', null, 'if_not_changed'],
  ['concurrent?: number', 4, null],
]

const FROZEN_SOURCE = ['path: string', 'version?: string', 'ifMatch?: string', 'ifNotChanged?: Metadata']

const FROZEN_SIGNATURES = [
  'compose(sources: Array<string | ComposeSource>, to: string, options?: ComposeOptions | undefined | null): Promise<Metadata>',
  'composeSync(sources: Array<string | ComposeSource>, to: string, options?: ComposeOptions | undefined | null): Metadata',
]

const COMPOSES = [
  ['compose', (op, sources, to, options) => op.compose(sources, to, options)],
  ['composeSync', async (op, sources, to, options) => op.composeSync(sources, to, options)],
]

function declared(kind, name) {
  const dts = readFileSync(path.resolve(__dirname, '../generated.d.ts'), 'utf8')
  const body = dts.match(new RegExp(`^export ${kind} ${name} \\{\\n([\\s\\S]*?)^\\}`, 'm'))
  assert.ok(body, `generated.d.ts declares ${kind} ${name}`)
  return body[1]
    .split('\n')
    .filter((line) => /^ {2}\w/.test(line))
    .map((line) => line.trim())
}

describe('compose keeps its surface', () => {
  const op = new Operator('memory')
  // Memory cannot compose. With `compose` advertised, core checks each
  // destination option against its own capability before the service runs.
  const advertised = op.layer(new layers.CapabilityOverrideLayer('compose=true').build())

  test('declares exactly the frozen members', () => {
    assert.sameMembers(
      declared('interface', 'ComposeOptions'),
      FROZEN_OPTIONS.map(([member]) => member),
    )
    assert.sameMembers(declared('interface', 'ComposeSource'), FROZEN_SOURCE)
  })

  for (const signature of FROZEN_SIGNATURES) {
    test(signature, () => {
      assert.include(declared('declare class', 'Operator'), signature)
    })
  }

  for (const [method, compose] of COMPOSES) {
    test(`${method} passes sources and to to core`, async () => {
      await expect(compose(op, ['a', { path: 'b' }], 'to')).rejects.toThrowError(
        /^Unsupported \(permanent\) at compose\b.* with the arguments \./,
      )
      await expect(compose(op, ['a'], 'dir/')).rejects.toThrowError(
        /^IsADirectory \(permanent\) at compose\b.* destination path is a directory/,
      )
      // The service runs once core accepts the options.
      await expect(compose(advertised, ['a'], 'to', { concurrent: 4 })).rejects.toThrowError(
        /^Unsupported \(permanent\) at compose\b.* operation is not supported/,
      )
    })

    for (const [member, value, coreOption] of FROZEN_OPTIONS.filter(
      ([, value, option]) => value !== null && option !== null,
    )) {
      const [, field] = member.match(/^(\w+)\?: /)
      test(`${method} passes ${field} to core as ${coreOption}`, async () => {
        const unsupported = new RegExp(
          `^Unsupported \\(permanent\\) at compose\\b.* with the arguments ${coreOption}\\.`,
        )
        await expect(compose(advertised, ['a'], 'to', { [field]: value })).rejects.toThrowError(unsupported)
      })
    }

    test(`${method} passes ifNotChanged to core`, async () => {
      // Memory metadata has neither a version nor an ETag, so core cannot
      // derive a condition from it.
      const metadata = op.writeSync('file', 'content')
      await expect(compose(advertised, ['a'], 'to', { ifNotChanged: metadata })).rejects.toThrowError(
        /^ConfigInvalid \(permanent\) at compose\b.* if_not_changed requires a version or a non-weak ETag/,
      )
    })

    test(`${method} rejects invalid values before core`, async () => {
      // napi converts the arguments before `compose` returns a promise, so
      // `compose` throws.
      for (const sources of [[1], [{}], [{ path: 'a', ifNotChanged: { etag: '"etag"' } }]]) {
        await expect((async () => compose(op, sources, 'to'))()).rejects.toThrowError(
          'Value is none of these types `String`, `ComposeSource`',
        )
      }
      await expect((async () => compose(op, ['a'], 'to', { ifNotChanged: { etag: '"etag"' } }))()).rejects.toThrowError(
        'Failed to recover `Metadata` type',
      )
      await expect(compose(op, ['a'], 'to', { concurrent: 1.5 })).rejects.toThrowError(
        'concurrent must be an integer between 0 and 4294967295',
      )
    })
  }
})
