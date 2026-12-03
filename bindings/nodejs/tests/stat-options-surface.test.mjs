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

import { Operator } from '../index.mjs'

// `StatOptions` and the stat methods as `generated.d.ts` declares them.
// Callers pass these options as object literals or implement the interface
// structurally, so each member must stay with its type and stay optional, and
// a new member must be added here on purpose.
//
// Each member comes with a value of its type and the core option it sets.
// When core checks a capability for that option, the capability is listed
// too, and a service without it must reject the stat naming the core option.
const FROZEN_MEMBERS = [
  ['version?: string', 'v1', 'version', 'statWithVersion'],
  ['ifMatch?: string', '"etag"', 'if_match', 'statWithIfMatch'],
  ['ifNoneMatch?: string', '"etag"', 'if_none_match', 'statWithIfNoneMatch'],
  ['ifModifiedSince?: string', new Date(0).toISOString(), 'if_modified_since', 'statWithIfModifiedSince'],
  ['ifUnmodifiedSince?: string', '2024-01-01T00:00:00Z', 'if_unmodified_since', 'statWithIfUnmodifiedSince'],
  ['overrideContentType?: string', 'text/plain', 'override_content_type', null],
  ['overrideCacheControl?: string', 'no-cache', 'override_cache_control', null],
  ['overrideContentDisposition?: string', 'attachment', 'override_content_disposition', null],
  ['ifVersionMatch?: string', '7', 'if_version_match', 'statWithIfVersionMatch'],
  ['ifVersionNotMatch?: string', '7', 'if_version_not_match', 'statWithIfVersionNotMatch'],
  // A hint: a service without checksum metadata ignores it.
  ['checksum?: boolean', true, 'checksum', null],
]

const FROZEN_SIGNATURES = [
  'stat(path: string, options?: StatOptions | undefined | null): Promise<Metadata>',
  'statSync(path: string, options?: StatOptions | undefined | null): Metadata',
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

describe('StatOptions keeps its historical surface', () => {
  const op = new Operator('memory')
  const file = 'stat-options-surface'
  op.writeSync(file, 'content')

  test('declares exactly the frozen members', () => {
    assert.sameMembers(
      declared('interface', 'StatOptions'),
      FROZEN_MEMBERS.map(([member]) => member),
    )
  })

  for (const signature of FROZEN_SIGNATURES) {
    test(signature, () => {
      assert.include(declared('declare class', 'Operator'), signature)
    })
  }

  for (const [member, value, coreOption, capability] of FROZEN_MEMBERS) {
    const [, field] = member.match(/^(\w+)\?: /)
    const options = { [field]: value }

    test(member, async () => {
      if (capability === null || op.capability()[capability]) {
        // Both stat methods accept a value of the declared type.
        assert.equal((await op.stat(file, options)).contentLength, 7n)
        assert.equal(op.statSync(file, options).contentLength, 7n)
      } else {
        // The option reaches core as `coreOption`, which this service does
        // not support.
        const unsupported = new RegExp(`^Unsupported \\(permanent\\) at stat\\b.* with the arguments ${coreOption}\\.`)
        await expect(op.stat(file, options)).rejects.toThrowError(unsupported)
        expect(() => op.statSync(file, options)).toThrowError(unsupported)
      }
    })
  }
})
