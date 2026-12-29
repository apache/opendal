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

import path from 'path'

import dotenv from 'dotenv'

import { assert, beforeAll, beforeEach, describe, expect, test } from 'vitest'
import { Operator, layers } from '../index.mjs'
import { run as runGcs } from './live/gcs.mjs'
import { run as runS3 } from './live/s3.mjs'
import { runner } from './suites/index.mjs'
import { runDeleteMarker } from './suites/listOptions.suite.mjs'
import { runChecksum } from './suites/writeOptions.suite.mjs'
import {
  checkRandomRootEnabled,
  generateRandomRoot,
  loadConfigFromEnv,
  loadTestSchemeFromEnv,
  setupValue,
} from './utils.mjs'

dotenv.config({ path: path.resolve(__dirname, '../.env'), debug: true })
const scheme = loadTestSchemeFromEnv()
const skip = setupValue('OPENDAL_TEST_SKIP')

if (!scheme) {
  if (skip !== undefined) throw new Error('OPENDAL_TEST_SKIP requires OPENDAL_TEST')
  test.skip('Behavior Test requires OPENDAL_TEST', () => {})
} else {
  const config = loadConfigFromEnv(scheme)
  if (checkRandomRootEnabled() && config.root) config.root = generateRandomRoot(config.root)

  const retryLayer = new layers.RetryLayer()
  retryLayer.jitter = true
  retryLayer.maxTimes = 4
  let operator = new Operator(scheme, config).layer(retryLayer.build())
  const overrides = setupValue('OPENDAL_TEST_CAPABILITY_OVERRIDES')
  if (overrides) operator = operator.layer(new layers.CapabilityOverrideLayer(overrides).build())

  describe('Behavior Test', () => {
    const modes = [
      {
        mode: 'async',
        bind: (name) => operator[name].bind(operator),
        // Invoke the operation directly so a synchronous throw fails the test.
        expectError: (call) => expect(call()).rejects,
      },
      {
        mode: 'sync',
        bind: (name) => {
          const method = `${name}Sync`
          return (...args) => {
            const result = operator[method](...args)
            // Shared test bodies await results from both modes.
            assert.notInstanceOf(result, Promise, `${method} returns synchronously`)
            return result
          }
        },
        expectError: expect,
      },
    ]
    if (skip !== undefined) skipCases(skip)
    runner(operator, modes)
    for (const mode of modes) {
      const capability = operator.capability()
      // GCS archives a generation instead of creating a delete marker.
      if (scheme === 'gcs') runGcs(capability, mode)
      else runDeleteMarker(capability, mode)
      if (scheme === 's3') runS3(capability, mode, config.provider)
      else runChecksum(capability, mode)
    }
  })
}

function skipCases(value) {
  const names = new Set()
  for (const entry of value.split(',')) {
    const name = entry.trim().replace(/^behavior::/, '')
    if (!/^[a-zA-Z_]\w*$/.test(name) || names.has(name)) {
      throw new Error('Invalid or duplicate OPENDAL_TEST_SKIP entry: ' + entry)
    }
    names.add(name)
  }

  const selected = new Map()
  beforeAll(({}, suite) => {
    const unknown = new Set(names)
    function visit(tasks, prefix) {
      for (const task of tasks) {
        const name = prefix + task.name.replace(/[^a-zA-Z0-9]+/g, '_').replace(/_$/, '')
        if (task.type === 'suite') visit(task.tasks, name + '_')
        else if (names.has(name)) {
          if (!unknown.delete(name)) throw new Error('Ambiguous OPENDAL_TEST_SKIP case: ' + name)
          selected.set(task, name)
        }
      }
    }
    visit(suite.tasks, '')
    if (unknown.size) throw new Error('Unknown OPENDAL_TEST_SKIP cases: ' + [...unknown].join(', '))
    console.info('OPENDAL_TEST_SKIP:', [...names].join(', '))
  })
  beforeEach(({ task, skip }) => {
    const name = selected.get(task)
    if (name) skip('OPENDAL_TEST_SKIP: ' + name)
  })
}
