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

import { assert, describe, expect } from 'vitest'
import { Operator, layers } from '../../index.mjs'
import { checkRandomRootEnabled, generateRandomRoot, loadConfigFromEnv } from '../utils.mjs'

import { run as AsyncIOTestRun } from './async.suite.mjs'
import { run as ServicesTestRun } from './services.suite.mjs'
import { run as SyncIOTestRun } from './sync.suite.mjs'
import { run as LayerTestRun } from './layer.suite.mjs'
import { run as StatOptionsTestRun } from './statOptions.suite.mjs'
import { run as ReadOptionsTestRun } from './readOptions.suite.mjs'
import { run as ListOptionsTestRun } from './listOptions.suite.mjs'
import { run as AsyncListerTestRun } from './asyncLister.suite.mjs'
import { run as SyncListerTestRun } from './syncLister.suite.mjs'
import { run as DeleteOptionsTestRun } from './deleteOptions.suite.mjs'
import { run as WriteOptionsTestRun } from './writeOptions.suite.mjs'
import { run as CopyOptionsTestRun } from './copyOptions.suite.mjs'
import { run as RenameOptionsTestRun } from './renameOptions.suite.mjs'
import { run as RestoreOptionsTestRun } from './restoreOptions.suite.mjs'
import { run as ComposeTestRun } from './compose.suite.mjs'

export function runner(testName, scheme) {
  if (!scheme) {
    console.warn('The scheme is empty. Test will be skipped.')
    return
  }

  const config = loadConfigFromEnv(scheme)

  if (checkRandomRootEnabled()) {
    if (config.root) {
      config.root = generateRandomRoot(config.root)
    } else {
      console.warn("The root is not set. Won't generate random root.")
    }
  }

  let operator = scheme ? new Operator(scheme, config) : null

  let retryLayer = new layers.RetryLayer()
  retryLayer.jitter = true
  retryLayer.maxTimes = 4

  operator = operator.layer(retryLayer.build())
  if (process.env.OPENDAL_TEST_CAPABILITY_OVERRIDES) {
    operator = operator.layer(new layers.CapabilityOverrideLayer(process.env.OPENDAL_TEST_CAPABILITY_OVERRIDES).build())
  }

  describe.skipIf(!operator)(testName, () => {
    const capability = operator.capability()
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
    const runBothModes = (run, scheme) => {
      for (const mode of modes) {
        run(capability, mode, scheme)
      }
    }

    AsyncIOTestRun(operator)
    ServicesTestRun(operator)
    SyncIOTestRun(operator)
    LayerTestRun(operator)
    runBothModes(StatOptionsTestRun)
    runBothModes(ReadOptionsTestRun)
    runBothModes(ListOptionsTestRun, scheme)
    AsyncListerTestRun(operator)
    SyncListerTestRun(operator)
    runBothModes(DeleteOptionsTestRun)
    runBothModes(WriteOptionsTestRun, scheme)
    runBothModes(CopyOptionsTestRun)
    runBothModes(RenameOptionsTestRun)
    runBothModes(RestoreOptionsTestRun)
    runBothModes(ComposeTestRun, scheme)
  })
}
