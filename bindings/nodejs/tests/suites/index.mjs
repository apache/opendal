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

import { run as AsyncIOTestRun } from './async.suite.mjs'
import { run as ServicesTestRun } from './services.suite.mjs'
import { run as SyncIOTestRun } from './sync.suite.mjs'
import { run as LayerTestRun } from './layer.suite.mjs'
import { run as StatOptionsTestRun } from './statOptions.suite.mjs'
import { run as ReadOptionsTestRun } from './readOptions.suite.mjs'
import { run as ListOptionsTestRun } from './listOptions.suite.mjs'
import { run as ListerTestRun } from './lister.suite.mjs'
import { run as DeleteOptionsTestRun } from './deleteOptions.suite.mjs'
import { run as WriteOptionsTestRun } from './writeOptions.suite.mjs'
import { run as CopyOptionsTestRun } from './copyOptions.suite.mjs'
import { run as RenameOptionsTestRun } from './renameOptions.suite.mjs'
import { run as RestoreOptionsTestRun } from './restoreOptions.suite.mjs'
import { run as ComposeTestRun } from './compose.suite.mjs'

export function runner(operator, modes) {
  const capability = operator.capability()
  const runBothModes = (run) => {
    for (const mode of modes) {
      run(capability, mode)
    }
  }

  AsyncIOTestRun(operator)
  ServicesTestRun(operator)
  SyncIOTestRun(operator)
  LayerTestRun(operator)
  runBothModes(StatOptionsTestRun)
  runBothModes(ReadOptionsTestRun)
  runBothModes(ListOptionsTestRun)
  runBothModes(ListerTestRun)
  runBothModes(DeleteOptionsTestRun)
  runBothModes(WriteOptionsTestRun)
  runBothModes(CopyOptionsTestRun)
  runBothModes(RenameOptionsTestRun)
  runBothModes(RestoreOptionsTestRun)
  runBothModes(ComposeTestRun)
}
