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

import fs from 'fs'

const files = ['generated.js', 'generated.d.ts']
const runtimeEnums = ['EntryMode', 'ErrorKind', 'LogLevel']
const licenseHeader = `/*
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

`

const configTypeImport = "import type { FromConfigOptions, ServiceConfig } from './config'"

for (const path of files) {
  const original = fs.readFileSync(path, 'utf8')
  let data = original
  if (path === 'generated.d.ts') {
    const eol = data.includes('\r\n') ? '\r\n' : '\n'
    // Runtime enums exist at runtime. TypeScript with isolatedModules cannot use ambient const enums.
    for (const name of runtimeEnums) {
      data = data.replace(`export declare const enum ${name} {`, `export declare enum ${name} {`)
    }
    if (!data.includes(configTypeImport)) {
      data = data.replace(`/* eslint-disable */${eol}`, `/* eslint-disable */${eol}${eol}${configTypeImport}${eol}`)
    }
  }
  if (!data.replace(/\r\n/g, '\n').startsWith(licenseHeader)) {
    const header = data.includes('\r\n') ? licenseHeader.replace(/\n/g, '\r\n') : licenseHeader
    data = header + data
  }
  if (data !== original) {
    fs.writeFileSync(path, data)
  }
}
