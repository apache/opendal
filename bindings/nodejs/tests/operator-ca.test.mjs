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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import { execFile } from 'node:child_process'
import { createPrivateKey } from 'node:crypto'
import { once } from 'node:events'
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { createServer } from 'node:https'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { promisify } from 'node:util'
import { expect, test } from 'vitest'

const run = promisify(execFile)
const cwd = fileURLToPath(new URL('../', import.meta.url))
const fixtures = join(cwd, '../../core/http-transports/reqwest/tests/fixtures')
const ca = join(fixtures, 'ca.pem')
const otherCa = join(fixtures, 'other-ca.pem')

test('only HTTP operators with an explicit CA trust the private endpoint', async ({ onTestFinished }) => {
  const cert = await readFile(join(fixtures, 'loopback.pem'))
  const key = createPrivateKey({
    key: await readFile(join(fixtures, 'server-key.der')),
    format: 'der',
    type: 'pkcs8',
  }).export({ format: 'pem', type: 'pkcs8' })
  const requests = []
  const server = createServer({ cert, key }, (req, res) => {
    requests.push(req.url)
    res.writeHead(200, { 'Content-Length': 3, Connection: 'close' }).end()
  })
  server.listen(0, '127.0.0.1')
  await once(server, 'listening')
  onTestFinished(() => new Promise((resolve) => server.close(resolve)))
  const endpoint = `https://127.0.0.1:${server.address().port}`

  const dir = await mkdtemp(join(tmpdir(), 'opendal-ca-'))
  onTestFinished(() => rm(dir, { recursive: true, force: true }))
  const bundle = join(dir, 'bundle.pem')
  await writeFile(bundle, `# Local roots\n${await readFile(otherCa)}\n${await readFile(ca)}`)

  // Keep proxy settings from routing the loopback requests outside the test.
  const env = { ...process.env }
  for (const key of Object.keys(env)) {
    if (/^(https?|all|no)_proxy$/i.test(key)) delete env[key]
  }
  const source = `
    const assert = require('node:assert/strict')
    const { Operator } = require('opendal')
    const [endpoint, ca, otherCa, bundle] = process.argv.slice(1)
    const open = (options) => new Operator('http', { endpoint, ...options })
    ;(async () => {
      await assert.rejects(open().stat('untrusted'), { kind: 'Unexpected', message: /reqwest::send/ })
      assert.equal((await open({ 'context.http.ca_path': ca }).stat('explicit')).contentLength, 3n)
      const op = Operator.fromUri(endpoint, { 'context.http.ca_path': bundle })
      require('node:fs').unlinkSync(bundle)
      assert.equal(op.statSync('uri').contentLength, 3n)
      await assert.rejects(open({ 'context.http.ca_path': otherCa }).stat('unrelated'), { kind: 'Unexpected' })
      await assert.rejects(open().stat('still-untrusted'), { kind: 'Unexpected' })
      await assert.rejects(Operator.fromUri(endpoint, { 'context.http.timeout': '5s' }).stat('timeout'), {
        kind: 'Unexpected', message: /reqwest::send/,
      })
      assert.throws(() => open({ 'context.http.ca_path': bundle }), { kind: 'ConfigInvalid' })
      assert.throws(() => Operator.fromUri(endpoint, { 'context.http.ca_path': bundle }), (err) => {
        assert.equal(err.kind, 'ConfigInvalid')
        assert.match(err.message, /ca_path/)
        assert.ok(!err.message.includes(bundle))
        return true
      })
    })().catch((err) => {
      console.error(err)
      process.exitCode = 1
    })
  `
  await run(process.execPath, ['-e', source, endpoint, ca, otherCa, bundle], { cwd, env, timeout: 20_000 })
  expect(requests).toEqual(['/explicit', '/uri'])
})
