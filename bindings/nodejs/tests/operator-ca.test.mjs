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

import { execFile, spawn } from 'node:child_process'
import { createPrivateKey, X509Certificate } from 'node:crypto'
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

function child(extraCa, options, script) {
  const env = { ...process.env, NODE_EXTRA_CA_CERTS: extraCa }
  for (const key of Object.keys(env)) {
    if (/^(https?|all|no)_proxy$/i.test(key)) delete env[key]
  }
  const source = `
    const assert = require('node:assert/strict')
    const { Operator } = require('opendal')
    const { endpoint, ca, otherCa, root } = JSON.parse(process.argv[1])
    const open = (options) => new Operator('http', { endpoint, ...options })
    ;(async () => { ${script} })().catch((err) => {
      console.error(err)
      process.exitCode = 1
    })
  `
  return run(process.execPath, ['-e', source, JSON.stringify(options)], { cwd, env, timeout: 20_000 })
}

test('HTTP operators extend platform trust with explicit or process CA certificates', async ({ onTestFinished }) => {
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

  await child(
    undefined,
    { endpoint, ca },
    `
    await assert.rejects(open().stat('untrusted'), { kind: 'Unexpected', message: /reqwest::send/ })
    assert.equal((await open({ 'context.http.ca_path': ca }).stat('explicit')).contentLength, 3n)
    assert.throws(() => open({ 'context.http.ca_path': ca + '.missing' }), { kind: 'ConfigInvalid' })
    await assert.rejects(open().stat('still-untrusted'), { kind: 'Unexpected' })
  `,
  )
  await child(
    ca,
    { endpoint, otherCa },
    `
    delete process.env.NODE_EXTRA_CA_CERTS
    assert.equal((await open().stat('default')).contentLength, 3n)
    assert.equal(Operator.fromUri(endpoint, { 'context.http.timeout': '5s' }).statSync('timeout').contentLength, 3n)
    assert.equal((await open({ 'context.http.ca_path': otherCa }).stat('combined')).contentLength, 3n)
  `,
  )

  await child(
    otherCa,
    { endpoint, ca },
    `
    await assert.rejects(open().stat('unrelated'), { kind: 'Unexpected' })
    assert.equal((await open({ 'context.http.ca_path': ca }).stat('added')).contentLength, 3n)
  `,
  )

  const dir = await mkdtemp(join(tmpdir(), 'opendal-ca-'))
  onTestFinished(() => rm(dir, { recursive: true, force: true }))
  const bundle = join(dir, 'bundle.pem')
  const publicKey = new X509Certificate(cert).publicKey.export({ type: 'spki', format: 'pem' })
  await writeFile(bundle, `# Local roots\n${await readFile(otherCa)}\n${publicKey}\n${await readFile(ca)}`)
  await child(
    bundle,
    { endpoint, ca: bundle },
    `
    require('node:fs').unlinkSync(ca)
    assert.equal((await open({ 'context.http.timeout': '5s' }).stat('bundle')).contentLength, 3n)
  `,
  )
  await writeFile(bundle, `${await readFile(ca)}\n-----BEGIN CERTIFICATE-----\ninvalid!\n-----END CERTIFICATE-----\n`)
  const { stderr } = await child(
    bundle,
    { endpoint },
    `await assert.rejects(open().stat('invalid-bundle'), { kind: 'Unexpected', message: /reqwest::send/ })`,
  )
  expect(stderr).toContain('OpenDAL: ignoring NODE_EXTRA_CA_CERTS: invalid HTTP CA bundle')
  expect(requests).toEqual(['/explicit', '/default', '/timeout', '/combined', '/added', '/bundle'])
})

test('invalid extra CAs warn without breaking memory or fs', async ({ onTestFinished }) => {
  const dir = await mkdtemp(join(tmpdir(), 'opendal-invalid-ca-'))
  onTestFinished(() => rm(dir, { recursive: true, force: true }))
  const invalid = join(dir, 'invalid.pem')
  await writeFile(invalid, '-----BEGIN CERTIFICATE-----\ndummy-not-a-cert\n-----END CERTIFICATE-----\n')
  for (const path of ['', invalid, join(dir, 'missing.pem')]) {
    const { stderr } = await child(
      path,
      { endpoint: 'https://127.0.0.1', ca: invalid, root: dir },
      `
      for (const op of [new Operator('memory'), new Operator('fs', { root })]) {
        await op.write('object', 'ok')
        assert.equal((await op.read('object')).toString(), 'ok')
      }
      assert.throws(() => open({ 'context.http.ca_path': ca }), (err) => {
        assert.equal(err.kind, 'ConfigInvalid')
        assert.match(err.message, /ca_path/)
        assert.ok(!err.message.includes(ca))
        return true
      })
    `,
    )
    const warnings = stderr.split('\n').filter((line) => line.startsWith('OpenDAL:'))
    expect(warnings).toHaveLength(path ? 1 : 0)
    if (path) {
      expect(warnings[0]).toContain('NODE_EXTRA_CA_CERTS')
      expect(warnings[0]).toContain(path === invalid ? 'invalid HTTP CA bundle' : 'HTTP CA bundle does not exist')
      expect(warnings[0]).not.toContain(path)
      expect(warnings[0]).not.toContain('dummy-')
    }
  }
})

test('a broken stderr pipe cannot abort module initialization', async () => {
  const source = `
    const assert = require('node:assert/strict')
    process.env.NODE_EXTRA_CA_CERTS = process.argv[1]
    process.stdin.once('end', () => {
      assert.throws(() => require('node:fs').writeSync(2, 'probe'))
      assert.equal(typeof require('opendal').Operator, 'function')
    }).resume()
  `
  const proc = spawn(process.execPath, ['-e', source, ca + '.missing'], { cwd, timeout: 10000 })
  // Release the child only once the reader is gone.
  proc.stderr.destroy()
  proc.stdin.end()
  expect(await once(proc, 'close')).toEqual([0, null])
})
