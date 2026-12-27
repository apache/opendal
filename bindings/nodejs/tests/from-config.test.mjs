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

import assert from 'node:assert/strict'
import { execFile } from 'node:child_process'
import { createPrivateKey } from 'node:crypto'
import { once } from 'node:events'
import { mkdtemp, readFile, rm } from 'node:fs/promises'
import { createServer as createHttpServer } from 'node:http'
import { createServer as createHttpsServer } from 'node:https'
import { createRequire } from 'node:module'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { promisify } from 'node:util'
import ts from 'typescript'
import { describe, expect, test } from 'vitest'

import { ErrorKind, isOpenDALError, Operator } from 'opendal'

const runChild = promisify(execFile)
const require = createRequire(import.meta.url)
const cjs = require('opendal')
const packageDirectory = fileURLToPath(new URL('../', import.meta.url))
const tlsFixtures = path.join(packageDirectory, '../../rust/http-transports/reqwest/tests/fixtures')

function typeCheckModule(fileName, source, extraOptions = {}) {
  const virtualFile = path.join(packageDirectory, fileName)
  const options = {
    module: ts.ModuleKind.NodeNext,
    moduleResolution: ts.ModuleResolutionKind.NodeNext,
    target: ts.ScriptTarget.ES2022,
    strict: true,
    noEmit: true,
    types: ['node'],
    ...extraOptions,
  }
  const baseHost = ts.createCompilerHost(options)
  const canonicalVirtualFile = baseHost.getCanonicalFileName(path.resolve(virtualFile))
  const isVirtual = (candidate) => baseHost.getCanonicalFileName(path.resolve(candidate)) === canonicalVirtualFile
  const host = {
    ...baseHost,
    getCurrentDirectory: () => packageDirectory,
    fileExists: (candidate) => (isVirtual(candidate) ? true : baseHost.fileExists(candidate)),
    readFile: (candidate) => (isVirtual(candidate) ? source : baseHost.readFile(candidate)),
    getSourceFile: (candidate, languageVersion, onError, shouldCreateNewSourceFile) =>
      isVirtual(candidate)
        ? ts.createSourceFile(candidate, source, languageVersion)
        : baseHost.getSourceFile(candidate, languageVersion, onError, shouldCreateNewSourceFile),
    writeFile: () => {},
  }
  const program = ts.createProgram([virtualFile], options, host)
  return ts.getPreEmitDiagnostics(program)
}

function invalidArg(pattern) {
  return (err) => {
    assert.ok(err instanceof Error)
    assert.equal(err.code, 'InvalidArg')
    assert.equal(isOpenDALError(err), false)
    if (pattern) {
      assert.match(err.message, pattern)
    }
    return true
  }
}

function storageError(kind) {
  return (err) => {
    assert.ok(err instanceof Error)
    assert.equal(isOpenDALError(err), true)
    assert.equal(err.kind, kind)
    return true
  }
}

function cleanProxyEnv() {
  const proxyVariables = new Set(['http_proxy', 'https_proxy', 'all_proxy', 'no_proxy'])
  return Object.fromEntries(Object.entries(process.env).filter(([key]) => !proxyVariables.has(key.toLowerCase())))
}

describe('Operator.fromConfig TypeScript types', () => {
  test('accepts valid ServiceConfig, ContextConfig, LayerConfig, and FromConfigOptions', () => {
    const validSource = `
      import {
        Operator,
        type CapabilityOverrideLayerConfig,
        type ConcurrentLimitLayerConfig,
        type ContextConfig,
        type FromConfigOptions,
        type FsConfig,
        type GcsConfig,
        type HttpConfig,
        type HttpContextConfig,
        type LayerConfig,
        type MemoryConfig,
        type MiniMokaConfig,
        type RedisConfig,
        type RetryLayerConfig,
        type S3Config,
        type ServiceConfig,
        type ThrottleLayerConfig,
        type TimeoutLayerConfig,
      } from 'opendal'

      const memory: MemoryConfig = { scheme: 'memory', root: '/sub' }
      const fsCfg: FsConfig = { scheme: 'fs', root: '/tmp/data', atomicWriteDir: '/tmp/atomic' }
      const s3Cfg: S3Config = {
        scheme: 's3',
        bucket: 'my-bucket',
        region: 'us-east-1',
        enableVirtualHostStyle: true,
        assumeRoleDurationSeconds: 900,
        assumeRoleSessionTags: { env: 'prod', team: 'storage' },
      }
      const gcsCfg: GcsConfig = { scheme: 'gcs', bucket: 'my-gcs-bucket' }
      const httpCfg: HttpConfig = { scheme: 'http', endpoint: 'https://example.com' }
      const mokaCfg: MiniMokaConfig = { scheme: 'mini-moka', timeToLive: 5000, timeToIdle: 30000 }
      const redisCfg: RedisConfig = { scheme: 'redis', endpoint: 'tcp://127.0.0.1:6379' }

      const httpContext: HttpContextConfig = {
        caPath: '/etc/ssl/ca.pem',
        proxy: 'http://127.0.0.1:8080',
        noProxy: ['127.0.0.1', 'localhost'],
        connectTimeout: 500,
        readTimeout: 1000,
        timeout: 5000,
        userAgent: 'opendal-test/1.0',
      }
      const context: ContextConfig = { http: httpContext }

      const capLayer: CapabilityOverrideLayerConfig = {
        name: 'capability_override',
        overrides: 'write_with_if_not_exists=false',
      }
      const limitLayer: ConcurrentLimitLayerConfig = {
        name: 'concurrent_limit',
        permits: 16,
        readPermits: 8,
        writePermits: 4,
        listPermits: 2,
        httpPermits: 16,
      }
      const retryLayer: RetryLayerConfig = {
        name: 'retry',
        jitter: true,
        factor: 2,
        minDelay: 100,
        maxDelay: 5000,
        maxTimes: 3,
      }
      const throttleLayer: ThrottleLayerConfig = {
        name: 'throttle',
        bandwidth: 1024 * 1024,
        burst: 64 * 1024,
      }
      const timeoutLayer: TimeoutLayerConfig = {
        name: 'timeout',
        timeout: 10000,
        ioTimeout: 3000,
      }

      const layers: readonly LayerConfig[] = [
        capLayer,
        limitLayer,
        timeoutLayer,
        retryLayer,
        throttleLayer,
      ] as const

      const options: FromConfigOptions = { context, layers }
      const unionConfig: ServiceConfig = s3Cfg

      const op1: Operator = Operator.fromConfig(memory)
      const op2: Operator = Operator.fromConfig(fsCfg, undefined)
      const op3: Operator = Operator.fromConfig(unionConfig, options)
      const op4: Operator = Operator.fromConfig(gcsCfg, null)
      const op5: Operator = Operator.fromConfig(httpCfg, { context: { http: { timeout: 2500 } } })
      const op6: Operator = Operator.fromConfig(mokaCfg, { layers: [{ name: 'timeout', timeout: 1000 }] })
      const op7: Operator = Operator.fromConfig(redisCfg)

      void [op1, op2, op3, op4, op5, op6, op7]
    `

    const diagnostics = typeCheckModule('__from_config_valid__.mts', validSource, {
      isolatedModules: true,
    })
    expect(diagnostics.map((d) => ts.flattenDiagnosticMessageText(d.messageText, '\n'))).toEqual([])
  })

  test.for([
    ['unknown scheme', `Operator.fromConfig({ scheme: 'unknown-service' })`],
    ['missing scheme', `Operator.fromConfig({ bucket: 'my-bucket' })`],
    ['missing required s3 bucket', `Operator.fromConfig({ scheme: 's3', region: 'us-east-1' })`],
    ['missing required gcs bucket', `Operator.fromConfig({ scheme: 'gcs' })`],
    ['missing required azblob container', `Operator.fromConfig({ scheme: 'azblob' })`],
    ['unknown service field', `Operator.fromConfig({ scheme: 'memory', unknownField: 'x' })`],
    ['snake_case service field', `Operator.fromConfig({ scheme: 's3', bucket: 'b', access_key_id: 'k' })`],
    ['wrong service field type', `Operator.fromConfig({ scheme: 's3', bucket: 123 })`],
    ['wrong boolean field type', `Operator.fromConfig({ scheme: 's3', bucket: 'b', enableVirtualHostStyle: 'true' })`],
    ['wrong map value type', `Operator.fromConfig({ scheme: 's3', bucket: 'b', assumeRoleSessionTags: { env: 1 } })`],
    [
      'missing capability_override overrides',
      `Operator.fromConfig({ scheme: 'memory' }, { layers: [{ name: 'capability_override' }] })`,
    ],
    [
      'missing concurrent_limit permits',
      `Operator.fromConfig({ scheme: 'memory' }, { layers: [{ name: 'concurrent_limit' }] })`,
    ],
    [
      'missing throttle burst',
      `Operator.fromConfig({ scheme: 'memory' }, { layers: [{ name: 'throttle', bandwidth: 1024 }] })`,
    ],
    [
      'missing throttle bandwidth',
      `Operator.fromConfig({ scheme: 'memory' }, { layers: [{ name: 'throttle', burst: 1024 }] })`,
    ],
    ['unknown layer name', `Operator.fromConfig({ scheme: 'memory' }, { layers: [{ name: 'not_a_layer' }] })`],
    [
      'logging layer excluded from LayerConfig',
      `Operator.fromConfig({ scheme: 'memory' }, { layers: [{ name: 'logging' }] })`,
    ],
    ['string service duration', `Operator.fromConfig({ scheme: 'mini-moka', timeToIdle: '30s' })`],
    [
      'string http timeout duration',
      `Operator.fromConfig({ scheme: 'memory' }, { context: { http: { timeout: '5s' } } })`,
    ],
    [
      'string retry delay duration',
      `Operator.fromConfig({ scheme: 'memory' }, { layers: [{ name: 'retry', minDelay: '100ms' }] })`,
    ],
    [
      'string timeout layer duration',
      `Operator.fromConfig({ scheme: 'memory' }, { layers: [{ name: 'timeout', ioTimeout: '2s' }] })`,
    ],
    [
      'wrong noProxy type',
      `Operator.fromConfig({ scheme: 'memory' }, { context: { http: { noProxy: 'localhost' } } })`,
    ],
    ['wrong http timeout type', `Operator.fromConfig({ scheme: 'memory' }, { context: { http: { timeout: true } } })`],
    ['unknown fromConfig option key', `Operator.fromConfig({ scheme: 'memory' }, { layer: [{ name: 'retry' }] })`],
  ])('rejects invalid TypeScript usage: %s', ([name, snippet]) => {
    const source = `import { Operator } from 'opendal'\nvoid ${snippet}\n`
    const diagnostics = typeCheckModule(`__from_config_invalid_${name.replace(/\W+/g, '_')}__.mts`, source)
    expect(diagnostics.length, `expected type error for ${name}`).toBeGreaterThan(0)
  })
})

describe('Operator.fromConfig runtime behavior', () => {
  test('creates memory and fs operators in ESM and CJS while preserving existing constructors', async ({
    onTestFinished,
  }) => {
    const mem = Operator.fromConfig({ scheme: 'memory', root: '/sub' })
    await mem.write('hello.txt', 'from-config')
    expect((await mem.read('hello.txt')).toString()).toBe('from-config')
    expect(mem.readSync('hello.txt').toString()).toBe('from-config')

    // Null-prototype objects and explicit undefined optional fields are accepted.
    const nullProto = Object.assign(Object.create(null), { scheme: 'memory', root: undefined })
    const mem2 = cjs.Operator.fromConfig(nullProto, {
      context: { http: undefined },
      layers: [{ name: 'retry', maxTimes: undefined }],
    })
    mem2.writeSync('null-proto.txt', 'ok')
    expect(mem2.readSync('null-proto.txt').toString()).toBe('ok')

    const dir = await mkdtemp(path.join(tmpdir(), 'opendal-from-config-fs-'))
    onTestFinished(() => rm(dir, { recursive: true, force: true }))
    const fsOp = Operator.fromConfig({ scheme: 'fs', root: dir })
    await fsOp.write('nested/file.txt', 'disk-data')
    expect((await fsOp.stat('nested/file.txt')).contentLength).toBe(9n)
    expect(fsOp.readSync('nested/file.txt').toString()).toBe('disk-data')

    // Existing constructors remain backwards-compatible.
    const legacy = new Operator('memory')
    legacy.writeSync('legacy.txt', 'old')
    expect(legacy.readSync('legacy.txt').toString()).toBe('old')
    const uriOp = Operator.fromUri('memory://localhost/')
    uriOp.writeSync('uri.txt', 'uri')
    expect(uriOp.readSync('uri.txt').toString()).toBe('uri')
  })

  test('ignores inherited enumerable properties from Object.prototype', () => {
    Object.defineProperty(Object.prototype, '__opendalPolluted', {
      value: { unexpected: true },
      enumerable: true,
      configurable: true,
    })
    let content
    try {
      const op = Operator.fromConfig({ scheme: 'memory' }, { context: { http: {} }, layers: [{ name: 'retry' }] })
      op.writeSync('clean.txt', 'ok')
      content = op.readSync('clean.txt').toString()
    } finally {
      delete Object.prototype.__opendalPolluted
    }
    expect(content).toBe('ok')
  })

  test('lowers booleans, numbers, durations, arrays, and JSON map fields', () => {
    const s3 = Operator.fromConfig({
      scheme: 's3',
      bucket: 'typed-bucket',
      region: 'us-east-1',
      endpoint: 'http://127.0.0.1:9000',
      skipSignature: true,
      disableConfigLoad: true,
      disableEc2Metadata: true,
      enableVirtualHostStyle: false,
      assumeRoleDurationSeconds: 900,
      assumeRoleSessionTags: {
        env: 'prod',
        special: 'quote"slash\\line\nctrl\u0001',
        unicode: 'café',
      },
    })
    expect(s3.capability().read).toBe(true)

    const emptyMapS3 = Operator.fromConfig({
      scheme: 's3',
      bucket: 'typed-bucket',
      region: 'us-east-1',
      disableConfigLoad: true,
      disableEc2Metadata: true,
      assumeRoleSessionTags: {},
    })
    expect(emptyMapS3.capability().read).toBe(true)

    // Invalid JSON string passed directly to a map field reaches core validation.
    assert.throws(
      () =>
        Operator.fromConfig({
          scheme: 's3',
          bucket: 'typed-bucket',
          region: 'us-east-1',
          disableConfigLoad: true,
          disableEc2Metadata: true,
          assumeRoleSessionTags: 'not-json',
        }),
      storageError(ErrorKind.ConfigInvalid),
    )
  })

  test('applies all declarative layers including capability_override and throttle', async () => {
    const overridden = Operator.fromConfig(
      { scheme: 'memory' },
      {
        layers: [
          {
            name: 'capability_override',
            overrides: 'write_with_if_not_exists=false,file_and_dir_coexist=false',
          },
          {
            name: 'concurrent_limit',
            permits: 8,
            readPermits: 4,
            writePermits: 4,
            listPermits: 2,
            httpPermits: 8,
          },
          { name: 'timeout', timeout: 5000, ioTimeout: 2000 },
          { name: 'retry', jitter: true, factor: 1.5, minDelay: 10, maxDelay: 1000, maxTimes: 2 },
        ],
      },
    )
    expect(overridden.capability().writeWithIfNotExists).toBe(false)
    expect(overridden.hints().fileAndDirCoexist).toBe(false)
    await overridden.write('layered.txt', 'hello')
    expect((await overridden.read('layered.txt')).toString()).toBe('hello')

    // Throttle layer enforces burst size on writes.
    const throttled = Operator.fromConfig(
      { scheme: 'memory' },
      { layers: [{ name: 'throttle', bandwidth: 1024, burst: 8 }] },
    )
    await throttled.write('small.txt', '12345678')
    await assert.rejects(throttled.write('large.txt', '123456789'), storageError(ErrorKind.RateLimited))

    // Empty layers array and null/undefined options are no-ops.
    expect(Operator.fromConfig({ scheme: 'memory' }, { layers: [] }).capability().read).toBe(true)
    expect(Operator.fromConfig({ scheme: 'memory' }, null).capability().read).toBe(true)
    expect(Operator.fromConfig({ scheme: 'memory' }, undefined).capability().read).toBe(true)
  })

  test('validates argument shapes, value types, duplicates, and options keys with InvalidArg', () => {
    class CustomConfig {
      scheme = 'memory'
    }

    for (const badConfig of [
      null,
      undefined,
      'memory',
      42,
      ['memory'],
      new Date(),
      new Map([['scheme', 'memory']]),
      Buffer.from('memory'),
      new CustomConfig(),
    ]) {
      assert.throws(() => Operator.fromConfig(badConfig), invalidArg(/plain object/))
    }

    assert.throws(() => Operator.fromConfig({}), invalidArg(/missing.*scheme/))
    assert.throws(() => Operator.fromConfig({ scheme: undefined }), invalidArg(/missing.*scheme/))
    assert.throws(() => Operator.fromConfig({ scheme: null }), invalidArg(/'scheme' must be a string/))
    assert.throws(() => Operator.fromConfig({ scheme: 123 }), invalidArg(/'scheme' must be a string/))
    assert.throws(() => Operator.fromConfig({ scheme: '   ' }), invalidArg(/must not be empty/))
    assert.throws(() => Operator.fromConfig({ scheme: 'memory', SCHEME: 'fs' }), invalidArg(/scheme/))
    for (const uriScheme of [
      'http://127.0.0.1:8080/A_B/',
      'memory://localhost/',
      's3://bucket/path?region=us-east-1',
      'http:example.com',
      'fs/root',
    ]) {
      assert.throws(() => Operator.fromConfig({ scheme: uriScheme }), invalidArg(/Operator\.fromUri/))
    }

    // Invalid field values.
    assert.throws(() => Operator.fromConfig({ scheme: 'memory', root: null }), invalidArg(/unsupported/))
    assert.throws(() => Operator.fromConfig({ scheme: 'memory', root: { a: 'b' } }), invalidArg(/map-valued/))
    assert.throws(() => Operator.fromConfig({ scheme: 'memory', context: { http: {} } }), invalidArg(/map-valued/))
    assert.throws(
      () => Operator.fromConfig({ scheme: 'memory', layers: [{ name: 'retry' }] }),
      invalidArg(/map-valued/),
    )
    assert.throws(
      () => Operator.fromConfig({ scheme: 's3', bucket: 'b', assumeRoleDurationSeconds: Number.NaN }),
      invalidArg(/finite/),
    )
    assert.throws(
      () => Operator.fromConfig({ scheme: 's3', bucket: 'b', assumeRoleDurationSeconds: Number.POSITIVE_INFINITY }),
      invalidArg(/finite/),
    )
    assert.throws(
      () => Operator.fromConfig({ scheme: 's3', bucket: 'b', assumeRoleSessionTags: { env: 1 } }),
      invalidArg(/string keys to string values/),
    )
    assert.throws(
      () => Operator.fromConfig({ scheme: 's3', bucket: 'b', assumeRoleSessionTags: { env: undefined } }),
      invalidArg(/string keys to string values/),
    )
    assert.throws(
      () => Operator.fromConfig({ scheme: 's3', bucket: 'b', assumeRoleSessionTags: 123 }),
      invalidArg(/map config value/),
    )
    assert.throws(
      () => Operator.fromConfig({ scheme: 's3', bucket: 'b', accessKeyId: 'a', access_key_id: 'b' }),
      invalidArg(/duplicate/),
    )

    // Invalid options, context, and layers shapes.
    assert.throws(() => Operator.fromConfig({ scheme: 'memory' }, 'invalid'), invalidArg(/plain object/))
    assert.throws(() => Operator.fromConfig({ scheme: 'memory' }, []), invalidArg(/plain object/))
    assert.throws(() => Operator.fromConfig({ scheme: 'memory' }, { layer: [] }), invalidArg(/unknown option 'layer'/))
    assert.throws(() => Operator.fromConfig({ scheme: 'memory' }, { context: null }), invalidArg(/plain object/))
    assert.throws(
      () => Operator.fromConfig({ scheme: 'memory' }, { context: { http: null } }),
      invalidArg(/plain object/),
    )
    assert.throws(
      () => Operator.fromConfig({ scheme: 'memory' }, { context: { http: { userAgent: 'a', user_agent: 'b' } } }),
      invalidArg(/duplicate/),
    )
    assert.throws(
      () => Operator.fromConfig({ scheme: 'memory' }, { context: { http: { timeout: true } } }),
      invalidArg(/finite number of milliseconds/),
    )
    assert.throws(
      () => Operator.fromConfig({ scheme: 'memory' }, { context: { http: { timeout: '5s' } } }),
      invalidArg(/finite number of milliseconds/),
    )
    assert.throws(
      () => Operator.fromConfig({ scheme: 'memory' }, { layers: [{ name: 'retry', minDelay: '100ms' }] }),
      invalidArg(/finite number of milliseconds/),
    )
    assert.throws(
      () => Operator.fromConfig({ scheme: 'memory' }, { layers: [{ name: 'timeout', ioTimeout: '2s' }] }),
      invalidArg(/finite number of milliseconds/),
    )
    assert.throws(
      () => Operator.fromConfig({ scheme: 'memory' }, { context: { http: { timeout: 1e20 } } }),
      invalidArg(/out of range/),
    )
    assert.throws(
      () =>
        Operator.fromConfig(
          { scheme: 'memory' },
          { context: { http: { proxy: 'http://127.0.0.1:8080', noProxy: [['localhost']] } } },
        ),
      invalidArg(/nested arrays/),
    )
    assert.throws(() => Operator.fromConfig({ scheme: 'memory' }, { layers: null }), invalidArg(/must be an array/))
    assert.throws(() => Operator.fromConfig({ scheme: 'memory' }, { layers: 'retry' }), invalidArg(/must be an array/))
    assert.throws(() => Operator.fromConfig({ scheme: 'memory' }, { layers: ['retry'] }), invalidArg(/plain object/))
    assert.throws(() => Operator.fromConfig({ scheme: 'memory' }, { layers: [{}] }), invalidArg(/missing.*'name'/))
    assert.throws(
      () => Operator.fromConfig({ scheme: 'memory' }, { layers: [{ name: 42 }] }),
      invalidArg(/must be a string/),
    )
    assert.throws(
      () => Operator.fromConfig({ scheme: 'memory' }, { layers: [{ name: '  ' }] }),
      invalidArg(/non-empty/),
    )
    assert.throws(
      () => Operator.fromConfig({ scheme: 'memory' }, { layers: [{ name: 'timeout,retry' }] }),
      invalidArg(/non-empty/),
    )
    assert.throws(
      () => Operator.fromConfig({ scheme: 'memory' }, { layers: [{ name: 'retry', NAME: 'timeout' }] }),
      invalidArg(/lowercase 'name'/),
    )
    assert.throws(
      () => Operator.fromConfig({ scheme: 'memory' }, { layers: [{ name: 'retry', maxTimes: 1, max_times: 2 }] }),
      invalidArg(/duplicate/),
    )
  })

  test('propagates OpenDAL core Unsupported and ConfigInvalid errors', () => {
    assert.throws(() => Operator.fromConfig({ scheme: 'does-not-exist' }), storageError(ErrorKind.Unsupported))
    assert.throws(() => Operator.fromConfig({ scheme: 'fs' }), storageError(ErrorKind.ConfigInvalid))
    assert.throws(() => Operator.fromConfig({ scheme: 'http' }), storageError(ErrorKind.ConfigInvalid))
    assert.throws(
      () => Operator.fromConfig({ scheme: 'memory' }, { layers: [{ name: 'no_such_layer' }] }),
      storageError(ErrorKind.Unsupported),
    )
    assert.throws(
      () => Operator.fromConfig({ scheme: 'memory' }, { context: { no_such_ctx: { key: 'val' } } }),
      storageError(ErrorKind.Unsupported),
    )
    assert.throws(
      () => Operator.fromConfig({ scheme: 'memory' }, { layers: [{ name: 'retry' }, { name: 'retry' }] }),
      storageError(ErrorKind.ConfigInvalid),
    )
    assert.throws(
      () =>
        Operator.fromConfig(
          { scheme: 'memory' },
          { layers: [{ name: 'capability_override', overrides: 'shared=maybe' }] },
        ),
      storageError(ErrorKind.ConfigInvalid),
    )
    assert.throws(
      () => Operator.fromConfig({ scheme: 'memory' }, { layers: [{ name: 'concurrent_limit', permits: 0 }] }),
      storageError(ErrorKind.ConfigInvalid),
    )
    assert.throws(
      () => Operator.fromConfig({ scheme: 'memory' }, { layers: [{ name: 'throttle', bandwidth: 0, burst: 1024 }] }),
      storageError(ErrorKind.ConfigInvalid),
    )
    assert.throws(
      () => Operator.fromConfig({ scheme: 'memory' }, { layers: [{ name: 'throttle', bandwidth: 1024 }] }),
      storageError(ErrorKind.ConfigInvalid),
    )
    assert.throws(
      () => Operator.fromConfig({ scheme: 'memory' }, { layers: [{ name: 'retry', factor: 0.5 }] }),
      storageError(ErrorKind.ConfigInvalid),
    )
    assert.throws(
      () => Operator.fromConfig({ scheme: 'memory' }, { layers: [{ name: 'retry', minDelay: 0 }] }),
      storageError(ErrorKind.ConfigInvalid),
    )
    assert.throws(
      () => Operator.fromConfig({ scheme: 'memory' }, { layers: [{ name: 'timeout', timeout: -10 }] }),
      storageError(ErrorKind.ConfigInvalid),
    )
    assert.throws(
      () => Operator.fromConfig({ scheme: 'memory' }, { context: { http: { timeout: 0 } } }),
      storageError(ErrorKind.ConfigInvalid),
    )
    assert.throws(
      () => Operator.fromConfig({ scheme: 'memory' }, { context: { http: { noProxy: [] } } }),
      storageError(ErrorKind.ConfigInvalid),
    )
    assert.throws(
      () => Operator.fromConfig({ scheme: 'memory' }, { context: { http: { noProxy: ['localhost'] } } }),
      storageError(ErrorKind.ConfigInvalid),
    )
  })
})

describe('Operator.fromConfig HTTP context and layer ordering', () => {
  test('applies context.http proxy, noProxy, and userAgent settings', async ({ onTestFinished }) => {
    const startServer = async (length) => {
      const requests = []
      const server = createHttpServer((req, res) => {
        requests.push({ method: req.method, url: req.url, userAgent: req.headers['user-agent'] })
        res.writeHead(200, { 'Content-Length': length, Connection: 'close' }).end()
      })
      server.listen(0, '127.0.0.1')
      await once(server, 'listening')
      onTestFinished(() => new Promise((resolve) => server.close(resolve)))
      return { url: `http://127.0.0.1:${server.address().port}`, requests }
    }

    const origin = await startServer(3)
    const proxy = await startServer(7)

    const script = `
      const assert = require('node:assert/strict')
      const { Operator } = require('opendal')
      const [originUrl, proxyUrl] = process.argv.slice(1)
      const base = {
        scheme: 's3',
        bucket: 'ctx-test',
        endpoint: originUrl,
        region: 'us-west-2',
        skipSignature: true,
        disableConfigLoad: true,
        disableEc2Metadata: true,
      }
      const proxied = Operator.fromConfig(base, {
        context: {
          http: {
            proxy: proxyUrl,
            userAgent: 'opendal-from-config/1.0',
            connectTimeout: 5000,
            readTimeout: 5000,
            timeout: 10000,
          },
        },
      })
      const bypassed = Operator.fromConfig(base, {
        context: {
          http: {
            proxy: proxyUrl,
            noProxy: ['127.0.0.1'],
            userAgent: 'opendal-bypass/1.0',
          },
        },
      })
      ;(async () => {
        assert.equal((await proxied.stat('via-proxy')).contentLength, 7n)
        assert.equal(bypassed.statSync('direct-bypass').contentLength, 3n)
      })().catch((err) => {
        console.error(err)
        process.exitCode = 1
      })
    `

    await runChild(process.execPath, ['-e', script, origin.url, proxy.url], {
      cwd: packageDirectory,
      env: cleanProxyEnv(),
      timeout: 20_000,
    })

    expect(proxy.requests).toEqual([
      { method: 'HEAD', url: `${origin.url}/ctx-test/via-proxy`, userAgent: 'opendal-from-config/1.0' },
    ])
    expect(origin.requests).toEqual([
      { method: 'HEAD', url: '/ctx-test/direct-bypass', userAgent: 'opendal-bypass/1.0' },
    ])
  })

  test('applies context.http caPath to trust a private CA', async ({ onTestFinished }) => {
    const cert = await readFile(path.join(tlsFixtures, 'loopback.pem'))
    const key = createPrivateKey({
      key: await readFile(path.join(tlsFixtures, 'server-key.der')),
      format: 'der',
      type: 'pkcs8',
    }).export({ format: 'pem', type: 'pkcs8' })
    const ca = path.join(tlsFixtures, 'ca.pem')

    const requests = []
    const server = createHttpsServer({ cert, key }, (req, res) => {
      requests.push(req.url)
      res.writeHead(200, { 'Content-Length': 4, Connection: 'close' }).end()
    })
    server.listen(0, '127.0.0.1')
    await once(server, 'listening')
    onTestFinished(() => new Promise((resolve) => server.close(resolve)))
    const endpoint = `https://127.0.0.1:${server.address().port}`

    const script = `
      const assert = require('node:assert/strict')
      const { ErrorKind, Operator } = require('opendal')
      const [endpoint, ca] = process.argv.slice(1)
      ;(async () => {
        const untrusted = Operator.fromConfig({ scheme: 'http', endpoint })
        await assert.rejects(untrusted.stat('no-ca'), { kind: ErrorKind.Unexpected })

        const trusted = Operator.fromConfig({ scheme: 'http', endpoint }, { context: { http: { caPath: ca } } })
        assert.equal((await trusted.stat('with-ca')).contentLength, 4n)
      })().catch((err) => {
        console.error(err)
        process.exitCode = 1
      })
    `

    await runChild(process.execPath, ['-e', script, endpoint, ca], {
      cwd: packageDirectory,
      env: cleanProxyEnv(),
      timeout: 20_000,
    })
    expect(requests).toEqual(['/with-ca'])
  })

  test('applies layers from innermost to outermost: [timeout, retry] retries timeouts while [retry, timeout] does not', async ({
    onTestFinished,
  }) => {
    const startFlakySlowServer = async () => {
      const requests = []
      const timers = new Set()
      const server = createHttpServer((req, res) => {
        requests.push(req.url)
        if (requests.length === 1) {
          const timer = setTimeout(() => {
            timers.delete(timer)
            if (!res.destroyed) {
              res.writeHead(200, { 'Content-Length': 5, Connection: 'close' }).end()
            }
          }, 400)
          timers.add(timer)
          return
        }
        res.writeHead(200, { 'Content-Length': 5, Connection: 'close' }).end()
      })
      server.listen(0, '127.0.0.1')
      await once(server, 'listening')
      onTestFinished(async () => {
        for (const timer of timers) {
          clearTimeout(timer)
        }
        server.closeAllConnections?.()
        await new Promise((resolve) => server.close(resolve))
      })
      return { url: `http://127.0.0.1:${server.address().port}`, requests }
    }

    const retryWrapsTimeout = await startFlakySlowServer()
    const timeoutWrapsRetry = await startFlakySlowServer()

    const script = `
      const assert = require('node:assert/strict')
      const { Operator } = require('opendal')
      const [retryOuterUrl, timeoutOuterUrl] = process.argv.slice(1)
      ;(async () => {
        const opRetryOuter = Operator.fromConfig(
          { scheme: 'http', endpoint: retryOuterUrl },
          {
            layers: [
              { name: 'timeout', timeout: 80 },
              { name: 'retry', maxTimes: 2, minDelay: 1, maxDelay: 5 },
            ],
          },
        )
        assert.equal((await opRetryOuter.stat('ordered')).contentLength, 5n)

        const opTimeoutOuter = Operator.fromConfig(
          { scheme: 'http', endpoint: timeoutOuterUrl },
          {
            layers: [
              { name: 'retry', maxTimes: 2, minDelay: 1, maxDelay: 5 },
              { name: 'timeout', timeout: 80 },
            ],
          },
        )
        await assert.rejects(opTimeoutOuter.stat('ordered'), /timeout/i)
      })().catch((err) => {
        console.error(err)
        process.exitCode = 1
      })
    `

    await runChild(process.execPath, ['-e', script, retryWrapsTimeout.url, timeoutWrapsRetry.url], {
      cwd: packageDirectory,
      env: cleanProxyEnv(),
      timeout: 20_000,
    })

    expect(retryWrapsTimeout.requests).toEqual(['/ordered', '/ordered'])
    expect(timeoutWrapsRetry.requests).toEqual(['/ordered'])
  })

  test('rejects a full URI passed as scheme without mutating path case or underscores', async ({ onTestFinished }) => {
    const requests = []
    const server = createHttpServer((req, res) => {
      requests.push(req.url)
      res.writeHead(200, { 'Content-Length': 2, Connection: 'close' }).end()
    })
    server.listen(0, '127.0.0.1')
    await once(server, 'listening')
    onTestFinished(() => new Promise((resolve) => server.close(resolve)))
    const endpoint = `http://127.0.0.1:${server.address().port}`
    const uriWithMixedRoot = `${endpoint}/A_B/`

    const script = `
      const assert = require('node:assert/strict')
      const { Operator } = require('opendal')
      const [endpoint, uriWithMixedRoot] = process.argv.slice(1)
      ;(async () => {
        assert.throws(() => Operator.fromConfig({ scheme: uriWithMixedRoot }), {
          code: 'InvalidArg',
          message: /Operator\\.fromUri/,
        })
        assert.equal((await Operator.fromUri(uriWithMixedRoot).stat('x')).contentLength, 2n)
        assert.equal((await Operator.fromConfig({ scheme: 'http', endpoint, root: '/A_B/' }).stat('x')).contentLength, 2n)
      })().catch((err) => {
        console.error(err)
        process.exitCode = 1
      })
    `

    await runChild(process.execPath, ['-e', script, endpoint, uriWithMixedRoot], {
      cwd: packageDirectory,
      env: cleanProxyEnv(),
      timeout: 20_000,
    })

    expect(requests).toEqual(['/A_B/x', '/A_B/x'])
  })
})
