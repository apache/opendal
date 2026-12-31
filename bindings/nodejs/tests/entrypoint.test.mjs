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

import { execFileSync } from 'node:child_process'
import { readFileSync } from 'node:fs'
import { createRequire } from 'node:module'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import ts from 'typescript'
import { describe, expect, test } from 'vitest'

import defaultExport, * as esm from 'opendal'

const require = createRequire(import.meta.url)
const cjs = require('opendal')
const packageDirectory = fileURLToPath(new URL('../', import.meta.url))
const generatedDtsPath = fileURLToPath(new URL('../generated.d.ts', import.meta.url))

function parseRuntimeExportsFromDts() {
  const source = readFileSync(generatedDtsPath, 'utf8')
  const names = []
  for (const match of source.matchAll(/^export declare (?:class|(?:const )?enum) (\w+)/gm)) {
    const name = match[1]
    // ExternalObject is a type-only wrapper emitted by napi-rs.
    if (name !== 'ExternalObject') {
      names.push(name)
    }
  }
  return names.sort()
}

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

describe('entrypoint exports parity', () => {
  const declaredExports = parseRuntimeExportsFromDts()
  const declaredLayers = declaredExports.filter((name) => name.endsWith('Layer') && name !== 'Layer')

  test('ESM and CJS export every runtime symbol declared in generated.d.ts', () => {
    for (const name of declaredExports) {
      expect(esm[name], `ESM missing ${name}`).toBeDefined()
      expect(cjs[name], `CJS missing ${name}`).toBeDefined()
      expect(cjs[name]).toBe(esm[name])
    }

    const esmKeys = Object.keys(esm)
      .filter((key) => key !== 'default')
      .sort()
    const cjsKeys = Object.keys(cjs).sort()
    expect(cjsKeys).toEqual(esmKeys)
    expect(cjsKeys).toEqual([...declaredExports, 'isOpenDALError', 'layers'].sort())
    expect(cjs.isOpenDALError).toBeTypeOf('function')
    expect(esm.isOpenDALError).toBeTypeOf('function')
    expect(Object.keys(defaultExport).sort()).toEqual(cjsKeys)
    expect(defaultExport.isOpenDALError).toBe(esm.isOpenDALError)
    expect(defaultExport.layers).toBe(esm.layers)
  })

  test('ESM default export exposes isOpenDALError in Node.js', () => {
    const script = `
      import assert from 'node:assert/strict'
      import od, { ErrorKind, isOpenDALError, Operator } from 'opendal'

      assert.equal(od.isOpenDALError, isOpenDALError)
      const op = new Operator('memory')
      try {
        await op.read('missing')
        assert.fail('expected read to reject')
      } catch (err) {
        assert.equal(od.isOpenDALError(err), true)
        assert.equal(err.kind, ErrorKind.NotFound)
        assert.equal(err.retryStatus, 'Permanent')
        err.status = 500
        assert.equal(od.isOpenDALError(err), true)
        assert.equal(err.kind, ErrorKind.NotFound)
        assert.equal(err.retryStatus, 'Permanent')
      }
    `

    execFileSync(process.execPath, ['--input-type=module', '-e', script], { cwd: packageDirectory, stdio: 'inherit' })
  })

  test('ESM and CJS layers namespace expose every layer class', () => {
    expect(Object.keys(esm.layers).sort()).toEqual(declaredLayers)
    expect(Object.keys(cjs.layers).sort()).toEqual(declaredLayers)

    for (const name of declaredLayers) {
      expect(esm.layers[name]).toBe(esm[name])
      expect(cjs.layers[name]).toBe(cjs[name])
    }

    expect(new cjs.layers.CapabilityOverrideLayer('read=false').build()).toBeTruthy()
    expect(new cjs.layers.ConcurrentLimitLayer(4).build()).toBeTruthy()
    expect(new cjs.layers.LoggingLayer().build()).toBeTruthy()
    expect(new cjs.layers.RetryLayer().build()).toBeTruthy()
    expect(new cjs.layers.ThrottleLayer(1024, 2048).build()).toBeTruthy()
    expect(new cjs.layers.TimeoutLayer().build()).toBeTruthy()
  })

  test('index.d.ts declares layers namespace with every layer constructor', () => {
    const constructorChecks = declaredLayers
      .map((name) => `const check${name}: typeof ${name} = layers.${name}; void check${name}`)
      .join('\n')
    const validSource = `
      import {
        ${declaredLayers.join(',\n        ')},
        layers,
        Operator,
      } from 'opendal'

      ${constructorChecks}

      const op = new Operator('memory')
      op.layer(new layers.CapabilityOverrideLayer('read=false').build())
        .layer(new layers.ConcurrentLimitLayer(4).build())
        .layer(new layers.LoggingLayer().build())
        .layer(new layers.RetryLayer().build())
        .layer(new layers.ThrottleLayer(1024, 2048).build())
        .layer(new layers.TimeoutLayer().build())
    `
    const diagnostics = typeCheckModule('__entrypoint_layers_typecheck__.mts', validSource)
    expect(diagnostics.map((d) => ts.flattenDiagnosticMessageText(d.messageText, '\n'))).toEqual([])

    const invalidDiagnostics = typeCheckModule(
      '__entrypoint_layers_invalid_typecheck__.mts',
      `import { layers } from 'opendal'\nvoid new layers.NonExistentLayer()\n`,
    )
    expect(invalidDiagnostics.some((d) => d.code === 2339)).toBe(true)
  })

  test.each(['mts', 'cts'])('public handle types work in .%s consumers', (extension) => {
    const source = `
      import { Entry, Metadata, Operator } from 'opendal'
      import type { ReadableStream, WritableStream } from 'node:stream/web'

      async function consume(op: Operator) {
        const lister = await op.lister('dir/')
        const first: Promise<Entry | null> = lister.next()
        await first
        for await (const entry of lister) entry.path()
        const blocking = op.listerSync('dir/')
        const next: Entry | null = blocking.next()
        for (const entry of blocking) entry.path()

        await using scopedLister = lister
        using blockingLister = blocking
        await using scopedWriter = await op.writer('output')
        using blockingWriter = op.writerSync('other-output')
        await using scopedReader = await op.reader('input')
        using blockingReader = op.readerSync('other-input')

        const deleter = await op.deleter({ concurrent: 2 })
        await deleter.delete('old', { version: 'v1' })
        const closed: Promise<void> = deleter.close()
        await closed
        const syncDeleter = op.deleterSync()
        syncDeleter.delete('old')
        const done: void = syncDeleter.close()

        const bytes = new Uint8Array(8)
        const checksum = { algorithm: 'crc64nvme' as const, value: bytes }
        const metadata = await op.write('file', bytes, { checksum })
        const length: bigint = metadata.contentLength
        const digest: Buffer | undefined = metadata.checksum?.value
        op.writeSync('file', bytes, { checksum })
        await op.presignWrite('file', 60, { checksum })
        // @ts-expect-error presigning requires a precomputed digest
        await op.presignWrite('file', 60, { checksum: 'crc32c' })
        const fileWriter = await op.writer('file')
        await fileWriter.write(bytes)
        const committed: Promise<Metadata> = fileWriter.close()
        await committed
        op.writerSync('file').write(bytes)
        const reader = await op.reader('file')
        await reader.read(bytes)
        const readerClosed: Promise<void> = reader.close()
        await readerClosed
        op.readerSync('file').read(bytes)
        const source: ReadableStream<Uint8Array> = (await op.reader('file')).createReadableStream()
        const sink: WritableStream<Uint8Array> = (await op.writer('copy')).createWritableStream()
        await source.pipeTo(sink)
        const writer = (await op.writer('bytes')).createWritableStream().getWriter()
        // @ts-expect-error Web Streams accept byte chunks
        await writer.write('text')
        // @ts-expect-error only byte views are accepted
        await op.write('file', new Uint16Array(1))
      }
    `
    const diagnostics = typeCheckModule(`__handles__.${extension}`, source, { lib: ['lib.es2022.d.ts'] })
    expect(diagnostics.map((d) => ts.flattenDiagnosticMessageText(d.messageText, '\n'))).toEqual([])
  })

  test('using and await using discard buffered writes on return and throw', () => {
    // Exercise the scope exit code on Node 20, which has the symbols but lacks the syntax.
    const source = `
      import assert from 'node:assert/strict'
      import { Operator } from 'opendal'
      const op = new Operator('memory')
      const failure = new Error('source failed')
      for (const fail of [false, true]) {
        const blocking = op.writerSync('sync')
        const writer = await op.writer('async')
        async function upload() {
          using sync = blocking
          await using asyncWriter = writer
          sync.write('partial')
          await asyncWriter.write('partial')
          if (fail) throw failure
        }
        if (fail) await assert.rejects(upload(), (err) => err === failure)
        else await upload()
        assert.throws(() => blocking.close(), { code: 'Cancelled' })
        await assert.rejects(writer.close(), { code: 'Cancelled' })
        assert.equal(op.existsSync('sync'), false)
        assert.equal(op.existsSync('async'), false)
      }
    `
    const script = ts.transpile(source, { target: ts.ScriptTarget.ES2022, module: ts.ModuleKind.ESNext })
    execFileSync(process.execPath, ['--input-type=module', '-e', script], { cwd: packageDirectory, stdio: 'inherit' })
  })

  test('Web Streams work with fetch when DOM types are enabled', () => {
    const diagnostics = typeCheckModule(
      '__web_streams__.mts',
      `
      import { Operator } from 'opendal'
      const op = new Operator('memory')
      const body = (await op.reader('file')).createReadableStream()
      const response = new Response(body)
      await response.body!.pipeTo((await op.writer('copy')).createWritableStream())
    `,
    )
    expect(diagnostics.map((d) => ts.flattenDiagnosticMessageText(d.messageText, '\n'))).toEqual([])
  })

  test('runtime enums type-check under isolatedModules and expose runtime values', () => {
    const source = `
      import { EntryMode, ErrorKind, isOpenDALError, Operator } from 'opendal'

      const op = new Operator('memory')
      const mode: EntryMode = op.statSync('file').mode
      const isFile: boolean = mode === EntryMode.FILE
      const isDir: boolean = mode === EntryMode.DIR
      const unknownMode: EntryMode = EntryMode.Unknown
      void isFile
      void isDir
      void unknownMode

      try {
        op.statSync('missing')
      } catch (err: unknown) {
        if (isOpenDALError(err)) {
          const isNotFound: boolean = err.kind === ErrorKind.NotFound
          void isNotFound
        }
      }
    `
    const diagnostics = typeCheckModule('__entrypoint_enums_isolated_modules__.mts', source, {
      isolatedModules: true,
    })
    expect(diagnostics.map((d) => ts.flattenDiagnosticMessageText(d.messageText, '\n'))).toEqual([])

    const op = new esm.Operator('memory')
    op.writeSync('entry-mode-file', '')
    op.createDirSync('entry-mode-dir/')
    expect(esm.EntryMode.FILE).toBe(0)
    expect(esm.EntryMode.DIR).toBe(1)
    expect(esm.EntryMode.Unknown).toBe(2)
    expect(cjs.EntryMode).toBe(esm.EntryMode)
    const emptyFile = op.statSync('entry-mode-file')
    const directory = op.statSync('entry-mode-dir/')
    expect(emptyFile.mode).toBe(esm.EntryMode.FILE)
    expect(directory.mode).toBe(esm.EntryMode.DIR)
    expect(emptyFile.contentLength).toBe(0n)
    expect(directory.contentLength).toBe(0n)
    expect(esm.ErrorKind.NotFound).toBe('NotFound')
    expect(cjs.ErrorKind).toBe(esm.ErrorKind)
  })

  test('LoggingLayer options type-check with string levels and LogLevel under isolatedModules', () => {
    const source = `
      import { LoggingLayer, LogLevel } from 'opendal'

      new LoggingLayer({
        level: 'warn',
        onLog(event) {
          const level: 'debug' | 'warn' | 'error' = event.level
          void level
        },
      })
      new LoggingLayer({ level: LogLevel.Warn, onLog(event) { void event.level } })
    `
    const diagnostics = typeCheckModule('__logging_layer_options_typecheck__.mts', source, {
      isolatedModules: true,
    })
    expect(diagnostics.map((d) => ts.flattenDiagnosticMessageText(d.messageText, '\n'))).toEqual([])
    expect(esm.LogLevel.Warn).toBe('warn')
    expect(cjs.LogLevel).toBe(esm.LogLevel)
  })

  test.each(['import', 'require'])('loading %s first preserves prototype methods across entrypoints', (first) => {
    const script = `
      import assert from 'node:assert/strict'
      import { createRequire } from 'node:module'
      const require = createRequire(import.meta.url)
      const disposers = (symbol, ...types) => symbol ? types.map((type) => type.prototype[symbol]) : []
      const methods = ({ Reader, BlockingReader, Writer, BlockingWriter, Lister, BlockingLister }) => [
        Lister.prototype[Symbol.asyncIterator], BlockingLister.prototype[Symbol.iterator],
        Reader.prototype.close, Reader.prototype.createReadStream, BlockingReader.prototype.createReadStream,
        Writer.prototype.createWriteStream, BlockingWriter.prototype.createWriteStream,
        ...disposers(Symbol.asyncDispose, Reader, Writer, Lister),
        ...disposers(Symbol.dispose, BlockingReader, BlockingWriter, BlockingLister),
      ]
      const importFirst = ${first === 'import'}
      const before = methods(importFirst ? await import('opendal') : require('opendal'))
      const after = methods(importFirst ? require('opendal') : await import('opendal'))
      assert.ok(before.every((method) => typeof method === 'function'))
      assert.deepEqual(after, before)
    `
    execFileSync(process.execPath, ['--input-type=module', '-e', script], { cwd: packageDirectory, stdio: 'inherit' })
  })

  test('CJS stream wrappers handle errors, string encodings, and destroy in isolation', () => {
    const script = `
      const assert = require('node:assert/strict')
      const { once } = require('node:events')
      const { finished } = require('node:stream/promises')
      const od = require('opendal')

      ;(async () => {
        const op = new od.Operator('memory')

        // BlockingReadStream error destroys stream and stops _read re-entry.
        const reader = op.readerSync('missing')
        const originalRead = reader.read.bind(reader)
        let readCalls = 0
        reader.read = (buf) => {
          readCalls += 1
          return originalRead(buf)
        }
        const rs = reader.createReadStream()
        let closed = false
        rs.on('close', () => { closed = true })
        const ended = finished(rs)
        rs.resume()
        await assert.rejects(ended, (err) => {
          assert.match(err.message, /NotFound/)
          assert.ok(od.isOpenDALError(err))
          assert.equal(err.kind, od.ErrorKind.NotFound)
          assert.equal(err.retryStatus, 'Permanent')
          return true
        })
        assert.equal(rs.destroyed, true)
        assert.equal(closed, true)
        assert.equal(rs.reader, null)
        assert.equal(rs.read(), null)
        assert.equal(readCalls, 1)

        // WriteStream and BlockingWriteStream respect encodings with decodeStrings: false.
        const expected = Buffer.concat([
          Buffer.from('hello'),
          Buffer.from('hello'),
          Buffer.from('hi', 'utf16le'),
          Buffer.from([0xff]),
          Buffer.from('utf8'),
          Buffer.from('!?'),
        ])

        const asyncWs = (await op.writer('cjs-async.bin')).createWriteStream({ decodeStrings: false })
        asyncWs.write('68656c6c6f', 'hex')
        asyncWs.write('aGVsbG8=', 'base64')
        asyncWs.write('hi', 'utf16le')
        asyncWs.write('\\xff', 'latin1')
        asyncWs.write('utf8', 'utf8')
        asyncWs.write(Buffer.from('!'))
        asyncWs.end(new Uint8Array([63]))
        await finished(asyncWs)
        assert.deepEqual(await op.read('cjs-async.bin'), expected)

        const syncWs = op.writerSync('cjs-sync.bin').createWriteStream({ decodeStrings: false })
        syncWs.write('68656c6c6f', 'hex')
        syncWs.write('aGVsbG8=', 'base64')
        syncWs.write('hi', 'utf16le')
        syncWs.write('\\xff', 'latin1')
        syncWs.write('utf8', 'utf8')
        syncWs.write(Buffer.from('!'))
        syncWs.end(new Uint8Array([63]))
        await finished(syncWs)
        assert.deepEqual(op.readSync('cjs-sync.bin'), expected)

        // Destroying a stream leaves the writer uncommitted and aborts it.
        const abortedWriter = await op.writer('cjs-abort-async.bin')
        const abortedSyncWriter = op.writerSync('cjs-abort-sync.bin')
        for (const ws of [abortedWriter.createWriteStream(), abortedSyncWriter.createWriteStream()]) {
          const wsClosed = once(ws, 'close')
          ws.destroy()
          await wsClosed
          assert.equal(ws.destroyed, true)
        }
        assert.equal(await op.exists('cjs-abort-async.bin'), false)
        assert.equal(op.existsSync('cjs-abort-sync.bin'), false)
        await assert.rejects(abortedWriter.close(), { message: /^Unexpected\\b.*\\bafter abort has started\\b/ })
        assert.throws(() => abortedSyncWriter.close(), { message: /^Unexpected\\b.*\\bafter abort has started\\b/ })

        // A failed commit aborts the blocking writer.
        op.writeSync('cjs-existing.bin', 'old')
        const failedSyncWriter = op.writerSync('cjs-existing.bin', { ifNotExists: true })
        const failedWs = failedSyncWriter.createWriteStream()
        failedWs.end('new')
        await assert.rejects(finished(failedWs), { message: /^ConditionNotMatch\\b/ })
        assert.throws(() => failedSyncWriter.write('again'), { message: /^Unexpected\\b.*\\bafter abort has started\\b/ })
      })().catch((err) => {
        console.error(err)
        process.exit(1)
      })
    `

    execFileSync(process.execPath, ['-e', script], { cwd: packageDirectory, stdio: 'inherit' })
  })
})
