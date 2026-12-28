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

/// <reference types="node" />

const { Writable, Readable } = require('stream')

function toWriterInput(chunk, encoding) {
  if (typeof chunk === 'string' && encoding && encoding !== 'utf8' && encoding !== 'utf-8') {
    return Buffer.from(chunk, encoding)
  }
  return chunk
}

class ReadStream extends Readable {
  constructor(reader, options) {
    super(options)
    this.reader = reader
  }

  async _read(size) {
    try {
      // Node can request size 0 when highWaterMark is 0.
      const chunk = await this.reader.readChunk(Math.min(Math.max(size, 1), 0xffffffff))
      if (!this.destroyed) {
        this.push(chunk)
      }
    } catch (error) {
      this.destroy(error)
    }
  }

  _destroy(error, callback) {
    this.reader = null
    callback(error)
  }
}

class BlockingReadStream extends Readable {
  constructor(reader, options) {
    super(options)
    this.reader = reader
  }

  _read(size) {
    try {
      // Node can request size 0 when highWaterMark is 0.
      const buf = Buffer.alloc(Math.max(size, 1))
      const s = this.reader.read(buf)
      if (s === 0n) {
        this.push(null)
      } else {
        this.push(buf.subarray(0, Number(s)))
      }
    } catch (error) {
      this.destroy(error)
    }
  }

  _destroy(error, callback) {
    this.reader = null
    callback(error)
  }
}

class WriteStream extends Writable {
  constructor(writer, options) {
    super(options)
    this.writer = writer
    this.pending = null
    this.committed = false
  }

  async _write(chunk, encoding, callback) {
    try {
      this.pending = this.writer.write(toWriterInput(chunk, encoding))
      await this.pending
    } catch (error) {
      callback(error)
      return
    }
    callback()
  }

  async _final(callback) {
    try {
      this.pending = this.writer.close()
      await this.pending
    } catch (error) {
      callback(error)
      return
    }
    this.committed = true
    callback()
  }

  async _destroy(error, callback) {
    // Wait for construction and any I/O before deciding whether to abort.
    // A pending write may start a multipart upload, and a pending close may commit it.
    try {
      await this.pending
    } catch (operationError) {
      error = error || operationError
    }

    if (!this.committed) {
      try {
        // The enclosing scope may already have disposed the writer.
        await this.writer[Symbol.asyncDispose || 'abort']()
      } catch (abortError) {
        error = error || abortError
      }
    }
    callback(error)
  }
}

class BlockingWriteStream extends Writable {
  constructor(writer, options) {
    super(options)
    this.writer = writer
    this.closeFailed = false
  }

  _write(chunk, encoding, callback) {
    try {
      this.writer.write(toWriterInput(chunk, encoding))
      callback()
    } catch (error) {
      callback(error)
    }
  }

  _final(callback) {
    try {
      this.writer.close()
      callback()
    } catch (error) {
      this.closeFailed = true
      callback(error)
    }
  }

  _destroy(error, callback) {
    if (this.closeFailed) {
      try {
        this.writer[Symbol.dispose || 'abort']()
      } catch (abortError) {
        error = error || abortError
      }
    }
    callback(error)
  }
}

const generated = require('./generated.js')
const {
  CapabilityOverrideLayer,
  ConcurrentLimitLayer,
  LoggingLayer,
  RetryLayer,
  ThrottleLayer,
  TimeoutLayer,
  BlockingLister,
  Lister,
  BlockingReader,
  Reader,
  BlockingWriter,
  Writer,
} = generated

// Registering a missing well-known symbol in napi-rs would fail module loading
// on older runtimes. Expose the native method only under the supported symbol.
function installDisposer(prototype, symbol) {
  const descriptor = Object.getOwnPropertyDescriptor(prototype, 'dispose')
  if (!descriptor) return
  if (typeof symbol === 'symbol') {
    Object.defineProperty(prototype, symbol, descriptor)
  }
  delete prototype.dispose
}

for (const handle of [BlockingReader, BlockingWriter, BlockingLister]) {
  installDisposer(handle.prototype, Symbol.dispose)
}
for (const handle of [Reader, Writer, Lister]) {
  installDisposer(handle.prototype, Symbol.asyncDispose)
}

BlockingLister.prototype[Symbol.iterator] = function* () {
  let entry
  while ((entry = this.next()) !== null) {
    yield entry
  }
}

Lister.prototype[Symbol.asyncIterator] = async function* () {
  let entry
  while ((entry = await this.next()) !== null) {
    yield entry
  }
}

BlockingReader.prototype.createReadStream = function (options) {
  return new BlockingReadStream(this, options)
}

Reader.prototype.createReadStream = function (options) {
  return new ReadStream(this, options)
}

BlockingWriter.prototype.createWriteStream = function (options) {
  return new BlockingWriteStream(this, options)
}

Writer.prototype.createWriteStream = function (options) {
  return new WriteStream(this, options)
}

module.exports = { ...generated, isOpenDALError: require('./errors.cjs') }
module.exports.layers = {
  CapabilityOverrideLayer,
  ConcurrentLimitLayer,
  LoggingLayer,
  RetryLayer,
  ThrottleLayer,
  TimeoutLayer,
}
