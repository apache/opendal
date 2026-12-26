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
const { isUint8Array } = require('util').types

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
        await this.writer.abort()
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
        this.writer.abort()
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

if (Symbol.dispose) {
  BlockingReader.prototype[Symbol.dispose] = BlockingReader.prototype.close
  BlockingLister.prototype[Symbol.dispose] = BlockingLister.prototype.close
  BlockingWriter.prototype[Symbol.dispose] = BlockingWriter.prototype.dispose
}
if (Symbol.asyncDispose) {
  Reader.prototype[Symbol.asyncDispose] = Reader.prototype.close
  Lister.prototype[Symbol.asyncDispose] = Lister.prototype.close
  Writer.prototype[Symbol.asyncDispose] = Writer.prototype.dispose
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

Reader.prototype.createReadableStream = function () {
  const reader = this
  let cancelled = false
  return new ReadableStream(
    {
      async pull(controller) {
        let chunk
        try {
          chunk = await reader.readChunk(64 * 1024)
        } catch (error) {
          if (cancelled) return
          await reader.close()
          throw error
        }
        if (cancelled) return
        if (chunk === null) {
          await reader.close()
          if (!cancelled) controller.close()
        } else {
          controller.enqueue(chunk)
        }
      },
      cancel() {
        cancelled = true
        return reader.close()
      },
    },
    { highWaterMark: 0 },
  )
}

Writer.prototype.createWritableStream = function () {
  const writer = this
  let aborting
  function abort() {
    if (!aborting) aborting = writer.abort()
    return aborting
  }

  // Web Streams do not call the sink's abort hook when write or close rejects.
  async function fail(error) {
    try {
      await abort()
    } catch {
      // Keep the original storage error, including its kind and retry status.
    }
    throw error
  }

  return new WritableStream({
    async write(chunk) {
      try {
        if (!isUint8Array(chunk)) throw new TypeError('Expected a Uint8Array')
        await writer.write(chunk)
      } catch (error) {
        return fail(error)
      }
    },
    async close() {
      try {
        await writer.close()
      } catch (error) {
        return fail(error)
      }
    },
    abort,
  })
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
