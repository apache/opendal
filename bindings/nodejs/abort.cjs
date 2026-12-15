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

const { addAbortListener } = require('events')
const { Operator } = require('./generated.js')

// A signal can be shared by many concurrent calls. Keep a single listener
// without changing the caller's listener limit or replacing onabort.
const pending = new WeakMap()

function subscribe(signal, cancel) {
  let group = pending.get(signal)
  if (!group) {
    const calls = new Set()
    const abort = () => {
      for (const call of calls) call()
    }
    // addAbortListener also works when another listener stops propagation.
    if (addAbortListener) addAbortListener(signal, abort)
    else signal.addEventListener('abort', abort, { once: true })
    group = { calls, abort }
    pending.set(signal, group)
  }
  group.calls.add(cancel)
  return () => {
    group.calls.delete(cancel)
    if (group.calls.size === 0) {
      signal.removeEventListener('abort', group.abort)
      pending.delete(signal)
    }
  }
}

const WRAPPED = Symbol.for('opendal.abortWrapped')

function run(operator, method, args, signal) {
  if (typeof AbortSignal === 'undefined' || !(signal instanceof AbortSignal)) {
    const error = new TypeError('options.signal must be an AbortSignal')
    error.code = 'ERR_INVALID_ARG_TYPE'
    return Promise.reject(error)
  }
  if (signal.aborted) return Promise.reject(signal.reason)

  let unsubscribe
  let promise
  try {
    promise = method.call(operator, ...args, (cancel) => {
      // A getter on another option may have aborted during argument conversion.
      if (signal.aborted) cancel()
      else unsubscribe = subscribe(signal, cancel)
    })
  } catch (error) {
    unsubscribe?.()
    throw error
  }
  return promise.then(
    (value) => {
      unsubscribe?.()
      if (signal.aborted) throw signal.reason
      return value
    },
    (error) => {
      unsubscribe?.()
      if (signal.aborted) throw signal.reason
      throw error
    },
  )
}

function wrap(name, optionsIndex, nativeArgs = optionsIndex + 1) {
  const method = Operator.prototype[name]
  if (method[WRAPPED]) return
  const wrapped = {
    [name](...args) {
      const signal = args[optionsIndex]?.signal
      // The last native argument is reserved for cancellation registration.
      if (args.length > nativeArgs) args.length = nativeArgs
      if (signal === undefined) return method.apply(this, args)
      return run(this, method, args, signal)
    },
  }[name]
  wrapped[WRAPPED] = true
  Operator.prototype[name] = wrapped
}

// These operations take no storage options.
wrap('check', 0, 0)
wrap('exists', 1, 1)
wrap('createDir', 1, 1)
wrap('removeAll', 1, 1)

for (const name of ['stat', 'read', 'reader', 'writer', 'restore', 'delete', 'remove', 'list', 'lister']) {
  wrap(name, 1)
}
for (const name of [
  'write',
  'copy',
  'compose',
  'rename',
  'presignRead',
  'presignWrite',
  'presignStat',
  'presignDelete',
]) {
  wrap(name, 2)
}
