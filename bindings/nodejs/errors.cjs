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

const { types } = require('util')
const { ErrorKind } = require('./generated.js')

const kinds = new Set(Object.values(ErrorKind))

module.exports = function isOpenDALError(value) {
  return (
    types.isNativeError(value) &&
    value.code === 'GenericFailure' &&
    kinds.has(value.kind) &&
    ['Permanent', 'Temporary', 'Persistent'].includes(value.status) &&
    value.isPermanent === (value.status === 'Permanent') &&
    value.isTemporary === (value.status === 'Temporary') &&
    value.isPersistent === (value.status === 'Persistent')
  )
}
