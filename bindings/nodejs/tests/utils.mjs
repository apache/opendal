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

import crypto from 'node:crypto'

// Generate random bytes between 1 and 1024 KB
export function generateBytes() {
  return crypto.randomBytes((Math.floor(Math.random() * 1024) + 1) * 1024)
}

// Generate random bytes with given size
export function generateFixedBytes(size) {
  return crypto.randomBytes(size)
}

// The digest of each checksum algorithm for the ASCII bytes of `CHECK_INPUT`,
// the check input of the CRC catalogue. CRC-64/XZ is the `crc64ecma` that
// OSS and COS report.
export const CHECK_INPUT = '123456789'
export const CHECK_DIGESTS = {
  crc32c: 'e3069283',
  crc64nvme: 'ae8b14860a799888',
  crc64ecma: '995dc9bbdf1939fa',
  md5: '25f9e794323b453885f5181f1b624d0b',
  sha1: 'f7c3bc1d808e04732adf679965ccc34ca7ae3441',
  sha256: '15e2b0d3c33891ebb0f1ef609ec419420c20e320ce94c65fbc8c3312448eb225',
}

const UNSET = '__OPENDAL_TEST_UNSET__'

export function setupValue(key) {
  const value = process.env[key]
  return value === UNSET ? undefined : value
}

export function loadTestSchemeFromEnv() {
  const scheme = setupValue('OPENDAL_TEST')
  // Normalize scheme by replacing underscores with hyphens
  return scheme ? scheme.replace(/_/g, '-') : scheme
}

export function checkRandomRootEnabled() {
  return setupValue('OPENDAL_DISABLE_RANDOM_ROOT') !== 'true'
}

export function generateRandomRoot(baseRoot) {
  return `${baseRoot}/opendal_${crypto.randomUUID()}`
}

export function loadConfigFromEnv(scheme) {
  if (!scheme) return {}

  // Convert scheme to underscore format for environment variable prefix
  const schemeKey = scheme.replace(/-/g, '_')
  const prefix = `opendal_${schemeKey}_`

  return Object.fromEntries(
    Object.entries(process.env)
      .map(([key, value]) => [key.toLowerCase(), value])
      .filter(([key, value]) => key.startsWith(prefix) && value !== UNSET)
      .map(([key, value]) => [key.replace(prefix, ''), value]),
  )
}
