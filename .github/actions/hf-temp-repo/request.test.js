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

const assert = require("node:assert/strict");
const { EventEmitter } = require("node:events");
const https = require("node:https");
const { Readable } = require("node:stream");
const test = require("node:test");
const timers = require("node:timers/promises");

const { hfRequest } = require("./common");

const bucket = {
  method: "POST",
  path: "/api/buckets/opendal/ci-fixture",
  body: { private: true },
};
const quotaError =
  "We had to rate limit you, you hit the quota of 1000 api requests per 5 minutes";
const created = { statusCode: 201, body: "created" };

function createBucket() {
  return hfRequest(bucket.method, bucket.path, "test-token", bucket.body);
}

function mockRequests(t, ...replies) {
  const events = [];
  t.mock.method(timers, "setTimeout", async (milliseconds) => {
    events.push(milliseconds);
  });
  t.mock.method(https, "request", ({ method, path }, onResponse) => {
    const request = new EventEmitter();
    const sent = { method, path };
    events.push(sent);
    request.write = (data) => {
      sent.body = JSON.parse(data);
    };
    request.end = () => {
      const reply = replies.shift();
      assert.ok(reply, "unexpected fixture request");
      if (reply instanceof Error) {
        request.emit("error", reply);
        return;
      }
      const response = Readable.from([reply.body || ""]);
      response.statusCode = reply.statusCode;
      response.headers = reply.headers || {};
      onResponse(response);
    };
    return request;
  });
  return events;
}

test("waits for Retry-After before replaying the same bucket create", async (t) => {
  const events = mockRequests(
    t,
    { statusCode: 429, headers: { "retry-after": "43", ratelimit: '"api";r=0;t=42' } },
    created,
  );

  assert.equal(await createBucket(), "created");
  assert.deepEqual(events, [bucket, 44_000, bucket]);
});

test("uses the exhausted API quota reset without Retry-After", async (t) => {
  const events = mockRequests(
    t,
    { statusCode: 429, headers: { ratelimit: '"resolvers";r=0;t=80, "api";r=0;t=0' } },
    created,
  );

  assert.equal(await createBucket(), "created");
  assert.deepEqual(events, [bucket, 1_000, bucket]);
});

test("waits one window for the API quota error without headers and returns a second 429", async (t) => {
  const events = mockRequests(
    t,
    { statusCode: 429, headers: { "x-error-message": quotaError } },
    {
      statusCode: 429,
      headers: { "x-error-message": "quota still exhausted", ratelimit: '"api";r=0;t=17' },
    },
  );

  await assert.rejects(createBucket(), { message: "HTTP 429: quota still exhausted" });
  assert.deepEqual(events, [bucket, 301_000, bucket]);
});

test("reports a daily creation quota without replaying the request", async (t) => {
  const message = "You have exceeded the rate limit for repository creation (300 per day).";
  const events = mockRequests(t, {
    statusCode: 429,
    headers: { "x-error-message": message, ratelimit: '"api";r=713;t=31' },
  });

  await assert.rejects(createBucket(), { message: `HTTP 429: ${message}` });
  assert.deepEqual(events, [bucket]);
});

test("does not replay when Retry-After exceeds an API window", async (t) => {
  const events = mockRequests(t, {
    statusCode: 429,
    headers: { "retry-after": "301", ratelimit: '"api";r=0;t=42' },
    body: quotaError,
  });

  await assert.rejects(createBucket(), { message: `HTTP 429: ${quotaError}` });
  assert.deepEqual(events, [bucket]);
});

test("does not replay ambiguous create failures", async (t) => {
  await t.test("server error", async (t) => {
    const events = mockRequests(t, { statusCode: 503, body: "service unavailable" });

    await assert.rejects(createBucket(), { message: "HTTP 503: service unavailable" });
    assert.deepEqual(events, [bucket]);
  });

  await t.test("connection reset", async (t) => {
    const error = new Error("connection reset");
    const events = mockRequests(t, error);

    await assert.rejects(createBucket(), error);
    assert.deepEqual(events, [bucket]);
  });
});
