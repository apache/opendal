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

const fs = require("fs");
const https = require("https");
const timers = require("node:timers/promises");

const API_QUOTA_WINDOW_SECONDS = 5 * 60;

async function hfRequest(method, path, token, body) {
  let response = await hfRequestOnce(method, path, token, body);
  // A transport error or 5xx can leave the outcome of a create unknown.
  if (response.statusCode === 429) {
    const delay = rateLimitDelaySeconds(response.headers, response.result);
    if (delay !== undefined) {
      console.log(`Hugging Face API quota exhausted. Retrying in ${delay}s.`);
      await timers.setTimeout(delay * 1000);
      response = await hfRequestOnce(method, path, token, body);
    }
  }

  const { statusCode, headers, result } = response;
  if (statusCode >= 200 && statusCode < 300) {
    return result;
  }

  // Prefer the structured error header to avoid logging large HTML pages.
  const message =
    headers["x-error-message"] || result.slice(0, 200) || "unknown error";
  throw new Error(`HTTP ${statusCode}: ${message}`);
}

function rateLimitDelaySeconds(headers, result) {
  const apiReset = /(?:^|,)\s*"api"\s*;\s*r=0\s*;\s*t=(\d+)\s*(?:,|$)/.exec(
    headers.ratelimit
  )?.[1];
  const message = headers["x-error-message"] || result;
  const shortQuota = /\b\d[\d,]* api requests per 5 minutes\b/i.test(message);
  if (apiReset === undefined && !shortQuota) {
    return;
  }

  const reset =
    headers["retry-after"] ?? apiReset ?? String(API_QUOTA_WINDOW_SECONDS);
  const seconds = Number(reset);
  if (!/^\d+$/.test(reset) || seconds > API_QUOTA_WINDOW_SECONDS) {
    return;
  }
  // Allow for a reset time rounded to a whole second.
  return seconds + 1;
}

function hfRequestOnce(method, path, token, body) {
  return new Promise((resolve, reject) => {
    const data = body ? JSON.stringify(body) : null;
    const req = https.request(
      {
        hostname: "huggingface.co",
        path,
        method,
        headers: {
          Authorization: `Bearer ${token}`,
          ...(data && {
            "Content-Type": "application/json",
            "Content-Length": Buffer.byteLength(data),
          }),
        },
      },
      (res) => {
        let result = "";
        res.on("data", (chunk) => (result += chunk));
        res.on("end", () => {
          resolve({ statusCode: res.statusCode, headers: res.headers, result });
        });
      }
    );
    req.on("error", reject);
    if (data) req.write(data);
    req.end();
  });
}

function getInput(name) {
  return process.env[`INPUT_${name.toUpperCase()}`] || "";
}

function getState(name) {
  return process.env[`STATE_${name}`] || "";
}

function saveState(name, value) {
  fs.appendFileSync(process.env.GITHUB_STATE, `${name}=${value}\n`);
}

function exportVariable(name, value) {
  fs.appendFileSync(process.env.GITHUB_ENV, `${name}=${value}\n`);
}

module.exports = { hfRequest, getInput, getState, saveState, exportVariable };
