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

const MONTHS = [
  "Jan",
  "Feb",
  "Mar",
  "Apr",
  "May",
  "Jun",
  "Jul",
  "Aug",
  "Sep",
  "Oct",
  "Nov",
  "Dec",
];

function parseDate(value) {
  if (value instanceof Date) return value;
  return new Date(value);
}

export function formatFullDate(value) {
  const dt = parseDate(value);
  if (Number.isNaN(dt.getTime())) return "";
  return `${MONTHS[dt.getUTCMonth()]} ${dt.getUTCDate()}, ${dt.getUTCFullYear()}`;
}

export function formatMonthDay(value) {
  const dt = parseDate(value);
  if (Number.isNaN(dt.getTime())) return "";
  return `${MONTHS[dt.getUTCMonth()]} ${dt.getUTCDate()}`;
}

export function formatYear(value) {
  const dt = parseDate(value);
  if (Number.isNaN(dt.getTime())) return "";
  return String(dt.getUTCFullYear());
}

export function formatReadingTime(readingTime) {
  if (typeof readingTime !== "number" || Number.isNaN(readingTime)) {
    return "";
  }
  return `${Math.max(1, Math.ceil(readingTime))} min read`;
}

export function authorInitials(name) {
  const cleaned = String(name || "").trim();
  if (!cleaned) return "?";
  const parts = cleaned.split(/\s+/).filter(Boolean);
  if (parts.length >= 2) {
    return `${parts[0][0]}${parts[1][0]}`.toLowerCase();
  }
  return cleaned.slice(0, 2).toLowerCase();
}

export function groupPostsByYear(items) {
  const groups = new Map();
  for (const item of items) {
    const year = formatYear(item.content.metadata.date);
    if (!groups.has(year)) groups.set(year, []);
    groups.get(year).push(item);
  }
  return Array.from(groups.entries()).map(([year, posts]) => ({
    year,
    posts,
  }));
}
