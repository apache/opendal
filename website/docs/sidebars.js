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

// @ts-check

const bindings = require('../data/bindings');

// Only include task pages that the guide ships.
const taskGuides = new Set(['rust', 'dotnet', 'go', 'java', 'nodejs', 'python', 'ruby']);

function langGuide([id, { label, mono }]) {
  const dir = id === 'rust' ? 'core' : `bindings/${id}`;
  const className = `sidebar-lang sidebar-lang-${id}${mono ? ' sidebar-lang-mono' : ''}`;
  const link = { type: 'doc', id: `${dir}/overview` };
  if (!taskGuides.has(id)) {
    return { ...link, label, className };
  }
  return {
    type: 'category',
    label,
    className,
    link,
    collapsed: true,
    items: ['connecting', 'tasks', 'production'].map((page) => `${dir}/${page}`),
  };
}

/** @type {import('@docusaurus/plugin-content-docs').SidebarsConfig} */
const sidebars = {
  docs: [
    // Concepts: read these first, regardless of language.
    'overview',
    'vision',
    'concepts',
    {
      type: 'category',
      label: 'Specifications',
      link: { type: 'doc', id: 'specifications/overview' },
      collapsed: true,
      items: [
        'specifications/checksum',
        'specifications/conditional-operations',
        'specifications/list-resumption',
        'specifications/write-resumption',
        'specifications/metadata',
        'specifications/operator-configuration',
        'specifications/paths-and-directories',
      ],
    },
    {
      type: 'category',
      label: 'Amazon S3',
      items: ['s3/choosing-a-client', 's3/range-reads', 's3/streaming-uploads'],
    },
    // Divider between the shared docs and the per-language guides.
    {
      type: 'html',
      value: '<div class="sidebar-section-label">Languages</div>',
      defaultStyle: false,
    },
    // Languages, flat. Rust (the core) leads; the rest are alphabetical.
    ...Object.entries(bindings).map(langGuide),
  ],
};

module.exports = sidebars;
