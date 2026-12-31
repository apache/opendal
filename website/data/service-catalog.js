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

// Display order for the service directory and the landing page.
const categories = {
  object: "Object Storage",
  file: "File Storage",
  protocol: "Protocols",
  saas: "Cloud SaaS",
  db: "Databases",
  kv: "Key-Value",
};

// Keyed by the scheme in services.json. Icons live under static/img/services/.
const builtins = {
  azblob: { category: "object", title: "Azure Blob Storage", icon: "azure.svg" },
  azdls: { category: "object", title: "Azure Data Lake Storage", icon: "azure.svg" },
  b2: { category: "object", title: "Backblaze B2", icon: "backblaze.png" },
  cos: { category: "object", title: "Tencent Cloud COS", icon: "cos.svg" },
  gcs: { category: "object", title: "Google Cloud Storage", icon: "gcs.png" },
  "gcs-grpc": { category: "object", title: "Google Cloud Storage (gRPC)", icon: "gcs.png" },
  obs: { category: "object", title: "Huawei Cloud OBS", icon: "obs.png" },
  oci: { category: "object", title: "Oracle Cloud Object Storage" },
  oss: { category: "object", title: "Alibaba Cloud OSS", icon: "oss.svg" },
  r2: { category: "object", title: "Cloudflare R2", icon: "cloudflare.ico" },
  s3: { category: "object", title: "Amazon S3", icon: "s3.svg" },
  supabase: { category: "object", title: "Supabase Storage" },
  swift: { category: "object", title: "OpenStack Swift", icon: "openstack.png" },
  tos: { category: "object", title: "Volcengine TOS", icon: "volcengine.png" },
  upyun: { category: "object", title: "Upyun", icon: "upyun.png" },
  "vercel-blob": { category: "object", title: "Vercel Blob", icon: "vercel.png" },

  azfile: { category: "file", title: "Azure Files", icon: "azure.svg" },
  compfs: { category: "file", title: "Local files with compio" },
  dbfs: { category: "file", title: "Databricks File System", icon: "databricks.png" },
  fs: { category: "file", title: "Local file system", icon: "opendal.svg" },
  goosefs: { category: "file", title: "Tencent Cloud GooseFS", icon: "goosefs.svg" },
  hdfs: { category: "file", title: "Hadoop Distributed File System", icon: "hadoop.ico" },
  "hdfs-native": { category: "file", title: "Hadoop HDFS (native)", icon: "hadoop.ico" },
  hf3fs: { category: "file", title: "DeepSeek 3FS" },
  lakefs: { category: "file", title: "lakeFS", icon: "lakefs.ico" },
  memory: { category: "file", title: "In-memory storage" },
  opfs: { category: "file", title: "Origin Private File System", icon: "mdn.svg" },
  webhdfs: { category: "file", title: "Hadoop WebHDFS", icon: "hadoop.ico" },

  ftp: { category: "protocol", title: "File Transfer Protocol", icon: "ftp.png" },
  git: { category: "protocol", title: "Git repositories" },
  http: { category: "protocol", title: "HTTP and HTTPS", icon: "http.png" },
  remotestorage: { category: "protocol", title: "remoteStorage" },
  sftp: { category: "protocol", title: "SSH File Transfer Protocol", icon: "sftp.png" },
  webdav: { category: "protocol", title: "WebDAV", icon: "webdav.png" },

  "aliyun-drive": { category: "saas", title: "Aliyun Drive", icon: "aliyundrive.png" },
  "baidu-netdisk": { category: "saas", title: "Baidu Netdisk" },
  dropbox: { category: "saas", title: "Dropbox", icon: "dropbox.ico" },
  gdrive: { category: "saas", title: "Google Drive", icon: "gdrive.png" },
  ghac: { category: "saas", title: "GitHub Actions Cache", icon: "github.svg" },
  github: { category: "saas", title: "GitHub", icon: "github.svg" },
  hf: { category: "saas", title: "Hugging Face Hub", icon: "huggingface.ico" },
  koofr: { category: "saas", title: "Koofr", icon: "koofr.ico" },
  onedrive: { category: "saas", title: "Microsoft OneDrive", icon: "onedrive.svg" },
  pcloud: { category: "saas", title: "pCloud", icon: "pcloud.png" },
  seafile: { category: "saas", title: "Seafile", icon: "seafile.png" },
  "vercel-artifacts": { category: "saas", title: "Vercel Remote Cache", icon: "vercel.png" },
  "yandex-disk": { category: "saas", title: "Yandex Disk", icon: "yandex.png" },

  d1: { category: "db", title: "Cloudflare D1", icon: "cloudflare.ico" },
  gridfs: { category: "db", title: "MongoDB GridFS", icon: "mongodb.ico" },
  mongodb: { category: "db", title: "MongoDB", icon: "mongodb.ico" },
  mysql: { category: "db", title: "MySQL", icon: "mysql.ico" },
  postgresql: { category: "db", title: "PostgreSQL", icon: "postgresql.ico" },
  sqlite: { category: "db", title: "SQLite", icon: "sqlite.ico" },
  surrealdb: { category: "db", title: "SurrealDB", icon: "surrealdb.svg" },

  cacache: { category: "kv", title: "Content-addressable cache" },
  "cloudflare-kv": { category: "kv", title: "Cloudflare Workers KV", icon: "cloudflare.ico" },
  dashmap: { category: "kv", title: "DashMap" },
  etcd: { category: "kv", title: "etcd", icon: "etcd.png" },
  foundationdb: { category: "kv", title: "FoundationDB", icon: "foundationdb.png" },
  foyer: { category: "kv", title: "Foyer hybrid cache" },
  memcached: { category: "kv", title: "Memcached", icon: "memcached.png" },
  "mini-moka": { category: "kv", title: "Mini Moka cache" },
  moka: { category: "kv", title: "Moka cache" },
  persy: { category: "kv", title: "Persy" },
  redb: { category: "kv", title: "redb" },
  redis: { category: "kv", title: "Redis", icon: "redis.png" },
  rocksdb: { category: "kv", title: "RocksDB", icon: "rocksdb.png" },
  sled: { category: "kv", title: "sled" },
};

module.exports = { categories, builtins };
