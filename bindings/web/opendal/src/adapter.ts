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

export type ErrorKind =
  | "Unexpected"
  | "Unsupported"
  | "ConfigInvalid"
  | "NotFound"
  | "PermissionDenied"
  | "IsADirectory"
  | "NotADirectory"
  | "AlreadyExists"
  | "RateLimited"
  | "IsSameFile"
  | "ConditionNotMatch"
  | "RangeNotSatisfied"
  | "Conflict"
  | "ChecksumMismatch";

export class OpenDALError extends Error {
  readonly name = "OpenDALError";
  readonly retryStatus: "Permanent" | "Temporary" | "Persistent" = "Permanent";
  readonly requestSigningFailure: boolean = false;
  readonly context: ReadonlyArray<readonly [string, string]> = [];

  constructor(
    readonly kind: ErrorKind,
    readonly operation: string,
    message: string,
  ) {
    super(message);
  }
}

export type BytesRange =
  | { readonly kind: "forward"; readonly offset: bigint; readonly size?: bigint }
  | { readonly kind: "suffix"; readonly length: bigint };

export interface Metadata {
  readonly mode: "file" | "dir" | "unknown";
  readonly contentLength: bigint;
  readonly isDeleted: boolean;
}

export interface ReadOpenResult {
  readonly size?: bigint;
  readonly rangeOffset?: bigint;
  readonly metadata?: Metadata;
  readonly stream: ReadableStream<Uint8Array>;
}

export interface ReaderHandle {
  checkRange(range: BytesRange): void;
  open(range: BytesRange, signal?: AbortSignal): Promise<ReadOpenResult>;
  [Symbol.asyncDispose]?(): Promise<void>;
}

export interface WriterHandle {
  write(chunk: Uint8Array, signal?: AbortSignal): Promise<void>;
  close(signal?: AbortSignal): Promise<Metadata>;
  abort(signal?: AbortSignal): Promise<void>;
}

export interface DeleterHandle {
  delete(path: string, opts?: undefined, signal?: AbortSignal): Promise<void>;
  close(signal?: AbortSignal): Promise<void>;
}

export interface Capability {
  readonly stat: boolean;
  readonly read: boolean;
  readonly readWithSuffix: boolean;
  readonly write: boolean;
  readonly writeCanMulti: boolean;
  readonly delete: boolean;
}

export interface ServiceAdapter extends AsyncDisposable {
  info(): { readonly scheme: string; readonly root: string; readonly name: string };
  capability(): Capability;
  hints(): {
    readonly shared: boolean;
    readonly fileAndDirCoexist: boolean;
    readonly dirStat: boolean;
  };
  stat(path: string, opts?: undefined, signal?: AbortSignal): Promise<Metadata>;
  read(path: string, opts?: undefined, signal?: AbortSignal): Promise<ReaderHandle>;
  write(path: string, opts?: undefined, signal?: AbortSignal): Promise<WriterHandle>;
  delete(): Promise<DeleterHandle>;
}

export type JsHttpTransport = (url: string, init: RequestInit) => Promise<Response>;

export interface ServiceInstance extends AsyncDisposable {
  createAdapter(
    uri: string,
    options: ReadonlyArray<readonly [string, string]>,
    transport: JsHttpTransport,
  ): Promise<ServiceAdapter>;
}

export interface ServicePackage {
  readonly name: string;
  readonly version: string;
  readonly abiVersion: string;
  readonly schemes: readonly string[];
  instantiate(host: object): Promise<ServiceInstance>;
}
