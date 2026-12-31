// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#![cfg(all(target_arch = "wasm32", target_os = "unknown"))]

use futures::StreamExt;
use futures::channel::oneshot;
use futures::future::{Either, select};
use js_sys::{Object, Reflect, Uint8Array};
use opendal_core::{
    BufferStream, BytesRange, Error, Executor, Metadata, Operator, OperatorRegistry, OperatorUri,
    Reader, Writer,
};
use opendal_executor_web::WebExecutor;
use wasm_bindgen::prelude::*;
use web_sys::AbortSignal;

#[wasm_bindgen(module = "@opendal/web")]
extern "C" {
    type OpenDALError;
    #[wasm_bindgen(constructor)]
    fn new(kind: &str, operation: &str, message: &str) -> OpenDALError;
    #[wasm_bindgen(method, setter, js_name = retryStatus)]
    fn set_retry_status(this: &OpenDALError, status: &str);
}

fn error(operation: &str, err: Error) -> JsValue {
    let value = OpenDALError::new(&err.kind().to_string(), operation, err.message());
    if err.is_temporary() {
        value.set_retry_status("Temporary");
    } else if err.is_persistent() {
        value.set_retry_status("Persistent");
    }
    value.into()
}

async fn run<T>(
    operation: &str,
    signal: Option<AbortSignal>,
    work: impl Future<Output = opendal_core::Result<T>>,
) -> Result<T, JsValue> {
    let Some(signal) = signal else {
        return work.await.map_err(|err| error(operation, err));
    };
    if signal.aborted() {
        return Err(signal.reason());
    }
    let (tx, rx) = oneshot::channel();
    let listener = Closure::once(move || {
        let _ = tx.send(());
    });
    let callback = listener.as_ref().unchecked_ref();
    signal.add_event_listener_with_callback("abort", callback)?;
    let result = match select(rx, std::pin::pin!(work)).await {
        Either::Left(_) => Err(signal.reason()),
        Either::Right((result, _)) => result.map_err(|err| error(operation, err)),
    };
    signal.remove_event_listener_with_callback("abort", callback)?;
    result
}

fn object(fields: &[(&str, JsValue)]) -> JsValue {
    let value = Object::new();
    for (key, field) in fields {
        Reflect::set(&value, &(*key).into(), field).expect("plain object property");
    }
    value.into()
}

fn metadata(meta: Metadata) -> JsValue {
    let mode = if meta.is_file() {
        "file"
    } else if meta.is_dir() {
        "dir"
    } else {
        "unknown"
    };
    object(&[
        ("mode", mode.into()),
        ("contentLength", meta.content_length().into()),
        ("isDeleted", meta.is_deleted().into()),
    ])
}

#[wasm_bindgen]
pub struct Adapter(Operator);

impl Adapter {
    pub fn load(
        schemes: &[&str],
        uri: &str,
        options: Vec<String>,
        _transport: JsValue,
    ) -> Result<Self, JsValue> {
        let (pairs, []) = options.as_chunks::<2>() else {
            return Err(OpenDALError::new("ConfigInvalid", "load", "Expected option pairs").into());
        };
        let pairs = pairs
            .iter()
            .map(|[key, value]| (key.clone(), value.clone()));
        let uri = OperatorUri::new(uri, pairs).map_err(|err| error("load", err))?;
        // The global registry includes Memory even when the bundle omits it.
        if !schemes.contains(&uri.scheme()) {
            return Err(
                OpenDALError::new("Unsupported", "load", "Service excluded from bundle").into(),
            );
        }
        #[cfg(feature = "http")]
        let needs_http = uri.scheme() == "s3";
        let op = OperatorRegistry::get()
            .load(uri)
            .map_err(|err| error("load", err))?;
        let ctx = op
            .base_context()
            .with_executor(Executor::with(WebExecutor::default()));
        #[cfg(feature = "http")]
        let ctx = if needs_http {
            use opendal_core::HttpTransporter;
            use opendal_http_transport_web::WebTransport;

            let callback = _transport.dyn_into::<js_sys::Function>().map_err(|_| {
                OpenDALError::new(
                    "ConfigInvalid",
                    "load",
                    "Expected an HTTP transport callback",
                )
            })?;
            ctx.with_http_transport(HttpTransporter::new(WebTransport::new(callback)))
        } else {
            ctx
        };
        Ok(Self(op.with_context(ctx)))
    }
}

#[wasm_bindgen]
impl Adapter {
    pub fn info(&self) -> JsValue {
        let info = self.0.info();
        object(&[
            ("scheme", info.scheme().into()),
            ("name", info.name().into()),
            ("root", info.root().into()),
        ])
    }

    pub fn capability(&self) -> JsValue {
        let cap = self.0.info().capability();
        object(&[
            ("stat", cap.stat().into()),
            ("read", cap.read().into()),
            ("readWithSuffix", cap.read_with_suffix().into()),
            ("write", cap.write().into()),
            ("writeCanMulti", cap.write_can_multi().into()),
            ("delete", cap.delete().into()),
        ])
    }

    pub fn hints(&self) -> JsValue {
        let hints = self.0.info().hints();
        object(&[
            ("shared", hints.shared().into()),
            ("fileAndDirCoexist", hints.file_and_dir_coexist().into()),
            ("dirStat", hints.dir_stat().into()),
        ])
    }

    pub async fn stat(
        &self,
        path: String,
        signal: Option<AbortSignal>,
    ) -> Result<JsValue, JsValue> {
        run("stat", signal, self.0.stat(&path)).await.map(metadata)
    }

    pub async fn read(
        &self,
        path: String,
        signal: Option<AbortSignal>,
    ) -> Result<WebReader, JsValue> {
        // OPFS materializes a whole requested range in one Blob.arrayBuffer().
        run("read", signal, async {
            self.0.reader_with(&path).chunk(1024 * 1024).await
        })
        .await
        .map(WebReader)
    }

    pub async fn write(
        &self,
        path: String,
        signal: Option<AbortSignal>,
    ) -> Result<WebWriter, JsValue> {
        run("write", signal, self.0.writer(&path))
            .await
            .map(WebWriter)
    }

    pub async fn delete(&self, path: String, signal: Option<AbortSignal>) -> Result<(), JsValue> {
        run("delete", signal, self.0.delete(&path)).await
    }
}

#[wasm_bindgen]
pub struct WebReader(Reader);

#[wasm_bindgen]
impl WebReader {
    pub async fn open(
        &self,
        offset: Option<u64>,
        size: Option<u64>,
        signal: Option<AbortSignal>,
    ) -> Result<WebStream, JsValue> {
        let range = match offset {
            Some(offset) => BytesRange::new(offset, size),
            None => BytesRange::suffix(size.unwrap_or_default()),
        };
        run("read", signal, self.0.clone().into_stream(range))
            .await
            .map(WebStream)
    }
}

#[wasm_bindgen]
pub struct WebStream(BufferStream);

#[wasm_bindgen]
impl WebStream {
    pub async fn pull(&mut self, signal: AbortSignal) -> Result<Option<Uint8Array>, JsValue> {
        run("read", Some(signal), async {
            self.0
                .next()
                .await
                .transpose()
                .map(|buf| buf.map(|buf| Uint8Array::from(buf.to_bytes().as_ref())))
        })
        .await
    }
}

#[wasm_bindgen]
pub struct WebWriter(Writer);

#[wasm_bindgen]
impl WebWriter {
    pub async fn write(
        &mut self,
        bytes: Uint8Array,
        signal: Option<AbortSignal>,
    ) -> Result<(), JsValue> {
        run("write", signal, async {
            self.0.write(bytes.to_vec()).await
        })
        .await
    }

    pub async fn close(&mut self, signal: Option<AbortSignal>) -> Result<JsValue, JsValue> {
        run("close", signal, self.0.close()).await.map(metadata)
    }

    pub async fn abort(self, signal: Option<AbortSignal>) -> Result<(), JsValue> {
        let mut writer = self.0;
        run("abort", signal, writer.abort()).await
    }
}
