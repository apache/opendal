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

use bytes::Buf;
use http::{Request, Response, StatusCode, header};
use opendal_core::{raw::*, *};
use opendal_reqsign::new_request_sign_error;
use opendal_reqsign::reqsign_core::Signer;
use reqsign_baidu_netdisk::Credential;
use serde::Deserialize;
use serde_json::{Value, json};

pub const FILE_API: &str = "https://pan.baidu.com/rest/2.0/xpan/file";

pub struct BaiduNetdiskCore {
    pub info: ServiceInfo,
    pub root: String,
    pub signer: Signer<Credential>,
}

impl std::fmt::Debug for BaiduNetdiskCore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BaiduNetdiskCore")
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}

impl BaiduNetdiskCore {
    pub fn absolute_path(&self, path: &str) -> String {
        build_rooted_absolute_path(&self.root, path)
            .trim_end_matches('/')
            .to_string()
    }
    pub async fn sign(&self, req: Request<Buffer>) -> Result<Request<Buffer>> {
        let (mut parts, body) = req.into_parts();
        parts.headers.insert(
            header::USER_AGENT,
            header::HeaderValue::from_static("pan.baidu.com"),
        );
        self.signer
            .sign(&mut parts, None)
            .await
            .map_err(|err| new_request_sign_error(err.into()))?;
        Ok(Request::from_parts(parts, body))
    }

    pub async fn send(&self, ctx: &OperationContext, req: Request<Buffer>) -> Result<Value> {
        let uri = req.uri().clone();
        let method = uri.query().and_then(|query| {
            query
                .split('&')
                .find_map(|pair| pair.strip_prefix("method="))
        });
        let req = self.sign(req).await?;
        let commit = matches!(method, Some("create" | "filemanager"));
        let response = ctx
            .http_transport()
            .send(req)
            .await
            .map_err(|e| if commit { e.set_permanent() } else { e })?;
        parse_response(response, method)
    }
    pub async fn stat(&self, ctx: &OperationContext, path: &str) -> Result<FileMetadata> {
        let query = form_urlencoded::Serializer::new(String::new())
            .append_pair("method", "meta")
            .append_pair("path", &self.absolute_path(path))
            .finish();
        let req = Request::get(format!("{FILE_API}?{query}"))
            .body(Buffer::new())
            .map_err(new_request_build_error)?;
        let response = self.send(ctx, req).await?;
        let result: FileList =
            serde_json::from_value(response).map_err(new_json_deserialize_error)?;
        let file =
            result.list.into_iter().next().ok_or_else(|| {
                Error::new(ErrorKind::NotFound, "Baidu Netdisk path does not exist")
            })?;
        if path.ends_with('/') && file.isdir != 1 {
            return Err(Error::new(ErrorKind::NotFound, "path is not a directory"));
        }
        Ok(file)
    }
    pub async fn create_dir(&self, ctx: &OperationContext, path: &str) -> Result<()> {
        let form = form_urlencoded::Serializer::new(String::new())
            .append_pair("path", &self.absolute_path(path))
            .append_pair("isdir", "1")
            .append_pair("rtype", "0")
            .finish();
        let req = Request::post(format!("{FILE_API}?method=create"))
            .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body(Buffer::from(form))
            .map_err(new_request_build_error)?;
        match self.send(ctx, req).await {
            Ok(_) => Ok(()),
            Err(e) if e.kind() == ErrorKind::AlreadyExists => {
                if self.stat(ctx, path.trim_end_matches('/')).await?.isdir == 1 {
                    Ok(())
                } else {
                    Err(Error::new(ErrorKind::NotADirectory, "path is a file"))
                }
            }
            Err(e) => Err(e),
        }
    }
    pub async fn manage(
        &self,
        ctx: &OperationContext,
        operation: &str,
        files: Value,
    ) -> Result<Value> {
        let form = form_urlencoded::Serializer::new(String::new())
            .append_pair("async", "0")
            .append_pair("ondup", "overwrite")
            .append_pair("filelist", &files.to_string())
            .finish();
        let req = Request::post(format!("{FILE_API}?method=filemanager&opera={operation}"))
            .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body(Buffer::from(form))
            .map_err(new_request_build_error)?;
        let result = self.send(ctx, req).await?;
        if result.get("taskid").is_some() {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "Baidu Netdisk returned an asynchronous task for a synchronous request",
            ));
        }
        let item = result["info"]
            .as_array()
            .and_then(|items| items.first())
            .ok_or_else(|| Error::new(ErrorKind::Unexpected, "missing filemanager result"))?;
        let code = item["errno"]
            .as_i64()
            .ok_or_else(|| Error::new(ErrorKind::Unexpected, "missing filemanager result errno"))?;
        if code != 0 {
            return Err(api_error(code));
        }
        Ok(item.clone())
    }
    pub async fn copy(&self, ctx: &OperationContext, from: &str, to: &str) -> Result<u64> {
        match self.stat(ctx, to).await {
            Ok(file) if file.isdir == 1 => {
                return Err(Error::new(
                    ErrorKind::IsADirectory,
                    "copy destination is a directory",
                ));
            }
            Err(e) if e.kind() != ErrorKind::NotFound => return Err(e),
            _ => {}
        }
        self.create_dir(ctx, get_parent(to)).await?;
        let item = self.manage(ctx, "copy", json!([{"path":self.absolute_path(from),
            "dest":self.absolute_path(get_parent(to)), "newname":get_basename(to), "ondup":"overwrite"}])).await?;
        item["to_fs_id"]
            .as_u64()
            .ok_or_else(|| Error::new(ErrorKind::Unexpected, "missing copy destination ID"))
    }
}

#[derive(Deserialize)]
pub struct FileList {
    pub list: Vec<FileMetadata>,
}

#[derive(Deserialize)]
pub struct FileMetadata {
    pub fs_id: u64,
    pub path: String,
    pub isdir: u8,
    #[serde(default)]
    pub size: u64,
    pub mtime: Option<i64>,
    pub server_mtime: Option<i64>,
    pub dlink: Option<String>,
}

impl FileMetadata {
    pub fn metadata(&self) -> Result<Metadata> {
        let mut metadata = if self.isdir == 1 {
            MetadataBuilder::dir()
        } else {
            MetadataBuilder::file(self.size)
        };
        if let Some(time) = self.server_mtime.or(self.mtime) {
            metadata.last_modified(Timestamp::from_second(time).map_err(|e| {
                Error::new(
                    ErrorKind::Unexpected,
                    "invalid Baidu Netdisk modification time",
                )
                .set_source(e)
            })?);
        }
        Ok(metadata.build())
    }
}

pub fn api_error(code: i64) -> Error {
    let kind = match code {
        -9 | 31066 | 31190 => ErrorKind::NotFound,
        -8 => ErrorKind::AlreadyExists,
        -7 | 6 | 110 | 31024 | 31045 | 20011 => ErrorKind::PermissionDenied,
        // The metadata lookup before upload can return this parameter error for emoji paths.
        31023 => ErrorKind::ConfigInvalid,
        31034 => ErrorKind::RateLimited,
        _ => ErrorKind::Unexpected,
    };
    let error = Error::new(kind, "Baidu Netdisk API request failed")
        .with_context("errno", code.to_string());
    if code == 111 || code == 31034 {
        error.set_temporary()
    } else {
        error
    }
}

fn response_json(response: Response<Buffer>, method: Option<&str>) -> Result<Value> {
    let status = response.status();
    serde_json::from_reader(response.into_body().reader()).map_err(|source| {
        let mut error = if status.is_success() {
            new_json_deserialize_error(source).with_context("status", status.as_str())
        } else {
            http_error(status, method).set_source(source)
        };
        if let Some(method) = method {
            error = error.with_context("baidu_method", method);
        }
        error
    })
}

pub fn parse_response(response: Response<Buffer>, method: Option<&str>) -> Result<Value> {
    check_response(response.status(), response_json(response, method)?, method)
}

fn check_response(status: StatusCode, value: Value, method: Option<&str>) -> Result<Value> {
    if value["error_code"].as_i64() == Some(111) {
        return Err(Error::new(
            ErrorKind::PermissionDenied,
            "Baidu Netdisk access token expired",
        ));
    }
    if value["errno"].as_i64() == Some(12)
        && let Some(items) = value["info"].as_array()
        && let Some(code) = items
            .iter()
            .filter_map(|item| item["errno"].as_i64())
            .find(|code| *code != 0)
    {
        return Err(api_error(code));
    }
    if let Some(code) = value["errno"]
        .as_i64()
        .or_else(|| value["error_code"].as_i64())
        .filter(|code| *code != 0)
    {
        if code == -7
            && let Some(chars) = value["illegal_chars"].as_str().filter(|v| !v.is_empty())
        {
            return Err(Error::new(
                ErrorKind::PermissionDenied,
                "Baidu Netdisk rejected characters in the file name",
            )
            .with_context("errno", "-7")
            .with_context("illegal_chars", chars.to_string()));
        }
        return Err(api_error(code));
    }
    if !status.is_success() {
        return Err(http_error(status, method));
    }
    Ok(value)
}

fn http_error(status: StatusCode, method: Option<&str>) -> Error {
    let kind = match status {
        StatusCode::NOT_FOUND => ErrorKind::NotFound,
        StatusCode::FORBIDDEN | StatusCode::UNAUTHORIZED => ErrorKind::PermissionDenied,
        StatusCode::TOO_MANY_REQUESTS => ErrorKind::RateLimited,
        _ => ErrorKind::Unexpected,
    };
    let error = Error::new(kind, "Baidu Netdisk HTTP request failed")
        .with_context("status", status.as_str());
    // An unclassified server error after a mutation leaves its outcome unknown.
    // Explicit Baidu rejections (including filemanager busy) are parsed first.
    if status == StatusCode::TOO_MANY_REQUESTS
        || (status.is_server_error() && !matches!(method, Some("create" | "filemanager")))
    {
        error.set_temporary()
    } else {
        error
    }
}
