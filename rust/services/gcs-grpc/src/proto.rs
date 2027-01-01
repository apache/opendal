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

//! Handwritten protobuf messages and Tonic client for the retained subset of
//! `google.storage.v2.Storage`.
//!
//! Field tags, wire types, oneof layouts, and RPC paths follow
//! `google/storage/v2/storage.proto` from `googleapis`
//! (`2e9c5681901a2eebf7f547f0b60c895b1732415e`).

use std::collections::HashMap;

use bytes::Bytes;
use http::uri::PathAndQuery;
use prost::Message;
use prost_types::Timestamp;
use tonic::client::Grpc;
use tonic::codegen::GrpcMethod;
use tonic::transport::Channel;
use tonic::{IntoRequest, IntoStreamingRequest, Response, Status, Streaming};
use tonic_prost::ProstCodec;

const STORAGE_SERVICE: &str = "google.storage.v2.Storage";

#[derive(Clone, PartialEq, Eq, Hash, prost::Message)]
pub struct DeleteObjectRequest {
    #[prost(string, tag = "1")]
    pub bucket: String,
    #[prost(string, tag = "2")]
    pub object: String,
    #[prost(int64, tag = "4")]
    pub generation: i64,
}

#[derive(Clone, PartialEq, Eq, Hash, prost::Message)]
pub struct CancelResumableWriteRequest {
    #[prost(string, tag = "1")]
    pub upload_id: String,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, prost::Message)]
pub struct CancelResumableWriteResponse {}

#[derive(Clone, PartialEq, Eq, Hash, prost::Message)]
pub struct GetObjectRequest {
    #[prost(string, tag = "1")]
    pub bucket: String,
    #[prost(string, tag = "2")]
    pub object: String,
    #[prost(int64, tag = "3")]
    pub generation: i64,
}

#[derive(Clone, PartialEq, Eq, Hash, prost::Message)]
pub struct ReadObjectRequest {
    #[prost(string, tag = "1")]
    pub bucket: String,
    #[prost(string, tag = "2")]
    pub object: String,
    #[prost(int64, tag = "3")]
    pub generation: i64,
    #[prost(int64, tag = "4")]
    pub read_offset: i64,
    #[prost(int64, tag = "5")]
    pub read_limit: i64,
}

#[derive(Clone, PartialEq, Eq, Hash, prost::Message)]
pub struct ReadObjectResponse {
    #[prost(message, optional, tag = "1")]
    pub checksummed_data: Option<ChecksummedData>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct WriteObjectSpec {
    #[prost(message, optional, tag = "1")]
    pub resource: Option<Object>,
    #[prost(int64, optional, tag = "3")]
    pub if_generation_match: Option<i64>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct WriteObjectRequest {
    #[prost(int64, tag = "3")]
    pub write_offset: i64,
    #[prost(message, optional, tag = "6")]
    pub object_checksums: Option<ObjectChecksums>,
    #[prost(bool, tag = "7")]
    pub finish_write: bool,
    #[prost(oneof = "write_object_request::FirstMessage", tags = "1, 2")]
    pub first_message: Option<write_object_request::FirstMessage>,
    #[prost(oneof = "write_object_request::Data", tags = "4")]
    pub data: Option<write_object_request::Data>,
}

pub mod write_object_request {
    #[derive(Clone, PartialEq, prost::Oneof)]
    pub enum FirstMessage {
        #[prost(string, tag = "1")]
        UploadId(String),
        #[prost(message, tag = "2")]
        WriteObjectSpec(Box<super::WriteObjectSpec>),
    }

    #[derive(Clone, PartialEq, Eq, Hash, prost::Oneof)]
    pub enum Data {
        #[prost(message, tag = "4")]
        ChecksummedData(super::ChecksummedData),
    }
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct WriteObjectResponse {
    #[prost(oneof = "write_object_response::WriteStatus", tags = "1, 2")]
    pub write_status: Option<write_object_response::WriteStatus>,
}

pub mod write_object_response {
    #[derive(Clone, PartialEq, prost::Oneof)]
    pub enum WriteStatus {
        #[prost(int64, tag = "1")]
        PersistedSize(i64),
        #[prost(message, tag = "2")]
        Resource(Box<super::Object>),
    }
}

#[derive(Clone, PartialEq, Eq, Hash, prost::Message)]
pub struct ListObjectsRequest {
    #[prost(string, tag = "1")]
    pub parent: String,
    #[prost(int32, tag = "2")]
    pub page_size: i32,
    #[prost(string, tag = "3")]
    pub page_token: String,
    #[prost(string, tag = "4")]
    pub delimiter: String,
    #[prost(string, tag = "6")]
    pub prefix: String,
    #[prost(string, tag = "10")]
    pub lexicographic_start: String,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct ListObjectsResponse {
    #[prost(message, repeated, tag = "1")]
    pub objects: Vec<Object>,
    #[prost(string, repeated, tag = "2")]
    pub prefixes: Vec<String>,
    #[prost(string, tag = "3")]
    pub next_page_token: String,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct RewriteObjectRequest {
    #[prost(string, tag = "2")]
    pub source_bucket: String,
    #[prost(string, tag = "3")]
    pub source_object: String,
    #[prost(int64, tag = "4")]
    pub source_generation: i64,
    #[prost(string, tag = "5")]
    pub rewrite_token: String,
    #[prost(int64, optional, tag = "7")]
    pub if_generation_match: Option<i64>,
    #[prost(string, tag = "24")]
    pub destination_name: String,
    #[prost(string, tag = "25")]
    pub destination_bucket: String,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct RewriteResponse {
    #[prost(bool, tag = "3")]
    pub done: bool,
    #[prost(string, tag = "4")]
    pub rewrite_token: String,
    #[prost(message, optional, tag = "5")]
    pub resource: Option<Object>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct StartResumableWriteRequest {
    #[prost(message, optional, tag = "1")]
    pub write_object_spec: Option<WriteObjectSpec>,
}

#[derive(Clone, PartialEq, Eq, Hash, prost::Message)]
pub struct StartResumableWriteResponse {
    #[prost(string, tag = "1")]
    pub upload_id: String,
}

#[derive(Clone, PartialEq, Eq, Hash, prost::Message)]
pub struct QueryWriteStatusRequest {
    #[prost(string, tag = "1")]
    pub upload_id: String,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct QueryWriteStatusResponse {
    #[prost(oneof = "query_write_status_response::WriteStatus", tags = "1, 2")]
    pub write_status: Option<query_write_status_response::WriteStatus>,
}

pub mod query_write_status_response {
    #[derive(Clone, PartialEq, prost::Oneof)]
    pub enum WriteStatus {
        #[prost(int64, tag = "1")]
        PersistedSize(i64),
        #[prost(message, tag = "2")]
        Resource(Box<super::Object>),
    }
}

#[derive(Clone, PartialEq, Eq, Hash, prost::Message)]
pub struct ChecksummedData {
    #[prost(bytes = "bytes", tag = "1")]
    pub content: Bytes,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, prost::Message)]
pub struct ObjectChecksums {
    #[prost(fixed32, optional, tag = "1")]
    pub crc32c: Option<u32>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct Object {
    #[prost(string, tag = "1")]
    pub name: String,
    #[prost(string, tag = "2")]
    pub bucket: String,
    #[prost(int64, tag = "3")]
    pub generation: i64,
    #[prost(int64, tag = "6")]
    pub size: i64,
    #[prost(string, tag = "7")]
    pub content_encoding: String,
    #[prost(string, tag = "8")]
    pub content_disposition: String,
    #[prost(string, tag = "9")]
    pub cache_control: String,
    #[prost(string, tag = "13")]
    pub content_type: String,
    #[prost(message, optional, tag = "14")]
    pub create_time: Option<Timestamp>,
    #[prost(message, optional, tag = "16")]
    pub checksums: Option<ObjectChecksums>,
    #[prost(message, optional, tag = "17")]
    pub update_time: Option<Timestamp>,
    #[prost(map = "string, string", tag = "22")]
    pub metadata: HashMap<String, String>,
    #[prost(string, tag = "27")]
    pub etag: String,
}

#[derive(Debug, Clone)]
pub struct StorageClient {
    inner: Grpc<Channel>,
}

impl StorageClient {
    pub fn new(channel: Channel) -> Self {
        Self {
            inner: Grpc::new(channel),
        }
    }

    #[must_use]
    pub fn max_decoding_message_size(mut self, limit: usize) -> Self {
        self.inner = self.inner.max_decoding_message_size(limit);
        self
    }

    async fn ready(&mut self) -> Result<(), Status> {
        self.inner
            .ready()
            .await
            .map_err(|e| Status::unknown(format!("Service was not ready: {e}")))
    }

    async fn unary<Req, Resp>(
        &mut self,
        request: impl IntoRequest<Req>,
        method: &'static str,
        path: &'static str,
    ) -> Result<Response<Resp>, Status>
    where
        Req: Message + 'static,
        Resp: Message + Default + 'static,
    {
        self.ready().await?;
        let mut req = request.into_request();
        req.extensions_mut()
            .insert(GrpcMethod::new(STORAGE_SERVICE, method));
        self.inner
            .unary(req, PathAndQuery::from_static(path), ProstCodec::default())
            .await
    }

    pub async fn delete_object(
        &mut self,
        request: impl IntoRequest<DeleteObjectRequest>,
    ) -> Result<Response<()>, Status> {
        self.unary(
            request,
            "DeleteObject",
            "/google.storage.v2.Storage/DeleteObject",
        )
        .await
    }

    pub async fn cancel_resumable_write(
        &mut self,
        request: impl IntoRequest<CancelResumableWriteRequest>,
    ) -> Result<Response<CancelResumableWriteResponse>, Status> {
        self.unary(
            request,
            "CancelResumableWrite",
            "/google.storage.v2.Storage/CancelResumableWrite",
        )
        .await
    }

    pub async fn get_object(
        &mut self,
        request: impl IntoRequest<GetObjectRequest>,
    ) -> Result<Response<Object>, Status> {
        self.unary(request, "GetObject", "/google.storage.v2.Storage/GetObject")
            .await
    }

    pub async fn read_object(
        &mut self,
        request: impl IntoRequest<ReadObjectRequest>,
    ) -> Result<Response<Streaming<ReadObjectResponse>>, Status> {
        self.ready().await?;
        let mut req = request.into_request();
        req.extensions_mut()
            .insert(GrpcMethod::new(STORAGE_SERVICE, "ReadObject"));
        self.inner
            .server_streaming(
                req,
                PathAndQuery::from_static("/google.storage.v2.Storage/ReadObject"),
                ProstCodec::default(),
            )
            .await
    }

    pub async fn write_object(
        &mut self,
        request: impl IntoStreamingRequest<Message = WriteObjectRequest>,
    ) -> Result<Response<WriteObjectResponse>, Status> {
        self.ready().await?;
        let mut req = request.into_streaming_request();
        req.extensions_mut()
            .insert(GrpcMethod::new(STORAGE_SERVICE, "WriteObject"));
        self.inner
            .client_streaming(
                req,
                PathAndQuery::from_static("/google.storage.v2.Storage/WriteObject"),
                ProstCodec::default(),
            )
            .await
    }

    pub async fn list_objects(
        &mut self,
        request: impl IntoRequest<ListObjectsRequest>,
    ) -> Result<Response<ListObjectsResponse>, Status> {
        self.unary(
            request,
            "ListObjects",
            "/google.storage.v2.Storage/ListObjects",
        )
        .await
    }

    pub async fn rewrite_object(
        &mut self,
        request: impl IntoRequest<RewriteObjectRequest>,
    ) -> Result<Response<RewriteResponse>, Status> {
        self.unary(
            request,
            "RewriteObject",
            "/google.storage.v2.Storage/RewriteObject",
        )
        .await
    }

    pub async fn start_resumable_write(
        &mut self,
        request: impl IntoRequest<StartResumableWriteRequest>,
    ) -> Result<Response<StartResumableWriteResponse>, Status> {
        self.unary(
            request,
            "StartResumableWrite",
            "/google.storage.v2.Storage/StartResumableWrite",
        )
        .await
    }

    pub async fn query_write_status(
        &mut self,
        request: impl IntoRequest<QueryWriteStatusRequest>,
    ) -> Result<Response<QueryWriteStatusResponse>, Status> {
        self.unary(
            request,
            "QueryWriteStatus",
            "/google.storage.v2.Storage/QueryWriteStatus",
        )
        .await
    }
}
