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

use std::borrow::Cow;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use bytes::Buf;
use constants::X_AMZ_OBJECT_SIZE;
use constants::X_AMZ_VERSION_ID;
use crc_fast::CrcAlgorithm;
use crc_fast::checksum_combine;
use http::StatusCode;

use crate::core::parse_error;
use crate::core::*;
use opendal_core::raw::*;
use opendal_core::*;

pub type S3Writers = TwoWays<oio::MultipartWriter<S3Writer>, oio::AppendWriter<S3Writer>>;

pub struct S3Writer {
    core: Arc<S3Core>,
    ctx: OperationContext,

    op: OpWrite,
    path: String,
    verification: Option<WriteVerification>,
    appended: AtomicBool,
}

enum WriteVerification {
    FullObject(FullObjectChecksum),
    PerRequest {
        algorithm: ChecksumAlgorithm,
        require_receipt: bool,
    },
}

impl WriteVerification {
    fn algorithm(&self) -> ChecksumAlgorithm {
        match self {
            Self::FullObject(checksum) => checksum.algorithm,
            Self::PerRequest { algorithm, .. } => *algorithm,
        }
    }
}

struct FullObjectChecksum {
    algorithm: ChecksumAlgorithm,
    expected: Option<String>,
}

impl FullObjectChecksum {
    fn complete_value(&self, parts: &[oio::MultipartPart]) -> Result<Cow<'_, str>> {
        if let Some(expected) = &self.expected {
            return Ok(Cow::Borrowed(expected));
        }
        let crc_algorithm = match self.algorithm {
            ChecksumAlgorithm::Crc32c => CrcAlgorithm::Crc32Iscsi,
            ChecksumAlgorithm::Crc64Nvme => CrcAlgorithm::Crc64Nvme,
            ChecksumAlgorithm::Md5 => {
                unreachable!("only CRC algorithms support full-object verification")
            }
        };
        let algo = self.algorithm.checksum_algo();
        let mut combined = None;
        // MultipartWriter yields parts in submission order even when uploads finish out of order.
        for part in parts {
            let size = part.size.ok_or_else(|| {
                Error::new(
                    ErrorKind::Unexpected,
                    "multipart part is missing its byte length",
                )
                .with_context("part_number", part.part_number.to_string())
            })?;
            let checksum = part
                .checksum
                .as_deref()
                .and_then(|value| parse_s3_checksum(algo, value))
                .ok_or_else(|| {
                    Error::new(
                        ErrorKind::Unexpected,
                        "multipart part is missing a valid checksum",
                    )
                    .with_context("part_number", part.part_number.to_string())
                })?;
            let mut bytes = [0; 8];
            bytes[8 - algo.digest_len()..].copy_from_slice(&checksum.value);
            let part_crc = u64::from_be_bytes(bytes);
            combined = Some(match combined {
                None => part_crc,
                Some(prefix_crc) => checksum_combine(crc_algorithm, prefix_crc, part_crc, size),
            });
        }
        let combined = combined.ok_or_else(|| {
            Error::new(ErrorKind::Unexpected, "multipart upload is missing parts")
        })?;
        Ok(Cow::Owned(
            BASE64_STANDARD.encode(&combined.to_be_bytes()[8 - algo.digest_len()..]),
        ))
    }
}

fn verify_committed_checksum(
    meta: Metadata,
    algorithm: ChecksumAlgorithm,
    sent: &str,
    returned: Option<&str>,
) -> Result<Metadata> {
    let parsed = returned.and_then(|value| parse_s3_checksum(algorithm.checksum_algo(), value));
    match parsed {
        Some(checksum) if returned == Some(sent) => {
            let mut meta = meta.into_builder();
            meta.checksum(checksum);
            Ok(meta.build())
        }
        Some(_) => Err(Error::new(
            ErrorKind::Unexpected,
            "service completed the write but reported a different checksum; \
             the content may have been stored unverified",
        )),
        None => Err(Error::new(
            ErrorKind::Unexpected,
            "service completed the write without confirming the checksum; \
             the content may have been stored unverified",
        )),
    }
}

impl S3Writer {
    pub fn new(core: Arc<S3Core>, ctx: OperationContext, path: &str, op: OpWrite) -> Result<Self> {
        if let Some((size, chunk)) = op.source() {
            if op.append() || op.checksum().is_some() || core.checksum_algorithm.is_some() {
                return Err(Error::new(
                    ErrorKind::Unsupported,
                    "S3 reader input does not support append or write checksums",
                ));
            }
            if size.div_ceil(chunk) > 10_000 {
                return Err(Error::new(
                    ErrorKind::ConfigInvalid,
                    "S3 upload exceeds 10000 parts, increase the chunk size",
                ));
            }
        }
        let provider = core.provider.as_deref().unwrap_or_default();
        let verification = match op.checksum() {
            None => None,
            Some(_) if !core.capability.write_with_checksum() || op.append() => {
                return Err(Error::new(
                    ErrorKind::Unsupported,
                    "S3 write cannot fulfill the checksum intent",
                ));
            }
            Some(intent) if matches!(provider, "rustfs" | "swift") => {
                match intent {
                    WriteChecksum::Any | WriteChecksum::Fast => {
                        Some(WriteVerification::PerRequest {
                            algorithm: ChecksumAlgorithm::Crc32c,
                            // Swift confirms a matching CRC through the upload status.
                            require_receipt: provider == "rustfs",
                        })
                    }
                    _ => {
                        return Err(Error::new(
                            ErrorKind::Unsupported,
                            format!("{provider} supports only Any and Fast write checksum intents"),
                        ));
                    }
                }
            }
            Some(intent) => {
                let (algorithm, expected) = match intent {
                    WriteChecksum::Any | WriteChecksum::Fast => {
                        (core.write_checksum_algorithm(None)?, None)
                    }
                    WriteChecksum::Algo(algo) => (core.write_checksum_algorithm(Some(algo))?, None),
                    WriteChecksum::Expected(checksum) => (
                        core.write_checksum_algorithm(Some(checksum.algo))?,
                        Some(BASE64_STANDARD.encode(checksum.value)),
                    ),
                    _ => {
                        return Err(Error::new(
                            ErrorKind::Unsupported,
                            "S3 does not support the checksum intent",
                        ));
                    }
                };
                Some(WriteVerification::FullObject(FullObjectChecksum {
                    algorithm,
                    expected,
                }))
            }
        };
        Ok(Self {
            core,
            ctx,
            path: path.to_string(),
            verification,
            op,
            appended: AtomicBool::new(false),
        })
    }

    fn parse_header_into_meta(path: &str, headers: &http::HeaderMap) -> Result<Metadata> {
        let mut meta = if path.ends_with('/') {
            MetadataBuilder::dir()
        } else {
            MetadataBuilder::unknown()
        };
        if let Some(etag) = parse_etag(headers)? {
            meta.etag(etag);
        }
        if let Some(version) = parse_header_to_str(headers, X_AMZ_VERSION_ID)? {
            meta.version(version);
        }
        if !path.ends_with('/')
            && let Some(value) =
                parse_header_to_str(headers, X_AMZ_OBJECT_SIZE)?.and_then(|size| size.parse().ok())
        {
            meta.set_file(value);
        }
        Ok(meta.build())
    }

    fn error_context(&self, service_operation: ServiceOperation) -> ErrorContext {
        ErrorContext::new(service_operation).with_caller_condition(self.op.is_conditional())
    }

    fn full_object_checksum(&self) -> Option<&FullObjectChecksum> {
        match &self.verification {
            Some(WriteVerification::FullObject(checksum)) => Some(checksum),
            _ => None,
        }
    }
    fn finish_put(
        &self,
        resp: http::Response<Buffer>,
        checksum: Option<(ChecksumAlgorithm, Cow<'_, str>)>,
        expected: Option<&str>,
    ) -> Result<Metadata> {
        let status = resp.status();

        let meta = S3Writer::parse_header_into_meta(&self.path, resp.headers())?;

        match status {
            StatusCode::CREATED | StatusCode::OK => {
                let Some((algorithm, sent)) = checksum else {
                    return Ok(meta);
                };
                if matches!(
                    self.verification,
                    Some(WriteVerification::PerRequest {
                        require_receipt: false,
                        ..
                    })
                ) {
                    return Ok(meta);
                }
                let returned = resp
                    .headers()
                    .get(algorithm.to_header_name())
                    .and_then(|value| value.to_str().ok());
                verify_committed_checksum(meta, algorithm, &sent, returned)
            }
            _ => {
                let err = parse_error(self.error_context(ServiceOperation("PutObject")), resp);
                if err.kind() == ErrorKind::ChecksumMismatch
                    && checksum.is_some()
                    && expected.is_none()
                {
                    // The writer retains the body and can retry a rejected computed checksum.
                    return Err(err.set_temporary());
                }
                if self.op.if_match().is_some() && err.kind() == ErrorKind::NotFound {
                    Err(Error::new(
                        ErrorKind::ConditionNotMatch,
                        "write precondition requires a live target",
                    ))
                } else {
                    Err(err)
                }
            }
        }
    }

    fn finish_part(
        &self,
        resp: http::Response<Buffer>,
        part_number: usize,
        size: u64,
        checksum: Option<String>,
    ) -> Result<oio::MultipartPart> {
        let status = resp.status();

        match status {
            StatusCode::OK => {
                let etag = parse_etag(resp.headers())?
                    .ok_or_else(|| {
                        Error::new(
                            ErrorKind::Unexpected,
                            "ETag not present in returning response",
                        )
                    })?
                    .to_string();

                let checksum = match &self.verification {
                    Some(WriteVerification::PerRequest {
                        algorithm,
                        require_receipt: true,
                    }) => {
                        let receipt = resp
                            .headers()
                            .get(algorithm.to_header_name())
                            .and_then(|value| value.to_str().ok());
                        if receipt != checksum.as_deref() {
                            let error = match receipt.and_then(|value| {
                                parse_s3_checksum(algorithm.checksum_algo(), value)
                            }) {
                                Some(_) => Error::new(
                                    ErrorKind::ChecksumMismatch,
                                    "S3 part receipt differs from the uploaded checksum",
                                ),
                                None => Error::new(
                                    ErrorKind::Unexpected,
                                    "S3 did not return a valid part checksum",
                                ),
                            };
                            // Replaying the original bytes under the same part number is safe.
                            return Err(error
                                .with_context("part_number", part_number)
                                .set_temporary());
                        }
                        None
                    }
                    Some(WriteVerification::PerRequest { .. }) => None,
                    _ => checksum,
                };
                Ok(oio::MultipartPart {
                    part_number,
                    etag,
                    checksum,
                    size: Some(size),
                })
            }
            _ => {
                let err = parse_error(ErrorContext::new(ServiceOperation("UploadPart")), resp);
                if err.kind() == ErrorKind::ChecksumMismatch && self.verification.is_some() {
                    // UploadPart always uses a checksum computed over its replayable buffer.
                    return Err(err.set_temporary());
                }
                Err(err)
            }
        }
    }
}

impl oio::MultipartWrite for S3Writer {
    fn can_resume(&self) -> bool {
        self.core.capability.write_with_resume_token()
    }

    fn encode_resume_token(&self, upload_id: &str) -> String {
        let chunk = self.op.resume_chunk().unwrap_or_default();
        format!("v1:{chunk}:{upload_id}")
    }

    async fn list_parts(&self) -> Result<(String, Vec<oio::MultipartPart>)> {
        let invalid = || Error::new(ErrorKind::ConfigInvalid, "invalid S3 upload checkpoint");
        let (chunk, upload_id) = self
            .op
            .resume_token()
            .and_then(|token| token.strip_prefix("v1:"))
            .and_then(|token| token.split_once(':'))
            .filter(|(_, id)| !id.is_empty())
            .ok_or_else(invalid)?;
        let chunk = chunk.parse::<u64>().map_err(|_| invalid())?;
        let min_size = self.core.capability.write_multi_min_size().ok_or_else(|| {
            Error::new(ErrorKind::Unsupported, "S3 multipart writes are disabled")
        })?;
        if chunk != 0
            && (chunk < min_size
                || self
                    .core
                    .capability
                    .write_multi_max_size()
                    .is_some_and(|max| chunk > max))
        {
            return Err(invalid());
        }
        self.op
            .restore_resume_chunk(usize::try_from(chunk).map_err(|_| invalid())?)?;
        let algorithm = self
            .verification
            .as_ref()
            .map(WriteVerification::algorithm)
            .or(self.core.checksum_algorithm);
        let mut parts = Vec::new();
        let mut marker = None;
        'pages: loop {
            let page = self
                .core
                .s3_list_parts(&self.ctx, &self.path, upload_id, marker)
                .await?;
            for part in page.parts {
                if part.part_number > parts.len() + 1
                    || part.size < min_size
                    || (chunk != 0 && part.size != chunk)
                {
                    break 'pages;
                }
                if part.part_number != parts.len() + 1
                    || part.part_number > 10000
                    || part.etag.is_empty()
                {
                    return Err(Error::new(
                        ErrorKind::Unexpected,
                        "invalid S3 multipart part record",
                    ));
                }
                let checksum = match algorithm {
                    Some(ChecksumAlgorithm::Crc32c) => part.checksum_crc32c,
                    Some(ChecksumAlgorithm::Crc64Nvme) => part.checksum_crc64nvme,
                    _ => None,
                };
                if let Some(algorithm) = algorithm
                    && checksum
                        .as_deref()
                        .and_then(|v| parse_s3_checksum(algorithm.checksum_algo(), v))
                        .is_none()
                {
                    return Err(Error::new(
                        ErrorKind::Unexpected,
                        "missing or invalid S3 part checksum",
                    ));
                }
                parts.push(oio::MultipartPart {
                    part_number: part.part_number,
                    etag: part.etag,
                    checksum,
                    size: Some(part.size),
                });
                // With variable boundaries, filling a gap can shift every later
                // source offset. Only part one always starts at byte zero.
                if chunk == 0 {
                    break 'pages;
                }
            }
            if !page.is_truncated {
                break;
            }
            if page.next_part_number_marker != Some(parts.len())
                || parts.len() <= marker.unwrap_or_default()
            {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "invalid S3 part number marker",
                ));
            }
            marker = page.next_part_number_marker;
        }
        Ok((upload_id.to_owned(), parts))
    }

    fn source_size(&self) -> Option<u64> {
        self.op.source().map(|(size, _)| size)
    }

    async fn write_once_source(
        &self,
        reader: Reader,
        range: std::ops::Range<u64>,
    ) -> Result<Metadata> {
        let req = self.core.s3_put_object_request(
            &self.path,
            Some(range.end - range.start),
            &self.op,
            None,
            Buffer::new(),
        )?;
        let resp = self.core.send_source(&self.ctx, req, reader, range).await?;
        self.finish_put(resp, None, None)
    }

    async fn write_part_source(
        &self,
        upload_id: &str,
        part_number: usize,
        reader: Reader,
        range: std::ops::Range<u64>,
    ) -> Result<oio::MultipartPart> {
        let part_number = part_number + 1;
        let size = range.end - range.start;
        let req = self.core.s3_upload_part_request(
            &self.path,
            upload_id,
            part_number,
            size,
            Buffer::new(),
            None,
        )?;
        let resp = self.core.send_source(&self.ctx, req, reader, range).await?;
        self.finish_part(resp, part_number, size, None)
    }

    async fn write_once(&self, size: u64, body: Buffer) -> Result<Metadata> {
        let expected = self
            .full_object_checksum()
            .and_then(|checksum| checksum.expected.as_deref());
        let checksum = self.verification.as_ref().map(|verification| {
            let algorithm = verification.algorithm();
            let value = match expected {
                Some(expected) => Cow::Borrowed(expected),
                None => Cow::Owned(algorithm.calculate(&body)),
            };
            (algorithm, value)
        });
        let req = self.core.s3_put_object_request(
            &self.path,
            Some(size),
            &self.op,
            checksum
                .as_ref()
                .map(|(algorithm, value)| (*algorithm, value.as_ref())),
            body,
        )?;

        let resp = self.core.send(&self.ctx, req).await?;

        self.finish_put(resp, checksum, expected)
    }

    async fn initiate_part(&self) -> Result<String> {
        let resp = self
            .core
            .s3_initiate_multipart_upload(
                &self.ctx,
                &self.path,
                &self.op,
                self.full_object_checksum()
                    .map(|checksum| checksum.algorithm),
            )
            .await?;

        let status = resp.status();

        match status {
            StatusCode::OK => {
                let bs = resp.into_body();

                let result: InitiateMultipartUploadResult =
                    quick_xml::de::from_reader(bs.reader()).map_err(new_xml_deserialize_error)?;

                Ok(result.upload_id)
            }
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("CreateMultipartUpload")),
                resp,
            )),
        }
    }

    async fn write_part(
        &self,
        upload_id: &str,
        part_number: usize,
        size: u64,
        body: Buffer,
    ) -> Result<oio::MultipartPart> {
        // AWS S3 requires part number must between [1..=10000]
        let part_number = part_number + 1;

        let algorithm = self
            .verification
            .as_ref()
            .map(WriteVerification::algorithm)
            .or(self.core.checksum_algorithm);
        let checksum = algorithm.map(|algorithm| algorithm.calculate(&body));

        let req = self.core.s3_upload_part_request(
            &self.path,
            upload_id,
            part_number,
            size,
            body,
            algorithm.zip(checksum.as_deref()),
        )?;

        let resp = self.core.send(&self.ctx, req).await?;

        self.finish_part(resp, part_number, size, checksum)
    }

    fn check_copy_part(&self) -> Result<()> {
        if self.verification.is_some() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "S3 checksum writes require uploading the copied bytes",
            ));
        }
        Ok(())
    }

    async fn copy_part(
        &self,
        upload_id: &str,
        part_number: usize,
        path: &str,
        args: OpRead,
        range: BytesRange,
    ) -> Result<oio::MultipartPart> {
        let size = range
            .size()
            .expect("multipart writer copy range must be bounded");
        let part_number = part_number + 1;
        let error_context = ErrorContext::new(ServiceOperation("UploadPartCopy"))
            .with_caller_condition(args.is_conditional());
        let req = self
            .core
            .s3_upload_part_copy_request(S3UploadPartCopyRequest {
                from: path,
                to: &self.path,
                source_version: args.version(),
                if_match: args.if_match(),
                if_none_match: args.if_none_match(),
                if_modified_since: args.if_modified_since(),
                if_unmodified_since: args.if_unmodified_since(),
                upload_id,
                part_number,
                range,
                operation: Operation::Write,
            })?;

        let resp = self.core.send_iam(&self.ctx, req).await?;
        match resp.status() {
            StatusCode::OK => {
                let result: CopyObjectResult =
                    quick_xml::de::from_reader(resp.body().clone().reader())
                        .map_err(new_xml_deserialize_error)?;

                // S3 may return 200 OK with an <Error> body for UploadPartCopy.
                if result.etag.is_empty() {
                    return Err(parse_error(error_context, resp));
                }

                Ok(oio::MultipartPart {
                    part_number,
                    etag: result.etag,
                    checksum: None,
                    size: Some(size),
                })
            }
            _ => Err(parse_error(error_context, resp)),
        }
    }

    async fn complete_part(
        &self,
        upload_id: &str,
        parts: &[oio::MultipartPart],
    ) -> Result<Metadata> {
        let full_object_checksum = self
            .full_object_checksum()
            .map(|checksum| Ok::<_, Error>((checksum, checksum.complete_value(parts)?)))
            .transpose()?;
        let algorithm = match &self.verification {
            Some(WriteVerification::PerRequest { .. }) => None,
            Some(WriteVerification::FullObject(checksum)) => Some(checksum.algorithm),
            None => self.core.checksum_algorithm,
        };
        let parts = parts
            .iter()
            .map(|p| match algorithm {
                Some(ChecksumAlgorithm::Crc32c) => CompleteMultipartUploadRequestPart {
                    part_number: p.part_number,
                    etag: p.etag.clone(),
                    checksum_crc32c: p.checksum.clone(),
                    ..Default::default()
                },
                Some(ChecksumAlgorithm::Crc64Nvme) => CompleteMultipartUploadRequestPart {
                    part_number: p.part_number,
                    etag: p.etag.clone(),
                    checksum_crc64nvme: p.checksum.clone(),
                    ..Default::default()
                },
                None | Some(ChecksumAlgorithm::Md5) => CompleteMultipartUploadRequestPart {
                    part_number: p.part_number,
                    etag: p.etag.clone(),
                    ..Default::default()
                },
            })
            .collect();

        let resp = self
            .core
            .s3_complete_multipart_upload(
                &self.ctx,
                &self.path,
                upload_id,
                parts,
                &self.op,
                full_object_checksum
                    .as_ref()
                    .map(|(checksum, value)| (checksum.algorithm, value.as_ref())),
            )
            .await?;

        let status = resp.status();

        let meta = S3Writer::parse_header_into_meta(&self.path, resp.headers())?;

        match status {
            StatusCode::OK => {
                // still check if there is any error because S3 might return error for status code 200
                // https://docs.aws.amazon.com/AmazonS3/latest/API/API_CompleteMultipartUpload.html#API_CompleteMultipartUpload_Example_4
                let ret: CompleteMultipartUploadResult =
                    quick_xml::de::from_reader(resp.body().clone().reader())
                        .map_err(new_xml_deserialize_error)?;
                if !ret.code.is_empty() || ret.etag.is_empty() {
                    let err = parse_error(
                        self.error_context(ServiceOperation("CompleteMultipartUpload")),
                        resp,
                    );
                    return if self.op.if_match().is_some() && err.kind() == ErrorKind::NotFound {
                        Err(Error::new(
                            ErrorKind::ConditionNotMatch,
                            "write precondition requires a live target",
                        ))
                    } else {
                        Err(err)
                    };
                }
                let mut meta = meta.into_builder();
                meta.etag(&ret.etag);
                let Some((checksum, sent)) = full_object_checksum else {
                    return Ok(meta.build());
                };
                let mut returned = match checksum.algorithm {
                    ChecksumAlgorithm::Crc32c => ret.checksum_crc32c.as_deref(),
                    ChecksumAlgorithm::Crc64Nvme => ret.checksum_crc64nvme.as_deref(),
                    ChecksumAlgorithm::Md5 => {
                        unreachable!("only CRC algorithms support full-object verification")
                    }
                };
                if ret
                    .checksum_type
                    .as_deref()
                    .is_some_and(|kind| kind != "FULL_OBJECT")
                {
                    returned = None;
                }
                verify_committed_checksum(meta.build(), checksum.algorithm, &sent, returned)
            }
            _ => {
                let err = parse_error(
                    self.error_context(ServiceOperation("CompleteMultipartUpload")),
                    resp,
                );
                if self.op.if_match().is_some() && err.kind() == ErrorKind::NotFound {
                    Err(Error::new(
                        ErrorKind::ConditionNotMatch,
                        "write precondition requires a live target",
                    ))
                } else {
                    Err(err)
                }
            }
        }
    }

    async fn abort_part(&self, upload_id: &str) -> Result<()> {
        self.core
            .s3_abort_multipart_upload(&self.ctx, &self.path, upload_id, Operation::Write)
            .await
    }
}

impl oio::AppendWrite for S3Writer {
    async fn offset(&self) -> Result<u64> {
        let resp = self
            .core
            .s3_head_object(&self.ctx, &self.path, OpStat::default())
            .await?;

        let status = resp.status();

        match status {
            StatusCode::OK => Ok(parse_content_length(resp.headers())?.unwrap_or_default()),
            StatusCode::NOT_FOUND => Ok(0),
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("HeadObject")),
                resp,
            )),
        }
    }

    async fn append(&self, offset: u64, size: u64, body: Buffer) -> Result<Metadata> {
        let include_conditions = !self.appended.load(Ordering::Relaxed);
        let error_ctx = if include_conditions {
            self.error_context(ServiceOperation("PutObject"))
        } else {
            ErrorContext::new(ServiceOperation("PutObject"))
        };
        let req = self.core.s3_append_object_request(
            &self.path,
            offset,
            size,
            &self.op,
            include_conditions,
            body,
        )?;

        let resp = self.core.send(&self.ctx, req).await?;

        let status = resp.status();

        let meta = S3Writer::parse_header_into_meta(&self.path, resp.headers())?;

        match status {
            StatusCode::CREATED | StatusCode::OK => {
                self.appended.store(true, Ordering::Relaxed);
                Ok(meta)
            }
            _ => {
                let err = parse_error(error_ctx, resp);
                if include_conditions
                    && self.op.if_match().is_some()
                    && err.kind() == ErrorKind::NotFound
                {
                    Err(Error::new(
                        ErrorKind::ConditionNotMatch,
                        "write precondition requires a live target",
                    ))
                } else {
                    Err(err)
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use http::Method;
    use http::Request;
    use http::Response;
    use http::StatusCode;
    use http::header::ETAG;
    use opendal_core::*;

    use crate::backend::S3Builder;

    struct ResumeTransport;

    impl HttpTransport for ResumeTransport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            let query = req.uri().query().unwrap();
            let (status, body) = match (req.method(), query) {
                (&Method::GET, "uploadId=private") => (
                    200,
                    "<ListPartsResult><IsTruncated>true</IsTruncated><NextPartNumberMarker>1</NextPartNumberMarker><Part><PartNumber>1</PartNumber><Size>5242880</Size><ETag>first</ETag></Part></ListPartsResult>",
                ),
                (&Method::GET, "uploadId=private&part-number-marker=1") => (
                    200,
                    "<ListPartsResult><IsTruncated>false</IsTruncated><Part><PartNumber>2</PartNumber><Size>5242880</Size><ETag>second</ETag></Part><Part><PartNumber>4</PartNumber><Size>5242880</Size><ETag>orphan</ETag></Part></ListPartsResult>",
                ),
                (&Method::GET, "uploadId=tail") => (
                    200,
                    "<ListPartsResult><IsTruncated>false</IsTruncated><Part><PartNumber>1</PartNumber><Size>6291456</Size><ETag>first</ETag></Part><Part><PartNumber>2</PartNumber><Size>5242880</Size><ETag>tail</ETag></Part></ListPartsResult>",
                ),
                (&Method::PUT, "partNumber=2&uploadId=tail") => {
                    assert_eq!(req.body().len(), 6 * 1024 * 1024);
                    (503, "<Error><Code>SlowDown</Code></Error>")
                }
                (&Method::GET, "uploadId=short") => (
                    200,
                    "<ListPartsResult><IsTruncated>false</IsTruncated><Part><PartNumber>1</PartNumber><Size>1</Size><ETag>tail</ETag></Part></ListPartsResult>",
                ),
                (&Method::GET, "uploadId=expired") => (
                    404,
                    "<Error><Code>NoSuchUpload</Code><Message>expired</Message></Error>",
                ),
                (&Method::PUT, "partNumber=3&uploadId=private") => (
                    503,
                    "<Error><Code>SlowDown</Code><Message>private</Message></Error>",
                ),
                (&Method::DELETE, "uploadId=private") => (204, ""),
                _ => panic!("unexpected multipart request"),
            };
            Ok(Response::builder()
                .status(status)
                .body(HttpBody::new(
                    futures::stream::iter([Ok(Buffer::from(body))]),
                    Some(body.len() as u64),
                ))
                .unwrap())
        }
    }

    fn resume_operator() -> Result<Operator> {
        Ok(Operator::new(
            S3Builder::default()
                .bucket("example")
                .region("us-west-2")
                .skip_signature(),
        )?
        .with_context(
            OperationContext::new().with_http_transport(HttpTransporter::new(ResumeTransport)),
        ))
    }

    #[tokio::test]
    async fn resume_restores_chunk_before_replacing_a_short_final_part() -> Result<()> {
        let op = resume_operator()?;
        let token = "v1:6291456:tail";
        let mut writer = op.writer_with("key").resume_token(token).await?;
        assert_eq!(writer.position(), 6 * 1024 * 1024);
        // A single large write must still send a 6 MiB replacement for part 2.
        writer.write(vec![0; 6 * 1024 * 1024 + 1]).await?;
        assert!(writer.close().await.unwrap_err().is_temporary());
        assert_eq!(writer.resume_token()?.as_deref(), Some(token));
        Ok(())
    }

    #[tokio::test]
    async fn resume_rejects_incompatible_boundaries_before_listing() -> Result<()> {
        let op = resume_operator()?;
        for (token, chunk) in [
            ("v1:6291456:hidden", 5242880),
            ("v1:6291456:hidden", 0),
            ("v1:0:hidden", 5242880),
            ("hidden", 0),
            ("v1:1:hidden", 1),
            ("v1:0:", 0),
        ] {
            let err = op
                .writer_with("key")
                .chunk(chunk)
                .resume_token(token)
                .await
                .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
            assert!(!format!("{err:?}").contains("hidden"));
        }
        Ok(())
    }

    #[tokio::test]
    async fn resume_reconciles_pages_before_writing_and_retains_failed_sessions() -> Result<()> {
        let op = resume_operator()?;
        let token = "v1:5242880:private";
        let mut w = op.writer_with("key").resume_token(token).await?;
        assert_eq!(w.position(), 10485760);
        w.write("tail").await?;
        assert_eq!(w.position(), 10485764);
        let err = w.close().await.unwrap_err();
        assert!(err.is_temporary());
        assert!(!format!("{err:?}").contains("private"));
        assert_eq!(w.resume_token()?.as_deref(), Some(token));
        w.abort().await?;
        assert!(w.resume_token()?.is_none());
        let short = op.writer_with("key").resume_token("v1:0:short").await?;
        assert_eq!(short.position(), 0);
        let resumed = op.writer_with("key").chunk(1).resume_token(token).await?;
        assert_eq!(resumed.into_sink().position(), 10485760);
        let variable = op
            .writer_with("key")
            .chunk(0)
            .resume_token("v1:0:private")
            .await?;
        assert_eq!(variable.position(), 5242880);
        let tail = op
            .writer_with("key")
            .resume_token("v1:6291456:private")
            .await?;
        assert_eq!(tail.position(), 0);
        let err = op
            .writer_with("key")
            .resume_token("v1:0:expired")
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::NotFound);
        assert!(!format!("{err:?}").contains("expired"));
        Ok(())
    }

    #[derive(Clone)]
    struct MultipartCompleteTransport {
        complete_body: Option<&'static str>,
        part_receipt: Option<&'static str>,
    }

    impl HttpTransport for MultipartCompleteTransport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            let query = req.uri().query().unwrap_or_default();
            match (req.method(), query) {
                (&Method::POST, "uploads") => {
                    let body = Buffer::from(Bytes::from_static(
                        b"<InitiateMultipartUploadResult><UploadId>u1</UploadId></InitiateMultipartUploadResult>",
                    ));
                    let size = body.len() as u64;
                    Ok(Response::builder()
                        .status(StatusCode::OK)
                        .body(HttpBody::new(
                            futures::stream::iter(vec![Ok(body)]),
                            Some(size),
                        ))
                        .expect("mock response must build"))
                }
                (&Method::PUT, q) if q.contains("partNumber=") => {
                    let mut response = Response::builder()
                        .status(StatusCode::OK)
                        .header(ETAG, "\"part-etag\"");
                    if let Some(receipt) = self.part_receipt {
                        response = response.header("x-amz-checksum-crc32c", receipt);
                    }
                    Ok(response
                        .body(HttpBody::new(futures::stream::empty(), Some(0)))
                        .expect("mock response must build"))
                }
                (&Method::POST, q) if q.contains("uploadId=u1") => {
                    let complete_body = self
                        .complete_body
                        .expect("a failed part check must prevent CompleteMultipartUpload");
                    let body = Buffer::from(Bytes::from_static(complete_body.as_bytes()));
                    let size = body.len() as u64;
                    Ok(Response::builder()
                        .status(StatusCode::OK)
                        .body(HttpBody::new(
                            futures::stream::iter(vec![Ok(body)]),
                            Some(size),
                        ))
                        .expect("mock response must build"))
                }
                (method, q) => panic!("unexpected request: {method} ?{q}"),
            }
        }
    }

    #[tokio::test]
    async fn checkpoint_follows_lazy_multipart_session_lifetime() -> Result<()> {
        const CHUNK: usize = 5 * 1024 * 1024;
        let op = Operator::new(S3Builder::default().bucket("example").region("us-east-1").skip_signature())?
            .with_context(OperationContext::new().with_http_transport(HttpTransporter::new(MultipartCompleteTransport {
                complete_body: Some("<CompleteMultipartUploadResult><ETag>final</ETag></CompleteMultipartUploadResult>"),
                part_receipt: None,
            })));
        let mut w = op.writer_with("target").chunk(CHUNK).await?;
        assert!(w.resume_token()?.is_none());
        w.write(vec![0u8; 2 * CHUNK]).await?;
        assert!(w.resume_token()?.is_none());
        w.write("x").await?;
        assert_eq!(w.resume_token()?.as_deref(), Some("v1:5242880:u1"));
        assert_eq!(w.close().await?.content_length(), (2 * CHUNK + 1) as u64);
        assert!(w.resume_token()?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn complete_part_rejects_empty_etag_and_200_xml_errors() {
        const PART_SIZE: usize = 5 * 1024 * 1024;
        let part_payload = Bytes::from(vec![0u8; PART_SIZE]);

        for (body, expected_kind, expected_temporary) in [
            (
                "<CompleteMultipartUploadResult/>",
                ErrorKind::Unexpected,
                false,
            ),
            (
                "<Error><Message>missing code</Message></Error>",
                ErrorKind::Unexpected,
                false,
            ),
            (
                "<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>",
                ErrorKind::Unexpected,
                false,
            ),
            (
                "<Error><Code>InternalError</Code><Message>retry me</Message></Error>",
                ErrorKind::Unexpected,
                true,
            ),
        ] {
            let op = Operator::new(
                S3Builder::default()
                    .bucket("example")
                    .region("us-east-1")
                    .skip_signature()
                    .disable_config_load()
                    .disable_ec2_metadata(),
            )
            .expect("S3 operator must build")
            .with_context(
                OperationContext::new().with_http_transport(HttpTransporter::new(
                    MultipartCompleteTransport {
                        complete_body: Some(body),
                        part_receipt: None,
                    },
                )),
            );

            let mut writer = op.writer("object.bin").await.expect("writer must open");
            writer
                .write(part_payload.clone())
                .await
                .expect("first 5 MiB part");
            writer.write("tail").await.expect("second part");
            let err = writer
                .close()
                .await
                .expect_err("complete_part must reject empty ETag / 200-OK XML error");
            assert_eq!(err.kind(), expected_kind, "body={body}");
            assert_eq!(err.is_temporary(), expected_temporary, "body={body}");
        }
    }

    #[tokio::test]
    async fn rustfs_requires_matching_part_checksum_before_completion() -> Result<()> {
        const PART_SIZE: usize = 5 * 1024 * 1024;
        let part_payload = Bytes::from(vec![0; PART_SIZE]);
        for (part_receipt, expected_kind) in [
            (None, ErrorKind::Unexpected),
            (Some("invalid"), ErrorKind::Unexpected),
            (Some("AQIDBA=="), ErrorKind::ChecksumMismatch),
        ] {
            let op = Operator::new(
                crate::S3::default()
                    .provider("rustfs")
                    .bucket("example")
                    .endpoint("http://127.0.0.1:9000")
                    .access_key_id("test-key")
                    .secret_access_key("test-secret")
                    .disable_config_load(),
            )?
            .with_context(OperationContext::new().with_http_transport(
                HttpTransporter::new(MultipartCompleteTransport {
                    complete_body: None,
                    part_receipt,
                }),
            ));
            let mut writer = op
                .writer_with("object.bin")
                .chunk(PART_SIZE)
                .checksum(WriteChecksum::Fast)
                .await?;
            writer.write(part_payload.clone()).await?;
            writer.write("tail").await?;
            let err = writer.close().await.expect_err("part receipt must fail");
            assert_eq!(err.kind(), expected_kind, "receipt={part_receipt:?}");
            assert!(err.is_temporary(), "receipt={part_receipt:?}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn reader_write_checks_plan_before_initiation_and_aborts_unsupported_transport()
    -> Result<()> {
        use std::sync::{Arc, Mutex};
        #[derive(Default, Clone)]
        struct BufferedOnly(Arc<Mutex<Vec<Method>>>);
        impl HttpTransport for BufferedOnly {
            async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
                self.0.lock().unwrap().push(req.method().clone());
                if req.method() == Method::DELETE {
                    assert_eq!(req.uri().query(), Some("uploadId=u1"));
                    return Ok(Response::builder()
                        .status(StatusCode::NO_CONTENT)
                        .body(HttpBody::new(futures::stream::empty(), Some(0)))
                        .unwrap());
                }
                MultipartCompleteTransport {
                    complete_body: None,
                    part_receipt: None,
                }
                .fetch(req)
                .await
            }
        }
        let transport = BufferedOnly::default();
        let build = |builder: S3Builder| -> Result<_> {
            Ok(Operator::new(
                builder
                    .bucket("example")
                    .region("us-west-2")
                    .skip_signature(),
            )?
            .with_context(
                OperationContext::new()
                    .with_http_transport(HttpTransporter::new(transport.clone())),
            ))
        };
        let source = Operator::new(services::Memory::default())?
            .reader("source")
            .await?;
        let op = build(S3Builder::default())?;
        let checksum = build(S3Builder::default().checksum_algorithm("crc32c"))?;
        let chunk = 5 * 1024 * 1024;
        let err = op
            .write_with("too-many", (source.clone(), 0..10_000 * chunk + 1))
            .chunk(chunk as usize)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
        let err = checksum
            .write("verified", (source.clone(), 0..chunk + 1))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unsupported);
        assert!(transport.0.lock().unwrap().is_empty());
        let err = op
            .write("unsupported", (source, 0..chunk + 1))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unsupported);
        assert_eq!(*transport.0.lock().unwrap(), [Method::POST, Method::DELETE]);
        Ok(())
    }

    #[tokio::test]
    async fn checksum_writer_rejects_native_copy_before_initiation() {
        use opendal_core::raw::{OpRead, OpWrite, Service, oio::Write};

        struct NoRequests;
        impl HttpTransport for NoRequests {
            async fn fetch(&self, _: Request<Buffer>) -> Result<Response<HttpBody>> {
                panic!("native copy must fail before sending a request");
            }
        }

        let service = S3Builder::default()
            .bucket("example")
            .region("us-west-2")
            .skip_signature()
            .build()
            .unwrap();
        let (args, _) = OpWrite::from_options(&service.capability(), {
            let mut options = options::WriteOptions::default();
            options.checksum = Some(WriteChecksum::Any);
            options
        })
        .unwrap();
        let context = OperationContext::new().with_http_transport(HttpTransporter::new(NoRequests));
        let mut writer = service.write(&context, "destination", args).unwrap();
        let error = writer
            .copy_from("source", OpRead::default(), BytesRange::from(0..4))
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Unsupported);
    }

    #[derive(Clone)]
    struct ChecksumEchoTransport {
        echo: Option<&'static str>,
    }

    impl HttpTransport for ChecksumEchoTransport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            assert_eq!(req.method(), Method::PUT);
            assert_eq!(
                req.headers().get("x-amz-checksum-crc32c").unwrap(),
                "AQIDBA==",
                "PutObject must send the caller-supplied checksum"
            );
            assert!(!req.headers().contains_key("content-md5"));
            let mut resp = Response::builder()
                .status(StatusCode::OK)
                .header(ETAG, "\"single-put-etag\"");
            if let Some(echo) = self.echo {
                resp = resp.header("x-amz-checksum-crc32c", echo);
            }
            Ok(resp
                .body(HttpBody::new(futures::stream::empty(), Some(0)))
                .expect("mock response must build"))
        }
    }

    #[tokio::test]
    async fn checksum_write_requires_matching_echo() {
        let checksum = Checksum::new(ChecksumAlgo::Crc32c, [1, 2, 3, 4]);
        for (echo, expected) in [
            (Some("AQIDBA=="), Ok(())),
            (None, Err(ErrorKind::Unexpected)),
            (Some("invalid"), Err(ErrorKind::Unexpected)),
            (Some("BQYHCA=="), Err(ErrorKind::Unexpected)),
        ] {
            let op = Operator::new(
                S3Builder::default()
                    .bucket("example")
                    .region("us-east-1")
                    .skip_signature()
                    .checksum_algorithm("md5")
                    .disable_config_load()
                    .disable_ec2_metadata(),
            )
            .expect("S3 operator must build")
            .with_context(
                OperationContext::new()
                    .with_http_transport(HttpTransporter::new(ChecksumEchoTransport { echo })),
            );

            let result = op
                .write_with("object.bin", "data")
                .checksum(checksum.clone())
                .await;
            match expected {
                Ok(()) => assert_eq!(
                    result.expect("echoed checksum must succeed").checksum(),
                    Some(checksum.clone())
                ),
                Err(kind) => {
                    let err = result.expect_err("expected an unconfirmed write to fail");
                    assert_eq!(err.kind(), kind, "echo={echo:?}");
                    assert!(!err.is_temporary(), "echo={echo:?}");
                }
            }
        }
    }

    #[derive(Clone)]
    struct SinglePutMd5Transport;

    impl HttpTransport for SinglePutMd5Transport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            assert_eq!(
                req.method(),
                Method::PUT,
                "checksum_algorithm=md5 write must use single PutObject, not multipart: {} {:?}",
                req.method(),
                req.uri()
            );
            assert!(
                req.headers().contains_key("content-md5"),
                "single PutObject with checksum_algorithm=md5 must attach content-md5"
            );
            Ok(Response::builder()
                .status(StatusCode::OK)
                .header(ETAG, "\"single-put-etag\"")
                .body(HttpBody::new(futures::stream::empty(), Some(0)))
                .expect("mock response must build"))
        }
    }

    #[tokio::test]
    async fn md5_checksum_writes_over_5mib_in_single_put_without_multipart() {
        let op = Operator::new(
            S3Builder::default()
                .bucket("example")
                .region("us-east-1")
                .checksum_algorithm("md5")
                .skip_signature()
                .disable_config_load()
                .disable_ec2_metadata(),
        )
        .expect("S3 operator must build")
        .with_context(
            OperationContext::new()
                .with_http_transport(HttpTransporter::new(SinglePutMd5Transport)),
        );

        let payload = Bytes::from(vec![b'a'; 6 * 1024 * 1024]);
        let meta = op
            .write("large-md5.bin", payload)
            .await
            .expect("single write >5 MiB with checksum_algorithm=md5 must succeed via PutObject");
        assert_eq!(meta.etag(), Some("\"single-put-etag\""));
    }
}
