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

use std::fmt;

use serde::{Deserialize, Serialize};

use crate::raw::oio::MultipartPart;
use crate::{Error, ErrorKind, Result};

const VERSION: u8 = 1;

/// An opaque checkpoint of the contiguous prefix confirmed by a storage service.
///
/// Serialize and deserialize this type with any `serde` format and store the
/// result privately alongside the source and destination identity. Reopen with
/// [`crate::Operator::writer_with`] and replay from [`Self::offset`].
///
/// The serialized representation is internal and opaque. Do not construct or
/// inspect its fields directly. A checkpoint can contain sensitive upload
/// identifiers and grows with the number of confirmed parts.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriteResumeToken {
    version: u8,
    state: WriteResumeState,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
enum WriteResumeState {
    Multipart {
        upload_id: String,
        parts: Vec<MultipartPart>,
    },
    Block {
        blocks: Vec<(String, u64)>,
    },
    Session {
        session: String,
        offset: u64,
    },
}

fn invalid_token() -> Error {
    Error::new(ErrorKind::ConfigInvalid, "invalid write resume token")
}

/// Capture the confirmed prefix of a resumable upload session.
pub fn session_write_resume_token(session: &str, offset: u64) -> WriteResumeToken {
    WriteResumeToken {
        version: VERSION,
        state: WriteResumeState::Session {
            session: session.to_owned(),
            offset,
        },
    }
}

/// Restore the sensitive session identifier and confirmed offset.
pub fn session_write_resume_state(token: &WriteResumeToken) -> Result<(&str, u64)> {
    match &token.state {
        WriteResumeState::Session { session, offset }
            if token.version == VERSION && !session.is_empty() =>
        {
            Ok((session, *offset))
        }
        _ => Err(invalid_token()),
    }
}

impl WriteResumeToken {
    /// Return the first byte to replay, excluding buffered and in-flight data.
    pub fn offset(&self) -> u64 {
        match &self.state {
            WriteResumeState::Session { offset, .. } => *offset,
            WriteResumeState::Multipart { parts, .. } => parts
                .iter()
                .filter_map(|part| part.size)
                .fold(0u64, u64::saturating_add),
            WriteResumeState::Block { blocks } => blocks
                .iter()
                .map(|&(_, size)| size)
                .fold(0u64, u64::saturating_add),
        }
    }

    pub(crate) fn multipart(upload_id: &str, parts: &[MultipartPart]) -> Self {
        Self {
            version: VERSION,
            state: WriteResumeState::Multipart {
                upload_id: upload_id.to_owned(),
                parts: parts.to_vec(),
            },
        }
    }

    pub(crate) fn multipart_parts(&self) -> Result<(String, Vec<MultipartPart>)> {
        if self.version != VERSION {
            return Err(invalid_token());
        }
        let WriteResumeState::Multipart { upload_id, parts } = &self.state else {
            return Err(invalid_token());
        };
        if upload_id.is_empty() {
            return Err(invalid_token());
        }
        let count = parts.len();
        let mut total = 0u64;
        for (index, part) in parts.iter().enumerate() {
            let size = part.size.ok_or_else(invalid_token)?;
            // Services return either zero-based indices or one-based wire numbers.
            if (index == 0 && part.part_number > 1)
                || (index > 0
                    && parts[index - 1].part_number.checked_add(1) != Some(part.part_number))
                || (size == 0 && count != 1)
                || part.etag.is_empty()
            {
                return Err(invalid_token());
            }
            total = total.checked_add(size).ok_or_else(invalid_token)?;
        }
        Ok((upload_id.clone(), parts.clone()))
    }

    pub(crate) fn block(blocks: &[(String, u64)]) -> Self {
        Self {
            version: VERSION,
            state: WriteResumeState::Block {
                blocks: blocks.to_vec(),
            },
        }
    }

    pub(crate) fn blocks(&self) -> Result<Vec<(String, u64)>> {
        if self.version != VERSION {
            return Err(invalid_token());
        }
        let WriteResumeState::Block { blocks } = &self.state else {
            return Err(invalid_token());
        };
        if blocks.is_empty() {
            return Err(invalid_token());
        }
        let mut total = 0u64;
        for (id, size) in blocks {
            if id.is_empty() || *size == 0 {
                return Err(invalid_token());
            }
            total = total.checked_add(*size).ok_or_else(invalid_token)?;
        }
        Ok(blocks.clone())
    }
}

impl fmt::Debug for WriteResumeToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WriteResumeToken")
            .field("offset", &self.offset())
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checkpoint_roundtrips_with_serde_and_redacts_debug() {
        let token = WriteResumeToken::multipart(
            "private",
            &[MultipartPart {
                part_number: 1,
                etag: "etag-1".to_string(),
                checksum: None,
                size: Some(42),
            }],
        );
        let encoded = serde_json::to_vec(&token).unwrap();
        let restored: WriteResumeToken = serde_json::from_slice(&encoded).unwrap();
        assert_eq!(restored, token);
        assert_eq!(restored.offset(), 42);
        assert!(!format!("{restored:?}").contains("private"));

        let mut wrong_version = restored;
        wrong_version.version = VERSION + 1;
        assert_eq!(
            wrong_version.multipart_parts().err().unwrap().kind(),
            ErrorKind::ConfigInvalid
        );
    }

    #[test]
    fn multipart_parts_rejects_invalid_tokens() {
        let valid_part = MultipartPart {
            part_number: 1,
            etag: "etag-1".to_string(),
            checksum: None,
            size: Some(10),
        };
        assert!(
            WriteResumeToken::multipart("", std::slice::from_ref(&valid_part))
                .multipart_parts()
                .is_err()
        );

        let part_num_two = MultipartPart {
            part_number: 2,
            ..valid_part.clone()
        };
        assert!(
            WriteResumeToken::multipart("u1", &[part_num_two])
                .multipart_parts()
                .is_err()
        );

        let gap_part = MultipartPart {
            part_number: 3,
            ..valid_part.clone()
        };
        assert!(
            WriteResumeToken::multipart("u1", &[valid_part.clone(), gap_part])
                .multipart_parts()
                .is_err()
        );

        let empty_etag = MultipartPart {
            etag: String::new(),
            ..valid_part.clone()
        };
        assert!(
            WriteResumeToken::multipart("u1", &[empty_etag])
                .multipart_parts()
                .is_err()
        );

        let zero_size_part2 = MultipartPart {
            part_number: 2,
            size: Some(0),
            ..valid_part.clone()
        };
        assert!(
            WriteResumeToken::multipart("u1", &[valid_part.clone(), zero_size_part2])
                .multipart_parts()
                .is_err()
        );

        let block_token = WriteResumeToken::block(&[("block".to_string(), 16)]);
        assert_eq!(
            block_token.multipart_parts().err().unwrap().kind(),
            ErrorKind::ConfigInvalid
        );
    }

    #[test]
    fn block_and_session_tokens_validate_and_redact() {
        let id = "private/opaque+id";
        let valid = WriteResumeToken::block(&[(id.to_string(), 32), (id.to_string(), 64)]);
        assert_eq!(valid.offset(), 96);
        assert!(!format!("{valid:?}").contains(id));
        assert_eq!(
            valid.blocks().unwrap(),
            vec![(id.to_string(), 32), (id.to_string(), 64)]
        );

        assert!(WriteResumeToken::block(&[]).blocks().is_err());
        assert!(
            WriteResumeToken::block(&[(id.to_string(), 0)])
                .blocks()
                .is_err()
        );
        assert!(
            WriteResumeToken::block(&[(id.to_string(), u64::MAX), (id.to_string(), 1)])
                .blocks()
                .is_err()
        );

        assert_eq!(
            session_write_resume_state(&session_write_resume_token("", 0))
                .unwrap_err()
                .kind(),
            ErrorKind::ConfigInvalid
        );
        let session = session_write_resume_token("https://example.com/upload?id=secret", 128);
        assert_eq!(session.offset(), 128);
        assert!(!format!("{session:?}").contains("secret"));
        assert_eq!(
            session_write_resume_state(&session).unwrap(),
            ("https://example.com/upload?id=secret", 128)
        );
        assert_eq!(
            session.blocks().err().unwrap().kind(),
            ErrorKind::ConfigInvalid
        );
        assert_eq!(
            session_write_resume_state(&valid).err().unwrap().kind(),
            ErrorKind::ConfigInvalid
        );
    }
}
