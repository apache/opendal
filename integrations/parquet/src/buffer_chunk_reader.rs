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

use bytes::Bytes;
use opendal::Buffer;
use parquet::errors::{ParquetError, Result as ParquetResult};
use parquet::file::reader::{ChunkReader, Length};

/// Reads a Parquet file already held in an OpenDAL [`Buffer`].
///
/// Each [`ChunkReader::get_read`] returns an independent view of the buffer.
/// [`ChunkReader::get_bytes`] shares storage for ranges within a single part
/// and copies the requested bytes when a range spans multiple parts.
/// Both methods return [`ParquetError::EOF`] for requests beyond the buffer.
///
/// ```no_run
/// use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
/// use parquet_opendal::BufferChunkReader;
///
/// # async fn example(op: opendal::Operator) -> Result<(), Box<dyn std::error::Error>> {
/// let data = op.read("cache.parquet").await?;
/// let reader = ParquetRecordBatchReaderBuilder::try_new(BufferChunkReader::new(data))?
///     .build()?;
/// # Ok(())
/// # }
/// ```
pub struct BufferChunkReader {
    buffer: Buffer,
}

impl BufferChunkReader {
    /// Wraps a buffer without joining its parts.
    pub fn new(buffer: Buffer) -> Self {
        Self { buffer }
    }
}

impl Length for BufferChunkReader {
    fn len(&self) -> u64 {
        self.buffer.len() as u64
    }
}

impl ChunkReader for BufferChunkReader {
    type T = Buffer;

    fn get_read(&self, start: u64) -> ParquetResult<Self::T> {
        if start > self.len() {
            return Err(ParquetError::EOF(format!(
                "Offset {start} exceeds buffer length {}",
                self.len()
            )));
        }
        Ok(self.buffer.slice(start as usize..))
    }

    fn get_bytes(&self, start: u64, length: usize) -> ParquetResult<Bytes> {
        let mut view = self.get_read(start)?;
        if length > view.len() {
            return Err(ParquetError::EOF(format!(
                "Requested {length} bytes at offset {start}, only {} available",
                view.len()
            )));
        }
        view.truncate(length);
        Ok(view.to_bytes())
    }
}

#[cfg(test)]
mod tests {
    use std::io::Read;
    use std::sync::Arc;

    use arrow::array::{ArrayRef, Int64Array, RecordBatch};
    use parquet::arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder};

    use super::*;

    #[test]
    fn test_reads_from_sliced_buffer() {
        let second = Bytes::from_static(b"def!");
        let data = Buffer::from(vec![Bytes::from_static(b"_abc"), second.clone()]);
        let reader = BufferChunkReader::new(data.slice(1..7));
        assert_eq!(reader.len(), 6);

        let mut first_read = reader.get_read(2).unwrap();
        let mut second_read = reader.get_read(3).unwrap();
        let mut pair = [0; 2];
        first_read.read_exact(&mut pair).unwrap();
        assert_eq!(&pair, b"cd");
        assert_eq!(reader.get_bytes(1, 4).unwrap(), "bcde");
        let tail = reader.get_bytes(4, 2).unwrap();
        assert_eq!(tail, "ef");
        assert_eq!(tail.as_ptr(), second[1..].as_ptr());
        assert!(matches!(reader.get_bytes(4, 3), Err(ParquetError::EOF(_))));

        let mut remaining = Vec::new();
        second_read.read_to_end(&mut remaining).unwrap();
        assert_eq!(remaining, b"def");
        first_read.read_exact(&mut pair).unwrap();
        assert_eq!(&pair, b"ef");
    }

    #[test]
    fn test_eof_and_invalid_ranges() {
        for buffer in [Buffer::new(), Buffer::from("abc")] {
            let reader = BufferChunkReader::new(buffer);
            let end = reader.len();
            assert!(reader.get_read(end).unwrap().is_empty());
            assert!(reader.get_bytes(end, 0).unwrap().is_empty());
            for offset in [end + 1, u64::MAX] {
                assert!(matches!(reader.get_read(offset), Err(ParquetError::EOF(_))));
                assert!(matches!(
                    reader.get_bytes(offset, 0),
                    Err(ParquetError::EOF(_))
                ));
            }
            for length in [1, usize::MAX] {
                assert!(matches!(
                    reader.get_bytes(end, length),
                    Err(ParquetError::EOF(_))
                ));
            }
        }
    }

    #[test]
    fn test_parquet_with_split_footer() {
        let column = Arc::new(Int64Array::from_iter_values([1, 2, 3])) as ArrayRef;
        let expected = RecordBatch::try_from_iter([("col", column)]).unwrap();
        let mut writer = ArrowWriter::try_new(Vec::new(), expected.schema(), None).unwrap();
        writer.write(&expected).unwrap();
        let encoded = writer.into_inner().unwrap();

        // Seven-byte parts force the eight-byte footer to span parts.
        let buffer = encoded.chunks(7).map(Bytes::copy_from_slice).collect();
        let mut reader = ParquetRecordBatchReaderBuilder::try_new(BufferChunkReader::new(buffer))
            .unwrap()
            .build()
            .unwrap();
        assert_eq!(reader.next().unwrap().unwrap(), expected);
        assert!(reader.next().is_none());
    }
}
