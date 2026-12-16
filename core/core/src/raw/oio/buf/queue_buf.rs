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

use std::collections::VecDeque;
use std::mem;

use bytes::Buf;

use crate::*;

/// QueueBuf is a queue of [`Buffer`].
///
/// QueueBuf allows:
///
/// - Storing multiple buffers without copying bytes.
/// - Consuming buffers in order.
///
/// QueueBuf mainly provides the following operations:
///
/// - `push`: Push a new buffer in the queue.
/// - `collect`: Collect all buffer in the queue as a new [`Buffer`]
/// - `advance`: Advance the queue by `cnt` bytes.
#[derive(Clone, Default)]
pub struct QueueBuf {
    buffers: VecDeque<Buffer>,
    size: usize,
}

impl QueueBuf {
    /// Create a new buffer queue.
    #[inline]
    pub fn new() -> Self {
        Self::default()
    }

    /// Push new [`Buffer`] into the queue.
    ///
    /// # Panics
    ///
    /// Panics if the total length would exceed `usize::MAX`.
    #[inline]
    pub fn push(&mut self, buf: Buffer) {
        let len = buf.len();
        if len == 0 {
            return;
        }

        let size = self
            .size
            .checked_add(len)
            .expect("buffer queue length overflow");
        self.buffers.push_back(buf);
        self.size = size;
    }

    /// Total bytes size inside the buffer queue.
    #[inline]
    pub fn len(&self) -> usize {
        self.size
    }

    /// Is the buffer queue empty.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Take the entire buffer queue and leave `self` in empty states.
    #[inline]
    pub fn take(&mut self) -> QueueBuf {
        mem::take(self)
    }

    /// Build a new [`Buffer`] from the queue.
    ///
    /// If the queue is empty, it will return an empty buffer. Otherwise, it will iterate over all
    /// buffers and collect them into a new buffer.
    ///
    /// # Notes
    ///
    /// There are allocation overheads when collecting multiple buffers into a new buffer. But
    /// most of them should be acceptable since we can expect the item length of buffers are slower
    /// than 4k.
    #[inline]
    pub fn collect(mut self) -> Buffer {
        if self.buffers.is_empty() {
            Buffer::new()
        } else if self.buffers.len() == 1 {
            self.buffers.pop_front().unwrap()
        } else {
            self.buffers.into_iter().flatten().collect()
        }
    }

    /// Advance the buffer queue by `cnt` bytes.
    #[inline]
    pub fn advance(&mut self, cnt: usize) {
        assert!(cnt <= self.len(), "cannot advance past {cnt} bytes");

        let mut new_cnt = cnt;
        while new_cnt > 0 {
            let buf = self.buffers.front_mut().expect("buffer must be valid");
            let len = buf.remaining();
            if new_cnt < len {
                buf.advance(new_cnt);
                self.size -= new_cnt;
                break;
            } else {
                new_cnt -= len;
                // A buffer's owner can panic when the buffer is dropped.
                self.size -= len;
                self.buffers.pop_front();
            }
        }
    }

    /// Clear the buffer queue.
    #[inline]
    pub fn clear(&mut self) {
        // VecDeque removes all entries before running their destructors.
        self.size = 0;
        self.buffers.clear();
    }
}

#[cfg(test)]
mod tests {
    use std::panic::AssertUnwindSafe;
    use std::panic::catch_unwind;

    use bytes::Bytes;

    use super::*;

    #[test]
    fn test_advance_across_buffers() {
        let mut queue = QueueBuf::new();
        queue.push(Buffer::new());
        assert!(queue.is_empty());
        assert!(queue.clone().collect().is_empty());

        let mut segmented =
            Buffer::from(vec![Bytes::from_static(b"cd"), Bytes::from_static(b"efg")]);
        segmented.advance(1);
        segmented.truncate(3);
        queue.push(Buffer::from("ab"));
        queue.push(segmented);
        queue.push(Buffer::from("hij"));
        queue.advance(0);
        assert_eq!(queue.len(), 8);
        assert_eq!(queue.clone().collect().to_vec(), b"abdefhij");

        queue.advance(1);
        assert_eq!(queue.len(), 7);
        queue.advance(3);
        assert_eq!(queue.len(), 4);
        assert_eq!(queue.clone().collect().to_vec(), b"fhij");

        queue.advance(1);
        assert_eq!(queue.len(), 3);
        assert_eq!(queue.clone().collect().to_vec(), b"hij");

        queue.advance(3);
        assert!(queue.is_empty());
        assert!(queue.collect().is_empty());
    }

    #[test]
    fn test_take_and_clear_allow_reuse() {
        let mut queue = QueueBuf::new();
        queue.push(Buffer::from("abc"));
        queue.advance(1);

        let taken = queue.take();
        assert!(queue.is_empty());
        assert_eq!(taken.len(), 2);
        assert_eq!(taken.collect().to_vec(), b"bc");

        queue.push(Buffer::from("def"));
        queue.clear();
        assert!(queue.is_empty());
        assert!(queue.clone().collect().is_empty());

        queue.push(Buffer::from("g"));
        assert_eq!(queue.len(), 1);
        assert_eq!(queue.collect().to_vec(), b"g");
    }

    #[test]
    fn test_advance_past_end_preserves_queue() {
        let mut queue = QueueBuf::new();
        queue.push(Buffer::from("ab"));
        queue.push(Buffer::from("cd"));

        assert!(catch_unwind(AssertUnwindSafe(|| queue.advance(5))).is_err());
        assert_eq!(queue.len(), 4);
        assert_eq!(queue.collect().to_vec(), b"abcd");
    }

    struct PanickingOwner;

    impl AsRef<[u8]> for PanickingOwner {
        fn as_ref(&self) -> &[u8] {
            b"ab"
        }
    }

    impl Drop for PanickingOwner {
        fn drop(&mut self) {
            panic!("buffer owner drop");
        }
    }

    #[test]
    fn test_advance_with_panicking_buffer_owner() {
        let mut queue = QueueBuf::new();
        queue.push(Buffer::from(Bytes::from_owner(PanickingOwner)));
        queue.push(Buffer::from("cd"));

        assert!(catch_unwind(AssertUnwindSafe(|| queue.advance(3))).is_err());
        assert_eq!(queue.len(), 2);
        assert_eq!(queue.collect().to_vec(), b"cd");
    }

    #[test]
    fn test_clear_with_panicking_buffer_owner() {
        let mut queue = QueueBuf::new();
        queue.push(Buffer::from(Bytes::from_owner(PanickingOwner)));
        queue.push(Buffer::from("cd"));

        assert!(catch_unwind(AssertUnwindSafe(|| queue.clear())).is_err());
        assert!(queue.is_empty());
        assert!(queue.collect().is_empty());
    }

    #[cfg(target_pointer_width = "32")]
    #[test]
    fn test_push_overflow_preserves_queue() {
        let mut queue = QueueBuf::new();
        let mut chunk = Buffer::from(vec![0; 1 << 20]);
        for _ in 0..usize::MAX / chunk.len() {
            queue.push(chunk.clone());
        }
        chunk.truncate(chunk.len() - 1);
        queue.push(chunk);
        assert_eq!(queue.len(), usize::MAX);

        assert!(catch_unwind(AssertUnwindSafe(|| queue.push(Buffer::from("x")))).is_err());
        assert_eq!(queue.len(), usize::MAX);
        queue.advance(usize::MAX);
        assert!(queue.collect().is_empty());
    }
}
