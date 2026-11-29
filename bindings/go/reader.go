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

package opendal

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"runtime"
	"sync"
)

// ErrReaderClosed reports that a Reader is used after Close released it.
var ErrReaderClosed = errors.New("opendal: reader is closed")

// Read reads the entire contents of the file at the specified path into a byte slice.
//
// Read is a wrapper around the C-binding function `opendal_operator_read_with_cancel`.
//
// # Parameters
//
//   - ctx: The context controlling cancellation and deadlines.
//   - path: The path of the file to read.
//   - opts: Optional read options.
//
// # Returns
//
//   - []byte: The contents of the file as a byte slice.
//   - error: An error if the read operation fails, or nil if successful.
//
// # Notes
//
//   - Read allocates a new byte slice internally. For more precise memory control
//     or lazy reading, consider using the Reader() method instead.
//
// # Example
//
//	func exampleRead(ctx context.Context, op *opendal.Operator) {
//		data, err := op.Read(ctx, "test")
//		if err != nil {
//			log.Fatal(err)
//		}
//		fmt.Printf("Read: %s\n", data)
//	}
//
// Note: This example assumes proper error handling and import statements.
func (op *Operator) Read(ctx context.Context, path string, opts ...WithReadFn) ([]byte, error) {
	bytes, err := op.read(ctx, path, opts...)
	if err != nil {
		return nil, err
	}

	data := parseBytes(bytes)
	if bytes.data != nil || len(data) > 0 {
		ffiBytesFree.symbol(op.ctx)(&bytes)
	}
	return data, nil
}

func (op *Operator) read(ctx context.Context, path string, opts ...WithReadFn) (opendalBytes, error) {
	inner, release, err := op.acquire()
	if err != nil {
		return opendalBytes{}, err
	}
	defer release()
	if err := checkContext(ctx); err != nil {
		return opendalBytes{}, err
	}

	var cOpts *opendalReadOptions
	var keepAlive [][]byte
	if len(opts) > 0 {
		o := parseReadOptions(opts...)
		cOpts, keepAlive, err = newOpendalReadOptions(op.ctx, o)
		if err != nil {
			return opendalBytes{}, err
		}
		defer ffiReadOptionsFree.symbol(op.ctx)(cOpts)
	}
	bytes, err := withCancelTokenValue(op.ctx, ctx, func(token *opendalCancelToken) (opendalBytes, error) {
		return ffiOperatorRead.symbol(op.ctx)(inner, path, cOpts, token)
	})
	runtime.KeepAlive(keepAlive)
	return bytes, err
}

// Reader creates a new Reader for reading the contents of a file at the specified path.
//
// Reader is a wrapper around the C-binding function `opendal_operator_reader_with_cancel`.
//
// # Parameters
//
//   - ctx: The context controlling cancellation and deadlines for opening the reader.
//   - path: The path of the file to read.
//   - opts: Optional reader options such as conditional headers, version or
//     concurrency tuning.
//
// # Returns
//
//   - *Reader: A reader for accessing the file's contents. It implements `io.ReadSeekCloser`
//     and provides ReadContext and SeekContext for per-call cancellation.
//   - error: An error if the reader creation fails, or nil if successful.
//
// # Notes
//
//   - The returned reader allows for more controlled and efficient reading of large files.
//
// # Example
//
//	func exampleReader(ctx context.Context, op *opendal.Operator) {
//		r, err := op.Reader(ctx, "path/to/file")
//		if err != nil {
//			log.Fatal(err)
//		}
//		defer r.Close()
//
//		size := 1024 // Read 1KB at a time
//		buffer := make([]byte, size)
//
//		for {
//			n, err := r.ReadContext(ctx, buffer)
//			if n > 0 {
//				fmt.Printf("Read %d bytes: %s\n", n, buffer[:n])
//			}
//			if err == io.EOF {
//				break
//			}
//			if err != nil {
//				log.Fatal(err)
//			}
//		}
//	}
//
// Note: This example assumes proper error handling and import statements.
func (op *Operator) Reader(ctx context.Context, path string, opts ...WithReaderFn) (*Reader, error) {
	opInner, release, err := op.acquire()
	if err != nil {
		return nil, err
	}
	defer release()
	if err := checkContext(ctx); err != nil {
		return nil, err
	}

	var cOpts *opendalReaderOptions
	var keepAlive [][]byte
	if len(opts) > 0 {
		o := parseReaderOptions(opts...)
		cOpts, keepAlive, err = newOpendalReaderOptions(op.ctx, o)
		if err != nil {
			return nil, err
		}
		defer ffiReaderOptionsFree.symbol(op.ctx)(cOpts)
	}
	inner, err := withCancelTokenValue(op.ctx, ctx, func(token *opendalCancelToken) (*opendalReader, error) {
		return ffiOperatorReader.symbol(op.ctx)(opInner, path, cOpts, token)
	})
	runtime.KeepAlive(keepAlive)
	if err != nil {
		return nil, err
	}
	return &Reader{inner: inner, ctx: op.ctx}, nil
}

type Reader struct {
	// mu serializes access to inner. The C reader hands out a &mut to the
	// underlying Rust reader, so two goroutines calling in at once would alias
	// it, which is undefined behavior rather than merely a data race.
	mu    sync.Mutex
	inner *opendalReader
	ctx   context.Context
}

var _ io.ReadSeekCloser = (*Reader)(nil)
var _ io.WriterTo = (*Reader)(nil)

// Read reads up to len(buf) bytes into buf.
// Read returns after one read from the storage library.
// Read can return fewer bytes than len(buf), even before EOF.
// The caller can use io.ReadFull to fill buf.
//
// The caller must process any returned bytes before it checks the error.
// If len(buf) is zero, Read returns (0, nil).
// Otherwise, Read returns io.EOF when no bytes remain.
//
// For cancellation and deadline control, use [Reader.ReadContext].
func (r *Reader) Read(buf []byte) (int, error) {
	return r.ReadContext(context.Background(), buf)
}

// ReadContext reads up to len(buf) bytes into buf, cancelling the read if ctx
// is done before it completes.
//
// See [Reader.Read] for read semantics.
func (r *Reader) ReadContext(ctx context.Context, buf []byte) (int, error) {
	if r == nil {
		return 0, ErrReaderClosed
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.inner == nil {
		return 0, ErrReaderClosed
	}
	if err := checkContext(ctx); err != nil {
		return 0, err
	}
	if len(buf) == 0 {
		return 0, nil
	}
	size, err := withCancelTokenValue(r.ctx, ctx, func(token *opendalCancelToken) (uint, error) {
		return ffiReaderRead.symbol(r.ctx)(r.inner, buf, token)
	})
	if size == 0 && err == nil {
		err = io.EOF
	}
	return int(size), err
}

// Seek sets the offset for the next Read operation on the reader.
//
// This method implements the io.Seeker interface for Reader.
// For cancellation and deadline control, use [Reader.SeekContext].
//
// # Parameters
//
//   - offset: The offset from the origin (specified by whence).
//   - whence: The reference point for offset. Can be:
//   - io.SeekStart (0): Relative to the start of the file
//   - io.SeekCurrent (1): Relative to the current position
//   - io.SeekEnd (2): Relative to the end of the file
//
// # Returns
//
//   - int64: The new absolute position in the file after the seek operation.
//   - error: An error if the seek operation fails, or nil if successful.
//
// # Example
//
//	reader, err := op.Reader(ctx, "path/to/file")
//	if err != nil {
//		log.Fatal(err)
//	}
//	defer reader.Close()
//
//	// Seek to the middle of the file
//	pos, err := reader.Seek(1000, io.SeekStart)
//	if err != nil {
//		log.Fatal(err)
//	}
//	fmt.Printf("New position: %d\n", pos)
//
//	// Seek relative to current position
//	pos, err = reader.Seek(100, io.SeekCurrent)
//	if err != nil {
//		log.Fatal(err)
//	}
//	fmt.Printf("New position: %d\n", pos)
//
// Note: The actual new position may differ from the requested position
// if the underlying storage system has restrictions on seeking.
func (r *Reader) Seek(offset int64, whence int) (int64, error) {
	return r.SeekContext(context.Background(), offset, whence)
}

// SeekContext sets the offset for the next Read operation on the reader,
// cancelling the seek if ctx is done before it completes.
//
// See [Reader.Seek] for seek semantics.
func (r *Reader) SeekContext(ctx context.Context, offset int64, whence int) (int64, error) {
	if r == nil {
		return 0, ErrReaderClosed
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.inner == nil {
		return 0, ErrReaderClosed
	}
	return withCancelTokenValue(r.ctx, ctx, func(token *opendalCancelToken) (int64, error) {
		switch whence {
		case io.SeekStart, io.SeekCurrent, io.SeekEnd:
		default:
			return 0, fmt.Errorf("invalid whence: %d", whence)
		}
		return ffiReaderSeek.symbol(r.ctx)(r.inner, offset, whence, token)
	})
}

// WriteTo copies data from r's current position to dst using one 256 KiB buffer.
// It returns the number of bytes written and any error. Reading to EOF succeeds.
// WriteTo leaves both streams open. If dst is an OpenDAL [Writer], call
// [Writer.Close] to complete the write and get its metadata.
func (r *Reader) WriteTo(dst io.Writer) (int64, error) {
	buf := make([]byte, copyBufferSize)

	// Hide WriteTo and ReadFrom to prevent io.CopyBuffer from dispatching to them.
	reader := struct{ io.Reader }{Reader: r}
	writer := struct{ io.Writer }{Writer: dst}
	return io.CopyBuffer(writer, reader, buf)
}

// Close releases resources associated with the OperatorReader.
//
// Close is safe to call more than once; further calls are no-ops returning
// nil. Read and Seek on a closed Reader return ErrReaderClosed.
func (r *Reader) Close() error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.inner == nil {
		return nil
	}
	ffiReaderFree.symbol(r.ctx)(r.inner)
	r.inner = nil
	return nil
}

var ffiOperatorRead = newFFI(
	"opendal_operator_read_with_cancel",
	func(ctx context.Context, cFunc func(op *opendalOperator, path *byte, opts *opendalReadOptions, cancel *opendalCancelToken, data *opendalBytes) *opendalError) func(op *opendalOperator, path string, opts *opendalReadOptions, cancel *opendalCancelToken) (opendalBytes, error) {
		return func(op *opendalOperator, path string, opts *opendalReadOptions, cancel *opendalCancelToken) (opendalBytes, error) {
			bytePath, err := BytePtrFromString(path)
			if err != nil {
				return opendalBytes{}, err
			}
			var data opendalBytes
			e := cFunc(op, bytePath, opts, cancel, &data)
			runtime.KeepAlive(bytePath)
			return data, parseError(ctx, e)
		}
	},
)

var ffiOperatorReader = newFFI(
	"opendal_operator_reader_with_cancel",
	func(ctx context.Context, cFunc func(op *opendalOperator, path *byte, opts *opendalReaderOptions, cancel *opendalCancelToken, reader **opendalReader) *opendalError) func(op *opendalOperator, path string, opts *opendalReaderOptions, cancel *opendalCancelToken) (*opendalReader, error) {
		return func(op *opendalOperator, path string, opts *opendalReaderOptions, cancel *opendalCancelToken) (*opendalReader, error) {
			bytePath, err := BytePtrFromString(path)
			if err != nil {
				return nil, err
			}
			var reader *opendalReader
			e := cFunc(op, bytePath, opts, cancel, &reader)
			runtime.KeepAlive(bytePath)
			if e != nil {
				return nil, parseError(ctx, e)
			}
			return reader, nil
		}
	},
)

var ffiReaderFree = newDirectFFI[func(r *opendalReader)]("opendal_reader_free")

var ffiReaderRead = newFFI(
	"opendal_reader_read_with_cancel",
	func(ctx context.Context, cFunc func(r *opendalReader, buf *byte, length uint, cancel *opendalCancelToken, size *uint) *opendalError) func(r *opendalReader, buf []byte, cancel *opendalCancelToken) (size uint, err error) {
		return func(r *opendalReader, buf []byte, cancel *opendalCancelToken) (size uint, err error) {
			length := uint(len(buf))
			if length == 0 {
				return 0, nil
			}
			var outSize uint
			e := cFunc(r, &buf[0], length, cancel, &outSize)
			runtime.KeepAlive(buf)
			if e != nil {
				return 0, parseError(ctx, e)
			}
			return outSize, nil
		}
	},
)

var ffiReaderSeek = newFFI(
	"opendal_reader_seek_with_cancel",
	func(ctx context.Context, cFunc func(r *opendalReader, offset int64, whence int32, cancel *opendalCancelToken, pos *uint64) *opendalError) func(r *opendalReader, offset int64, whence int, cancel *opendalCancelToken) (int64, error) {
		return func(r *opendalReader, offset int64, whence int, cancel *opendalCancelToken) (int64, error) {
			var pos uint64
			e := cFunc(r, offset, int32(whence), cancel, &pos)
			if e != nil {
				return 0, parseError(ctx, e)
			}
			if pos > math.MaxInt64 {
				return 0, fmt.Errorf("seek position %d overflows int64", pos)
			}
			return int64(pos), nil
		}
	},
)
