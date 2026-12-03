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
	"io"
	"runtime"
	"strings"
	"sync"
	"unicode/utf8"
)

// ErrWriterClosed reports that a Writer is used after Close or Abort released it.
var ErrWriterClosed = errors.New("opendal: writer is closed")

// Write writes the given bytes to the specified path and returns the metadata
// of the written object (such as etag, version, or last modified) as reported
// by the underlying service.
//
// Write is a wrapper around the C-binding function
// `opendal_operator_write_with_cancel`. Which fields of the returned Metadata
// are populated depends on the service.
//
// # Parameters
//
//   - ctx: The context controlling cancellation and deadlines.
//   - path: The destination path where the bytes will be written.
//   - data: The byte slice containing the data to be written.
//   - opts: Optional write options.
//
// # Returns
//
//   - *Metadata: Metadata of the written object. Which fields are populated
//     depends on the service.
//   - error: An error if the write operation fails, or nil if successful.
//
// # Example
//
//	func exampleWrite(ctx context.Context, op *opendal.Operator) {
//		_, err := op.Write(ctx, "test", []byte("Hello opendal go binding!"))
//		if err != nil {
//			log.Fatal(err)
//		}
//	}
//
// Note: This example assumes proper error handling and import statements.
func (op *Operator) Write(ctx context.Context, path string, data []byte, opts ...WithWriteFn) (*Metadata, error) {
	inner, release, err := op.acquire()
	if err != nil {
		return nil, err
	}
	defer release()
	if err := checkContext(ctx); err != nil {
		return nil, err
	}

	var cOpts *opendalWriteOptions
	var keepAlive writeOptionsKeepAlive
	if len(opts) > 0 {
		o := parseWriteOptions(opts...)
		cOpts, keepAlive, err = newOpendalWriteOptions(op.ffi, o)
		if err != nil {
			return nil, err
		}
		defer op.ffi.cWriteOptionsFree(cOpts)
	}
	meta, err := withCancelTokenValue(op.ffi, ctx, func(token *opendalCancelToken) (*opendalMetadata, error) {
		return op.ffi.operatorWriteWithMetadata(inner, path, data, cOpts, token)
	})
	runtime.KeepAlive(keepAlive)
	if err != nil {
		return nil, err
	}
	return newMetadata(op.ffi, meta), nil
}

// CreateDir creates a directory at the specified path.
//
// CreateDir is a wrapper around the C-binding function `opendal_operator_create_dir_with_cancel`.
// It provides a way to create directories in the storage system.
//
// # Parameters
//
//   - ctx: The context controlling cancellation and deadlines.
//   - path: The path where the directory should be created.
//
// # Returns
//
//   - error: An error if the directory creation fails, or nil if successful.
//
// # Notes
//
// It is mandatory to include a trailing slash (/) in the path to indicate
// that it is a directory. Failing to do so may result in a `CodeNotADirectory`
// error being returned by OpenDAL.
//
// # Behavior
//
//   - Creating a directory that already exists will succeed without error.
//   - Directory creation is always recursive, similar to the `mkdir -p` command.
//
// # Example
//
//	func exampleCreateDir(ctx context.Context, op *opendal.Operator) {
//		err := op.CreateDir(ctx, "test/")
//		if err != nil {
//			log.Fatal(err)
//		}
//	}
//
// Note: This example assumes proper error handling and import statements.
// The trailing slash in "test/" is important to indicate it's a directory.
func (op *Operator) CreateDir(ctx context.Context, path string) error {
	inner, release, err := op.acquire()
	if err != nil {
		return err
	}
	defer release()
	return withCancelToken(op.ffi, ctx, func(token *opendalCancelToken) error {
		return op.ffi.operatorCreateDir(inner, path, token)
	})
}

// Writer returns a new Writer for the specified path.
//
// Writer is a wrapper around the C-binding function `opendal_operator_writer_with_cancel`.
// Call [Writer.Close] to commit the write or [Writer.Abort] to discard buffered
// data and request cleanup on the backend.
//
// # Parameters
//
//   - ctx: The context controlling cancellation and deadlines for opening the writer.
//   - path: The destination path where data will be written.
//   - opts: Optional write options.
//
// # Returns
//
//   - *Writer: A pointer to a Writer instance, or an error if the operation fails.
//
// # Example
//
//	func exampleWriter(ctx context.Context, op *opendal.Operator) {
//		writer, err := op.Writer(ctx, "test.txt")
//		if err != nil {
//			log.Fatal(err)
//		}
//		defer writer.Close(ctx)
//		_, err = writer.WriteContext(ctx, []byte("Hello opendal writer!"))
//		if err != nil {
//			log.Fatal(err)
//		}
//	}
//
// Note: This example assumes proper error handling and import statements.
func (op *Operator) Writer(ctx context.Context, path string, opts ...WithWriteFn) (*Writer, error) {
	opInner, release, err := op.acquire()
	if err != nil {
		return nil, err
	}
	defer release()
	if err := checkContext(ctx); err != nil {
		return nil, err
	}

	var cOpts *opendalWriteOptions
	var keepAlive writeOptionsKeepAlive
	if len(opts) > 0 {
		o := parseWriteOptions(opts...)
		cOpts, keepAlive, err = newOpendalWriteOptions(op.ffi, o)
		if err != nil {
			return nil, err
		}
		defer op.ffi.cWriteOptionsFree(cOpts)
	}
	inner, err := withCancelTokenValue(op.ffi, ctx, func(token *opendalCancelToken) (*opendalWriter, error) {
		return op.ffi.operatorWriter(opInner, path, cOpts, token)
	})
	runtime.KeepAlive(keepAlive)
	if err != nil {
		return nil, err
	}
	return &Writer{inner: inner, ffi: op.ffi}, nil
}

const copyBufferSize = 256 * 1024

type Writer struct {
	// mu serializes access to inner. The C writer hands out a &mut to the
	// underlying Rust writer, so two goroutines calling in at once would alias
	// it, which is undefined behavior rather than merely a data race.
	mu    sync.Mutex
	inner *opendalWriter
	ffi   *bindings
}

// Write writes len(p) bytes from p to the underlying writer.
//
// This method implements the io.Writer interface for Writer.
// For cancellation and deadline control, use [Writer.WriteContext].
func (w *Writer) Write(p []byte) (n int, err error) {
	return w.WriteContext(context.Background(), p)
}

// WriteContext writes len(p) bytes from p to the underlying writer, cancelling
// the write if ctx is done before it completes.
func (w *Writer) WriteContext(ctx context.Context, p []byte) (n int, err error) {
	if w == nil {
		return 0, ErrWriterClosed
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.inner == nil {
		return 0, ErrWriterClosed
	}
	return withCancelTokenValue(w.ffi, ctx, func(token *opendalCancelToken) (int, error) {
		return w.ffi.writerWrite(w.inner, p, token)
	})
}

// ReadFrom copies data from src to w using one 256 KiB buffer.
// It returns the number of bytes written and any error. Reading to EOF succeeds.
// ReadFrom leaves both streams open. Call [Writer.Close] to complete the write
// and get its metadata. ReadFrom on a closed Writer returns ErrWriterClosed
// without reading src.
func (w *Writer) ReadFrom(src io.Reader) (int64, error) {
	if w == nil {
		return 0, ErrWriterClosed
	}
	w.mu.Lock()
	closed := w.inner == nil
	w.mu.Unlock()
	if closed {
		return 0, ErrWriterClosed
	}

	buf := make([]byte, copyBufferSize)

	// Hide WriteTo and ReadFrom to prevent io.CopyBuffer from dispatching to them.
	reader := struct{ io.Reader }{Reader: src}
	writer := struct{ io.Writer }{Writer: w}
	return io.CopyBuffer(writer, reader, buf)
}

// Close finishes the write and releases the resources associated with the
// Writer, returning the metadata of the written object (such as etag, version,
// or last modified) as reported by the underlying service.
//
// It is important to call Close after writing all the data to ensure that the
// data is properly flushed and written to the storage. Otherwise, the data may
// be lost.
//
// Close is a wrapper around the C-binding function
// `opendal_writer_close_with_cancel`. Which fields of the returned Metadata
// are populated depends on the service.
//
// The first Close returns the write result; it releases the Writer even when
// the native close fails or ctx is cancelled, so a deferred call cannot leak
// the handle. Calling Close again is safe and returns ErrWriterClosed without
// touching the native library. Write, WriteContext, and ReadFrom on a closed
// Writer return ErrWriterClosed.
func (w *Writer) Close(ctx context.Context) (*Metadata, error) {
	if w == nil {
		return nil, ErrWriterClosed
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.inner == nil {
		return nil, ErrWriterClosed
	}
	inner := w.inner
	w.inner = nil
	defer w.ffi.cWriterFree(inner)
	meta, err := withCancelTokenValue(w.ffi, ctx, func(token *opendalCancelToken) (*opendalMetadata, error) {
		return w.ffi.writerCloseWithMetadata(inner, token)
	})
	if err != nil {
		return nil, err
	}
	return newMetadata(w.ffi, meta), nil
}

// Abort discards buffered data, asks the backend to clean up the unfinished
// write, and releases the Writer. Already visible data may remain.
//
// Abort releases the Writer even if cleanup fails or ctx is canceled. Pass
// a context that is still active when cleaning up after a canceled write.
// Later calls to Abort, Close, Write, WriteContext, and ReadFrom return
// ErrWriterClosed.
func (w *Writer) Abort(ctx context.Context) error {
	if w == nil {
		return ErrWriterClosed
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.inner == nil {
		return ErrWriterClosed
	}
	inner := w.inner
	w.inner = nil
	defer w.ffi.cWriterFree(inner)
	return withCancelToken(w.ffi, ctx, func(token *opendalCancelToken) error {
		return parseError(w.ffi, w.ffi.cWriterAbort(inner, token))
	})
}

var _ io.Writer = (*Writer)(nil)
var _ io.ReaderFrom = (*Writer)(nil)

func (ffi *bindings) operatorWriteWithMetadata(op *opendalOperator, path string, data []byte, opts *opendalWriteOptions, cancel *opendalCancelToken) (*opendalMetadata, error) {
	bytePath, err := BytePtrFromString(path)
	if err != nil {
		return nil, err
	}
	bytes := toOpendalBytes(data)
	var meta *opendalMetadata
	e := ffi.cOperatorWriteWithMetadata(op, bytePath, bytes, opts, cancel, &meta)
	runtime.KeepAlive(bytePath)
	runtime.KeepAlive(data)
	runtime.KeepAlive(bytes)
	if e != nil {
		return nil, parseError(ffi, e)
	}
	return meta, nil
}

func (ffi *bindings) operatorCreateDir(op *opendalOperator, path string, cancel *opendalCancelToken) error {
	bytePath, err := BytePtrFromString(path)
	if err != nil {
		return err
	}
	e := ffi.cOperatorCreateDir(op, bytePath, cancel)
	runtime.KeepAlive(bytePath)
	return parseError(ffi, e)
}

func (ffi *bindings) operatorWriter(op *opendalOperator, path string, opts *opendalWriteOptions, cancel *opendalCancelToken) (*opendalWriter, error) {
	bytePath, err := BytePtrFromString(path)
	if err != nil {
		return nil, err
	}
	var writer *opendalWriter
	e := ffi.cOperatorWriter(op, bytePath, opts, cancel, &writer)
	runtime.KeepAlive(bytePath)
	if e != nil {
		return nil, parseError(ffi, e)
	}
	return writer, nil
}

func byteSliceFromString(value string) ([]byte, error) {
	if strings.IndexByte(value, 0) >= 0 {
		return nil, errors.New("string contains nul")
	}
	if !utf8.ValidString(value) {
		return nil, errInvalidUTF8
	}
	return append([]byte(value), 0), nil
}

func (ffi *bindings) writerWrite(w *opendalWriter, buf []byte, cancel *opendalCancelToken) (size int, err error) {
	bytes := toOpendalBytes(buf)
	var outSize uint
	e := ffi.cWriterWrite(w, bytes, cancel, &outSize)
	runtime.KeepAlive(buf)
	runtime.KeepAlive(bytes)
	if e != nil {
		return 0, parseError(ffi, e)
	}
	return int(outSize), nil
}

func (ffi *bindings) writerCloseWithMetadata(w *opendalWriter, cancel *opendalCancelToken) (*opendalMetadata, error) {
	var meta *opendalMetadata
	e := ffi.cWriterCloseWithMetadata(w, cancel, &meta)
	if e != nil {
		return nil, parseError(ffi, e)
	}
	return meta, nil
}
