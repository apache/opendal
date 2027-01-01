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

package opendal_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"

	opendal "github.com/apache/opendal/bindings/go"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func (s *suite) testsWrite(cap *opendal.Capability) {
	enabled := cap.Write() && cap.Stat() && cap.Read()
	s.add(enabled,
		testWriteOnly,
		testWriteWithEmptyContent,
		testWriteWithDirPath,
		testWriteWithSpecialChars,
		testWriteOverwrite,
		testWriteWithCacheControl,
		testWriteWithContentType,
		testWriteWithContentDisposition,
		testWriteWithContentEncoding,
		testWriteWithContentLanguage,
		testWriteWithUserMetadata,
		testWriteWithChecksum,
		testWriteWithIfMatch,
		testWriteWithIfNotChanged,
		testWriteWithIfNoneMatch,
		testWriteWithVersionConditions,
		testWriteWithIfNotExists,
		testWriterWrite,
		testWriteWithChunkAndConcurrent,
		testWriterWithAppend,
		testWriteReturnsMetadata,
		testWriterCloseReturnsMetadata,
		testWriterReadFrom,
		testWriterAfterCopy,
		testWriterReadFromResults,
		testWriterReadFromBufferOwnership,
		testWriterReadFromSourcePanic,
	)
}

const copyBufferSize = 256 * 1024

type copyReaderFunc func([]byte) (int, error)

func (f copyReaderFunc) Read(p []byte) (int, error) { return f(p) }

func testWriterReadFrom(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	if !op.Info().GetCapability().WriteCanMulti() {
		fixture.t.Skip("requires WriteCanMulti")
	}
	size := min(uint(2*copyBufferSize+17), contentMaxSize(op.Info().GetCapability()))
	content := genFixedBytes(size)
	file, err := os.CreateTemp("", "opendal-upload-*")
	assert.Nil(err)
	defer func() { _ = os.Remove(file.Name()) }()
	defer func() { assert.Nil(file.Close()) }()
	_, err = file.Write(content)
	assert.Nil(err)

	for _, source := range []string{"file", "plain_reader"} {
		for _, method := range []string{"Copy", "CopyBuffer", "ReadFrom"} {
			_, err := file.Seek(0, io.SeekStart)
			assert.Nil(err)
			reader := bytes.NewReader(content)
			maxRead := 0
			var src io.Reader = copyReaderFunc(func(p []byte) (int, error) {
				maxRead = max(maxRead, len(p))
				return reader.Read(p)
			})
			if source == "file" {
				src = file
			}
			path := fixture.NewFilePath()
			w, err := op.Writer(ctx, path)
			assert.Nil(err)
			var n int64
			switch method {
			case "Copy":
				n, err = io.Copy(w, src)
			case "CopyBuffer":
				n, err = io.CopyBuffer(w, src, make([]byte, 7))
			case "ReadFrom":
				n, err = w.ReadFrom(src)
			}
			meta, closeErr := w.Close(ctx)
			assert.Nil(err, source+"/"+method)
			assert.Nil(closeErr)
			assert.NotNil(meta)
			assert.Equal(int64(len(content)), n)
			if source == "plain_reader" {
				assert.Equal(copyBufferSize, maxRead, "copy must dispatch to ReadFrom")
			} else {
				_, err = file.Seek(0, io.SeekStart)
				assert.Nil(err, "copy must leave the source open")
			}
			got, err := op.Read(ctx, path)
			assert.Nil(err)
			assert.Equal(content, got)
		}
	}
}

func testWriterAfterCopy(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	cap := op.Info().GetCapability()
	if !cap.WriteCanMulti() {
		fixture.t.Skip("requires WriteCanMulti")
	}
	contents := [][]byte{
		bytes.Repeat([]byte("a"), copyBufferSize+17),
		bytes.Repeat([]byte("b"), copyBufferSize+29),
	}
	markers := [][]byte{[]byte("prefix"), []byte("between"), []byte("tail")}
	want := append([]byte(nil), markers[0]...)
	for i, content := range contents {
		want = append(want, content...)
		want = append(want, markers[i+1]...)
	}
	if limit := cap.WriteTotalMaxSize(); limit > 0 && uint64(len(want)) > limit {
		fixture.t.Skip("object exceeds the write limit")
	}
	sources := make([]string, len(contents))
	for i, content := range contents {
		sources[i] = fixture.NewFilePath()
		_, err := op.Write(ctx, sources[i], content)
		assert.Nil(err)
	}

	for _, method := range []string{"ReadFrom", "WriteTo"} {
		for _, buffered := range []bool{false, true} {
			var options *opendal.WriteOptions
			if buffered {
				options = &opendal.WriteOptions{Chunk: copyBufferSize * 4}
			}
			path := fixture.NewFilePath()
			w, err := op.WriterWith(ctx, path, options)
			assert.Nil(err)
			n, err := w.Write(markers[0])
			assert.Nil(err)
			assert.Equal(len(markers[0]), n)
			for i, source := range sources {
				r, err := op.Reader(ctx, source, opendal.ReaderWithChunk(64*1024))
				assert.Nil(err)
				var copied int64
				switch method {
				case "ReadFrom":
					copied, err = w.ReadFrom(r)
				case "WriteTo":
					copied, err = r.WriteTo(w)
				}
				assert.Nil(err, "%s, buffered=%t, copy=%d", method, buffered, i)
				assert.Equal(int64(len(contents[i])), copied)
				assert.Nil(r.Close())
				n, err = w.Write(markers[i+1])
				assert.Nil(err, "%s must leave the original writer usable, buffered=%t, copy=%d", method, buffered, i)
				assert.Equal(len(markers[i+1]), n)
			}
			meta, err := w.Close(ctx)
			assert.Nil(err, "%s, buffered=%t", method, buffered)
			assert.NotNil(meta)
			got, err := op.Read(ctx, path)
			assert.Nil(err)
			assert.Equal(want, got, "%s, buffered=%t", method, buffered)
			meta, err = op.Stat(ctx, path)
			assert.Nil(err)
			assert.Equal(uint64(len(want)), meta.ContentLength())
		}
	}
}

func testWriterReadFromResults(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	sourceErr := errors.New("source failed")
	for _, size := range []int{0, 3, copyBufferSize} {
		if size == 0 && !op.Info().GetCapability().WriteCanEmpty() {
			continue
		}
		for _, end := range []error{io.EOF, sourceErr} {
			path := fixture.NewFilePath()
			w, err := op.Writer(ctx, path)
			assert.Nil(err)
			reads := 0
			data := bytes.Repeat([]byte("s"), size)
			n, copyErr := w.ReadFrom(copyReaderFunc(func(p []byte) (int, error) {
				reads++
				if reads == 1 {
					return 0, nil
				}
				return copy(p, data), end
			}))
			_, closeErr := w.Close(ctx)
			wantErr := end
			if end == io.EOF {
				wantErr = nil
			}
			assert.Equal(wantErr, copyErr, "size=%d, end=%v", size, end)
			assert.Equal(int64(size), n)
			assert.Nil(closeErr)
			assert.Equal(2, reads, "a zero-byte read without an error is not EOF")
			got, err := op.Read(ctx, path)
			assert.Nil(err)
			assert.True(bytes.Equal(data, got), "stored data must match the source")
		}
	}
}

func testWriterReadFromBufferOwnership(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	const size = copyBufferSize*3 + 19
	tail := []byte("caller owned tail")
	cap := op.Info().GetCapability()
	if !cap.WriteCanMulti() || contentMaxSize(cap) < uint(size+len(tail)) {
		fixture.t.Skip("requires multi-write and enough space for the tail")
	}
	path := fixture.NewFilePath()
	w, err := op.WriterWith(ctx, path, &opendal.WriteOptions{Chunk: copyBufferSize * 4})
	assert.Nil(err)
	// Use different data in each buffer to detect a writer that keeps the input slice.
	data := make([]byte, size)
	for i := range data {
		data[i] = byte(i/copyBufferSize + 1)
	}
	n, copyErr := w.ReadFrom(bytes.NewReader(data))
	_, writeErr := w.Write(tail)
	want := append(append([]byte(nil), data...), tail...)
	clear(tail)
	clear(data)
	_, closeErr := w.Close(ctx)
	assert.Equal(int64(len(data)), n)
	assert.Nil(copyErr)
	assert.Nil(writeErr, "ReadFrom must leave the writer open")
	assert.Nil(closeErr)
	got, err := op.Read(ctx, path)
	assert.Nil(err)
	assert.Equal(want, got)
}

func testWriterReadFromSourcePanic(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	if !op.Info().GetCapability().WriteCanEmpty() {
		fixture.t.Skip("requires WriteCanEmpty")
	}
	path := fixture.NewFilePath()
	w, err := op.Writer(ctx, path)
	assert.Nil(err)
	value := errors.New("source panic")
	assert.PanicsWithValue(value, func() {
		_, _ = w.ReadFrom(copyReaderFunc(func([]byte) (int, error) { panic(value) }))
	})
	_, err = w.Close(ctx)
	assert.Nil(err)
}

func testWriteOnly(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	path, content, size := fixture.NewFile()

	_, err := op.Write(ctx, path, content)
	assert.Nil(err)

	meta, err := op.Stat(ctx, path)
	assert.Nil(err, "stat must succeed")
	assert.Equal(uint64(size), meta.ContentLength())
}

func testWriteWithEmptyContent(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	if !op.Info().GetCapability().WriteCanEmpty() {
		fixture.t.Skip("requires WriteCanEmpty")
	}

	path := fixture.NewFilePath()
	_, err := op.Write(ctx, path, []byte{})
	assert.Nil(err)

	meta, err := op.Stat(ctx, path)
	assert.Nil(err, "stat must succeed")
	assert.Equal(uint64(0), meta.ContentLength())
}

func testWriteWithDirPath(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	path := fixture.NewDirPath()

	_, err := op.Write(ctx, path, []byte("1"))
	assert.NotNil(err)
	assert.Equal(opendal.CodeIsADirectory, assertErrorCode(err))
}

func testWriteWithSpecialChars(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	path, content, size := fixture.NewFileWithPath(uuid.NewString() + " !@#$%^&()_+-=;',.txt")

	_, err := op.Write(ctx, path, content)
	assert.Nil(err)

	meta, err := op.Stat(ctx, path)
	assert.Nil(err, "stat must succeed")
	assert.Equal(uint64(size), meta.ContentLength())
}

func testWriteOverwrite(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	if !op.Info().GetCapability().WriteCanMulti() {
		fixture.t.Skip("requires WriteCanMulti")
	}

	path := fixture.NewFilePath()
	size := uint(5 * 1024 * 1024)
	contentOne, contentTwo := genFixedBytes(size), genFixedBytes(size)

	_, err := op.Write(ctx, path, contentOne)
	assert.Nil(err)
	bs, err := op.Read(ctx, path)
	assert.Nil(err, "read must succeed")
	assert.Equal(contentOne, bs, "read content_one")

	_, err = op.Write(ctx, path, contentTwo)
	assert.Nil(err)
	bs, err = op.Read(ctx, path)
	assert.Nil(err, "read must succeed")
	assert.NotEqual(contentOne, bs, "content_one must be overwrote")
	assert.Equal(contentTwo, bs, "read content_two")
}

func testWriteWithCacheControl(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	const value = "max-age=60"
	checkWriteHeader(ctx, assert, op, fixture, value,
		&opendal.WriteOptions{CacheControl: new(value)}, (*opendal.Metadata).CacheControl)
}

func testWriteWithContentType(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	const value = "text/plain"
	checkWriteHeader(ctx, assert, op, fixture, value,
		&opendal.WriteOptions{ContentType: new(value)}, (*opendal.Metadata).ContentType)
}

func testWriteWithContentDisposition(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	const value = "attachment; filename=hello.txt"
	checkWriteHeader(ctx, assert, op, fixture, value,
		&opendal.WriteOptions{ContentDisposition: new(value)}, (*opendal.Metadata).ContentDisposition)
}

func testWriteWithContentEncoding(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	const value = "identity"
	checkWriteHeader(ctx, assert, op, fixture, value,
		&opendal.WriteOptions{ContentEncoding: new(value)}, (*opendal.Metadata).ContentEncoding)
}

func testWriteWithContentLanguage(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	const value = "fr-CA"
	checkWriteHeader(ctx, assert, op, fixture, value,
		&opendal.WriteOptions{ContentLanguage: new(value)}, (*opendal.Metadata).ContentLanguage)
}

func checkWriteHeader(
	ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture,
	requested string, options *opendal.WriteOptions, get func(*opendal.Metadata) (string, bool),
) {
	content := []byte("hello")
	writeAndRead := func(opts *opendal.WriteOptions) *opendal.Metadata {
		// The requested and control objects have the same parent, extension and bytes.
		path := fixture.PushPath("write-header-" + uuid.NewString() + ".bin")
		_, err := op.WriteWith(ctx, path, content, opts)
		assert.NoError(err)
		meta, err := op.Stat(ctx, path)
		assert.NoError(err)
		assert.True(meta.IsFile())
		assert.Equal(uint64(len(content)), meta.ContentLength())
		data, err := op.Read(ctx, path)
		assert.NoError(err)
		assert.Equal(content, data)
		return meta
	}

	value, present := get(writeAndRead(options))
	if present && value != requested {
		// A service can report its own header policy for the object.
		control, controlPresent := get(writeAndRead(nil))
		assert.True(controlPresent, "stat returned %q with option %q and no header on the control object", value, requested)
		assert.Equal(control, value, "stat must report the requested header or the service's default")
	}
}

func testWriteWithUserMetadata(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	cap := op.Info().GetCapability()
	if cap.WriteWithUserMetadata() && !isCapEnabled(cap.WriteWithUserMetadata, "write_with_user_metadata") {
		fixture.t.Skip("requires WriteWithUserMetadata")
	}

	path := fixture.NewFilePath()
	content := []byte("hello")
	requested := map[string]string{"language": "go", "project": "opendal"}
	withMetadata := &opendal.WriteOptions{UserMetadata: requested}
	if !cap.WriteWithUserMetadata() {
		// An empty Go map omits user metadata even on a service that rejects user metadata.
		_, err := op.WriteWith(ctx, path, content, &opendal.WriteOptions{UserMetadata: map[string]string{}})
		assert.NoError(err)
		_, err = op.WriteWith(ctx, path, []byte("rejected"), withMetadata)
		assert.Error(err)
		assert.Equal(opendal.CodeUnsupported, assertErrorCode(err))
		actual, err := op.Read(ctx, path)
		assert.NoError(err)
		assert.Equal(content, actual)
	} else {
		_, err := op.WriteWith(ctx, path, content, withMetadata)
		assert.NoError(err)
		meta, err := op.Stat(ctx, path)
		assert.NoError(err)
		assert.True(meta.IsFile())
		assert.Equal(uint64(len(content)), meta.ContentLength())
		assert.Equal(requested, meta.UserMetadata())
	}
}

func testWriteWithChecksum(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	if !isCapEnabled(op.Info().GetCapability().WriteWithChecksum, "write_with_checksum") {
		fixture.t.Skip("requires WriteWithChecksum")
	}

	path := fixture.NewFilePath()
	content := []byte("123456789")
	opts := &opendal.WriteOptions{Checksum: &opendal.WriteChecksum{Algorithm: "crc32c"}}
	// A service may support only per-part verification or other algorithms.
	meta, err := op.WriteWith(ctx, path, content, opts)
	if err != nil {
		assert.Equal(opendal.CodeUnsupported, assertErrorCode(err))
		fixture.t.Skip("requires full-file CRC32C")
	}
	algorithm, digest, ok := meta.Checksum()
	assert.True(ok)
	assert.Equal("crc32c", algorithm)
	assert.Equal([]byte{0xe3, 0x06, 0x92, 0x83}, digest)

	opts.Checksum.Digest = digest
	writer, err := op.WriterWith(ctx, path, opts)
	if err != nil {
		assert.Equal(opendal.CodeUnsupported, assertErrorCode(err))
		fixture.t.Skip("requires expected CRC32C")
	}
	_, err = writer.Write(content)
	assert.NoError(err)
	meta, err = writer.Close(ctx)
	assert.NoError(err)
	algorithm, stored, ok := meta.Checksum()
	assert.True(ok)
	assert.Equal("crc32c", algorithm)
	assert.Equal(digest, stored)

	_, err = op.WriteWith(ctx, path, []byte("updated"), opts)
	assert.Error(err)
	// Some services reject the digest without a recognizable checksum error.
	assert.Contains([]opendal.ErrorCode{opendal.CodeChecksumMismatch, opendal.CodeUnexpected}, assertErrorCode(err))
	got, err := op.Read(ctx, path)
	assert.NoError(err)
	assert.Equal(content, got)
}

func testWriteWithIfMatch(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	if !isCapEnabled(op.Info().GetCapability().WriteWithIfMatch, "write_with_if_match") {
		fixture.t.Skip("requires WriteWithIfMatch")
	}

	path := fixture.NewFilePath()
	_, err := op.Write(ctx, path, []byte("hello"))
	assert.Nil(err)
	meta, err := op.Stat(ctx, path)
	assert.Nil(err, "stat must succeed")
	etag, ok := meta.ETag()
	assert.True(ok, "etag must exist")

	_, err = op.WriteWith(ctx, path, []byte("world"), &opendal.WriteOptions{IfMatch: new(etag)})
	assert.Nil(err)
	bs, err := op.Read(ctx, path)
	assert.Nil(err, "read must succeed")
	assert.Equal([]byte("world"), bs)
}

func testWriteWithIfNotChanged(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	cap := op.Info().GetCapability()
	if !isCapEnabled(cap.WriteWithIfMatch, "write_with_if_match") &&
		!isCapEnabled(cap.WriteWithIfVersionMatch, "write_with_if_version_match") {
		fixture.t.Skip("requires a conditional write")
	}

	path := fixture.NewFilePath()
	_, err := op.Write(ctx, path, []byte("first"))
	assert.NoError(err)
	meta, err := op.Stat(ctx, path)
	assert.NoError(err)
	condition := &opendal.WriteOptions{IfNotChanged: meta}
	_, err = op.WriteWith(ctx, path, []byte("second"), condition)
	assert.NoError(err)
	_, err = op.WriteWith(ctx, path, []byte("stale"), condition)
	assert.Error(err)
	assert.Equal(opendal.CodeConditionNotMatch, assertErrorCode(err))

	w, err := op.WriterWith(ctx, path, condition)
	assert.NoError(err)
	if _, err = w.Write([]byte("stale")); err == nil {
		_, err = w.Close(ctx)
	} else {
		_ = w.Abort(ctx)
	}
	assert.Error(err)
	assert.Equal(opendal.CodeConditionNotMatch, assertErrorCode(err))
	data, err := op.Read(ctx, path)
	assert.NoError(err)
	assert.Equal([]byte("second"), data)
}

func testWriteWithIfNoneMatch(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	if !isCapEnabled(op.Info().GetCapability().WriteWithIfNoneMatch, "write_with_if_none_match") {
		fixture.t.Skip("requires WriteWithIfNoneMatch")
	}

	path := fixture.NewFilePath()
	_, err := op.Write(ctx, path, []byte("hello"))
	assert.Nil(err)
	meta, err := op.Stat(ctx, path)
	assert.Nil(err, "stat must succeed")
	etag, ok := meta.ETag()
	assert.True(ok, "etag must exist")

	_, err = op.WriteWith(ctx, path, []byte("world"), &opendal.WriteOptions{IfNoneMatch: new(etag)})
	assert.NotNil(err)
	assert.Equal(opendal.CodeConditionNotMatch, assertErrorCode(err))

	bs, err := op.Read(ctx, path)
	assert.Nil(err, "read must succeed")
	assert.Equal([]byte("hello"), bs)
}

func testWriteWithVersionConditions(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	cap := op.Info().GetCapability()
	if !isCapEnabled(cap.WriteWithIfVersionMatch, "write_with_if_version_match") ||
		!isCapEnabled(cap.WriteWithIfVersionNotMatch, "write_with_if_version_not_match") {
		fixture.t.Skip("requires both write version conditions")
	}

	path := fixture.NewFilePath()
	_, err := op.Write(ctx, path, []byte("first"))
	assert.NoError(err)
	meta, err := op.Stat(ctx, path)
	assert.NoError(err)
	version, ok := meta.Version()
	assert.True(ok)

	w, err := op.WriterWith(ctx, path, &opendal.WriteOptions{IfVersionNotMatch: new(version)})
	assert.NoError(err)
	if _, err = w.Write([]byte("rejected")); err == nil {
		_, err = w.Close(ctx)
	} else {
		_ = w.Abort(ctx)
	}
	assert.Error(err)
	assert.Equal(opendal.CodeConditionNotMatch, assertErrorCode(err))
	_, err = op.WriteWith(ctx, path, []byte("second"), &opendal.WriteOptions{IfVersionMatch: new(version)})
	assert.NoError(err)
	_, err = op.WriteWith(ctx, path, []byte("stale"), &opendal.WriteOptions{IfVersionMatch: new(version)})
	assert.Error(err)
	assert.Equal(opendal.CodeConditionNotMatch, assertErrorCode(err))
	data, err := op.Read(ctx, path)
	assert.NoError(err)
	assert.Equal([]byte("second"), data)

	_, err = op.WriteWith(ctx, path, []byte("third"), &opendal.WriteOptions{IfVersionNotMatch: new(version)})
	assert.NoError(err)
	data, err = op.Read(ctx, path)
	assert.NoError(err)
	assert.Equal([]byte("third"), data)
}

func testWriteWithIfNotExists(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	if !isCapEnabled(op.Info().GetCapability().WriteWithIfNotExists, "write_with_if_not_exists") {
		fixture.t.Skip("requires WriteWithIfNotExists")
	}

	path := fixture.NewFilePath()
	_, err := op.WriteWith(ctx, path, []byte("hello"), &opendal.WriteOptions{IfNotExists: true})
	assert.Nil(err)
	_, err = op.WriteWith(ctx, path, []byte("world"), &opendal.WriteOptions{IfNotExists: true})
	assert.NotNil(err)
	assert.Equal(opendal.CodeConditionNotMatch, assertErrorCode(err))

	bs, err := op.Read(ctx, path)
	assert.Nil(err, "read must succeed")
	assert.Equal([]byte("hello"), bs)
}

func testWriterWrite(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	if !op.Info().GetCapability().WriteCanMulti() {
		fixture.t.Skip("requires WriteCanMulti")
	}

	path := fixture.NewFilePath()
	size := uint(5 * 1024 * 1024)
	contentA := genFixedBytes(size)
	contentB := genFixedBytes(size)

	w, err := op.Writer(ctx, path)
	assert.Nil(err)
	_, err = w.Write(contentA)
	assert.Nil(err)
	_, err = w.Write(contentB)
	assert.Nil(err)
	_, err = w.Close(ctx)
	assert.Nil(err)

	meta, err := op.Stat(ctx, path)
	assert.Nil(err, "stat must succeed")
	assert.Equal(uint64(size*2), meta.ContentLength())

	bs, err := op.Read(ctx, path)
	assert.Nil(err, "read must succeed")
	assert.Equal(uint64(size*2), uint64(len(bs)), "read size")
	assert.Equal(contentA, bs[:size], "read contentA")
	assert.Equal(contentB, bs[size:], "read contentB")
}

func testWriteWithChunkAndConcurrent(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	if !isCapEnabled(op.Info().GetCapability().WriteCanMulti, "write_can_multi") {
		fixture.t.Skip("requires WriteCanMulti")
	}

	path := fixture.NewFilePath()
	content := genFixedBytes(1024 * 1024)
	_, err := op.WriteWith(ctx, path, content, &opendal.WriteOptions{Chunk: 256 * 1024, Concurrent: 2})
	assert.Nil(err)

	bs, err := op.Read(ctx, path)
	assert.Nil(err, "read must succeed")
	assert.Equal(content, bs)
}

func testWriterWithAppend(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	if !isCapEnabled(op.Info().GetCapability().WriteCanAppend, "write_can_append") {
		fixture.t.Skip("requires WriteCanAppend")
	}

	path := fixture.NewFilePath()

	w, err := op.WriterWith(ctx, path, &opendal.WriteOptions{Append: true})
	assert.Nil(err)
	_, err = w.Write([]byte("hello"))
	assert.Nil(err)
	_, err = w.Close(ctx)
	assert.Nil(err)

	w, err = op.WriterWith(ctx, path, &opendal.WriteOptions{Append: true})
	assert.Nil(err)
	_, err = w.Write([]byte(" world"))
	assert.Nil(err)
	_, err = w.Close(ctx)
	assert.Nil(err)

	bs, err := op.Read(ctx, path)
	assert.Nil(err, "read must succeed")
	assert.Equal([]byte("hello world"), bs)
}

func testWriteReturnsMetadata(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	path, content, _ := fixture.NewFile()

	// Write returns the metadata of the written object. Which fields are
	// populated is service-dependent (e.g. content length may be 0), so only
	// assert that metadata is returned and the content round-trips.
	meta, err := op.Write(ctx, path, content)
	assert.Nil(err, "write must succeed")
	assert.NotNil(meta, "write must return metadata")

	data, err := op.Read(ctx, path)
	assert.Nil(err)
	assert.Equal(content, data, "written content")
}

func testWriterCloseReturnsMetadata(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	path := fixture.NewFilePath()
	content := []byte("hello opendal write metadata")

	w, err := op.Writer(ctx, path)
	assert.Nil(err)
	_, err = w.Write(content)
	assert.Nil(err)

	// Close returns the metadata of the written object; fields are
	// service-dependent, so only assert that metadata is returned.
	meta, err := w.Close(ctx)
	assert.Nil(err, "close must succeed")
	assert.NotNil(meta, "close must return metadata")

	data, err := op.Read(ctx, path)
	assert.Nil(err)
	assert.Equal(content, data, "written content")
}
