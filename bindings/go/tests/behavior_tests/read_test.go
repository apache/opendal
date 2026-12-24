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
	"path/filepath"
	"time"

	opendal "github.com/apache/opendal/bindings/go"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func testsRead(cap *opendal.Capability) []behaviorTest {
	if !cap.Read() || !cap.Write() {
		return nil
	}
	tests := []behaviorTest{
		testReadFull,
		testReader,
		testReadNotExist,
		testReadWithDirPath,
		testReadWithSpecialChars,
		testReaderSeek,
		testReadWithRange,
		testReadWithRangeFrom,
		testReadWithContentLengthHint,
		testReadWithConcurrentChunkGap,
		testReaderWithConcurrentChunkGap,
		testReaderWriteTo,
		testReaderWriteToFileAfterSeek,
		testReaderWriteToResults,
		testReaderWriteToDestinationPanic,
	}
	if cap.WriteCanMulti() {
		tests = append(tests, testIOCopy)
		tests = append(tests, testReadWithWriteOptions)
	}
	if isCapEnabled(cap.ReadWithIfMatch, "read_with_if_match") {
		tests = append(tests, testReadWithIfMatch)
		tests = append(tests, testReaderWithIfMatch)
	}
	if isCapEnabled(cap.ReadWithIfNoneMatch, "read_with_if_none_match") {
		tests = append(tests, testReadWithIfNoneMatch)
	}
	if isCapEnabled(cap.ReadWithIfModifiedSince, "read_with_if_modified_since") {
		tests = append(tests, testReadWithIfModifiedSince)
	}
	if isCapEnabled(cap.ReadWithIfUnmodifiedSince, "read_with_if_unmodified_since") {
		tests = append(tests, testReadWithIfUnmodifiedSince)
	}
	if cap.ReadWithVersion() {
		tests = append(tests, testReadWithVersion)
		tests = append(tests, testReaderWithVersion)
	}
	if cap.Stat() && isCapEnabled(cap.ReadWithIfVersionMatch, "read_with_if_version_match") &&
		isCapEnabled(cap.ReadWithIfVersionNotMatch, "read_with_if_version_not_match") {
		tests = append(tests, testReaderWithVersionConditions)
	}
	return tests
}

type copyWriterFunc func([]byte) (int, error)

func (f copyWriterFunc) Write(p []byte) (int, error) { return f(p) }

func testReaderWriteTo(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	path := fixture.NewFilePath()
	size := min(uint(2*copyBufferSize+17), contentMaxSize(op.Info().GetCapability()))
	content := genFixedBytes(size)
	_, err := op.Write(ctx, path, content)
	assert.Nil(err)

	for _, method := range []string{"Copy", "CopyBuffer", "WriteTo"} {
		r, err := op.Reader(ctx, path)
		assert.Nil(err)
		var dst bytes.Buffer
		maxWrite := 0
		writer := copyWriterFunc(func(p []byte) (int, error) {
			maxWrite = max(maxWrite, len(p))
			return dst.Write(p)
		})
		var n int64
		switch method {
		case "Copy":
			n, err = io.Copy(writer, r)
		case "CopyBuffer":
			n, err = io.CopyBuffer(writer, r, make([]byte, 7))
		case "WriteTo":
			n, err = r.WriteTo(writer)
		}
		closeErr := r.Close()
		assert.Nil(err, method)
		assert.Nil(closeErr, method)
		assert.Equal(int64(size), n, method)
		assert.Equal(content, dst.Bytes(), method)
		assert.LessOrEqual(maxWrite, copyBufferSize, method)
	}
}

func testReaderWriteToFileAfterSeek(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	path, content, size := fixture.NewFile()
	offset := int64(size / 3)
	_, err := op.Write(ctx, path, content)
	assert.Nil(err)
	r, err := op.Reader(ctx, path)
	assert.Nil(err)
	defer func() { assert.Nil(r.Close()) }()
	_, err = r.Seek(offset, io.SeekStart)
	assert.Nil(err)

	dst, err := os.CreateTemp("", "opendal-download-*")
	assert.Nil(err)
	defer func() { _ = os.Remove(dst.Name()) }()
	defer func() { assert.Nil(dst.Close()) }()
	n, err := io.CopyBuffer(dst, r, make([]byte, 7))
	assert.Nil(err)
	assert.Equal(int64(size)-offset, n)
	pos, err := r.Seek(0, io.SeekCurrent)
	assert.Nil(err)
	assert.Equal(int64(size), pos, "copy must leave the reader open at EOF")
	_, err = dst.Seek(0, io.SeekStart)
	assert.Nil(err, "copy must leave the destination open")
	got, err := io.ReadAll(dst)
	assert.Nil(err)
	assert.Equal(content[offset:], got)
}

func testReaderWriteToResults(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	path := fixture.NewFilePath()
	_, err := op.Write(ctx, path, []byte("abcdef"))
	assert.Nil(err)
	destinationErr := errors.New("destination failed")
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"short", io.ErrShortWrite},
		{"partial_error", destinationErr},
		{"full_error", destinationErr},
		{"destination_EOF", io.EOF},
		{"negative", io.ErrShortWrite},
		{"too_large", io.ErrShortWrite},
	} {
		r, err := op.Reader(ctx, path)
		assert.Nil(err)
		writes, wantN := 0, 0
		n, err := r.WriteTo(copyWriterFunc(func(p []byte) (int, error) {
			writes++
			switch tc.name {
			case "negative":
				return -1, nil
			case "too_large":
				return len(p) + 1, nil
			case "full_error":
				wantN = len(p)
			default:
				wantN = len(p) / 2
			}
			if tc.name == "short" {
				return wantN, nil
			}
			return wantN, tc.err
		}))
		closeErr := r.Close()
		if tc.name == "negative" || tc.name == "too_large" {
			assert.Error(err, tc.name)
		} else {
			assert.Equal(tc.err, err, tc.name)
		}
		assert.Equal(int64(wantN), n, tc.name)
		assert.Equal(1, writes, tc.name)
		assert.Nil(closeErr)
	}

	if op.Info().GetCapability().WriteCanEmpty() {
		path := fixture.NewFilePath()
		_, err := op.Write(ctx, path, nil)
		assert.Nil(err)
		r, err := op.Reader(ctx, path)
		assert.Nil(err)
		writes := 0
		n, err := r.WriteTo(copyWriterFunc(func(p []byte) (int, error) {
			writes++
			return len(p), nil
		}))
		closeErr := r.Close()
		assert.Nil(err)
		assert.Zero(n)
		assert.Zero(writes)
		assert.Nil(closeErr)
	}
}

func testReaderWriteToDestinationPanic(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	path := fixture.NewFilePath()
	_, err := op.Write(ctx, path, []byte("abc"))
	assert.Nil(err)
	r, err := op.Reader(ctx, path)
	assert.Nil(err)
	defer func() { assert.Nil(r.Close()) }()
	value := errors.New("destination panic")
	assert.PanicsWithValue(value, func() {
		_, _ = r.WriteTo(copyWriterFunc(func([]byte) (int, error) { panic(value) }))
	})
}

func testReadWithConcurrentChunkGap(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	path, content, size := fixture.NewFile()

	_, err := op.Write(ctx, path, content)
	assert.Nil(err, "write must succeed")

	bs, err := op.Read(ctx, path,
		opendal.ReadWithConcurrent(2),
		opendal.ReadWithChunk(1024*1024),
		opendal.ReadWithGap(4096),
	)
	assert.Nil(err)
	assert.Equal(size, uint(len(bs)), "read size")
	assert.Equal(content, bs, "read content")
}

func testReadWithWriteOptions(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	path := fixture.NewFilePath()
	content := genFixedBytes(1024 * 1024)
	offset, length := genOffsetLength(uint(len(content)))

	_, err := op.Write(ctx, path, content, opendal.WriteWithChunk(256*1024), opendal.WriteWithConcurrent(2))
	assert.Nil(err)

	bs, err := op.Read(ctx, path,
		opendal.ReadWithRange(uint64(offset), uint64(length)),
		opendal.ReadWithConcurrent(2),
		opendal.ReadWithChunk(128*1024),
		opendal.ReadWithGap(4096),
	)
	assert.Nil(err)
	assert.Equal(length, int64(len(bs)), "read range size")
	assert.Equal(content[offset:offset+length], bs, "read range content")
}

func alignConditionalReadMtime(assert *require.Assertions, info *opendal.OperatorInfo, path string) {
	if info.GetScheme() != "fs" {
		return
	}

	// The C binding exposes millisecond timestamps, while fs compares the native mtime.
	mtime := time.Now().Truncate(time.Second)
	assert.NoError(os.Chtimes(filepath.Join(info.GetRoot(), path), mtime, mtime))
}

func testReadWithIfModifiedSince(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	path, content, _ := fixture.NewFile()

	_, err := op.Write(ctx, path, content)
	assert.Nil(err, "write must succeed")
	alignConditionalReadMtime(assert, op.Info(), path)

	meta, err := op.Stat(ctx, path)
	assert.Nil(err)
	lastModified := meta.LastModified()

	bs, err := op.Read(ctx, path, opendal.ReadWithIfModifiedSince(lastModified.Add(-time.Second)))
	assert.Nil(err, "read with if-modified-since before last modified must succeed")
	assert.Equal(content, bs, "read content")

	_, err = op.Read(ctx, path, opendal.ReadWithIfModifiedSince(lastModified))
	assert.NotNil(err)
	assert.Equal(opendal.CodeConditionNotMatch, assertErrorCode(err))
}

func testReadWithIfUnmodifiedSince(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	path, content, _ := fixture.NewFile()

	_, err := op.Write(ctx, path, content)
	assert.Nil(err, "write must succeed")
	info := op.Info()
	alignConditionalReadMtime(assert, info, path)

	meta, err := op.Stat(ctx, path)
	assert.Nil(err)
	lastModified := meta.LastModified()

	bs, err := op.Read(ctx, path, opendal.ReadWithIfUnmodifiedSince(lastModified.Add(time.Second)))
	assert.Nil(err, "read with if-unmodified-since after last modified must succeed")
	assert.Equal(content, bs, "read content")

	if info.GetScheme() == "fs" {
		bs, err := op.Read(ctx, path, opendal.ReadWithIfUnmodifiedSince(lastModified))
		assert.Nil(err, "read with if-unmodified-since at last modified must succeed")
		assert.Equal(content, bs, "read content")
	}

	_, err = op.Read(ctx, path, opendal.ReadWithIfUnmodifiedSince(lastModified.Add(-time.Second)))
	assert.NotNil(err)
	assert.Equal(opendal.CodeConditionNotMatch, assertErrorCode(err))
}

func testReadWithVersion(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	path, content, _ := fixture.NewFile()

	_, err := op.Write(ctx, path, content)
	assert.Nil(err, "write must succeed")

	meta, err := op.Stat(ctx, path)
	assert.Nil(err)
	version, ok := meta.Version()
	if !ok {
		return
	}

	data, err := op.Read(ctx, path, opendal.ReadWithVersion(version))
	assert.Nil(err)
	assert.Equal(content, data, "read content")

	// After overwriting, the previous version data is still readable.
	_, err = op.Write(ctx, path, []byte("1"))
	assert.Nil(err, "overwrite must succeed")
	second, err := op.Read(ctx, path, opendal.ReadWithVersion(version))
	assert.Nil(err)
	assert.Equal(content, second, "read old version content")
}

func testReadWithRange(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	path, content, size := fixture.NewFile()
	offset, length := genOffsetLength(size)

	_, err := op.Write(ctx, path, content)
	assert.Nil(err, "write must succeed")

	bs, err := op.Read(ctx, path, opendal.ReadWithRange(uint64(offset), uint64(length)))
	assert.Nil(err)
	assert.Equal(length, int64(len(bs)), "read range size")
	assert.Equal(content[offset:offset+length], bs, "read range content")
}

func testReadWithRangeFrom(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	path, content, size := fixture.NewFile()
	offset, _ := genOffsetLength(size)

	_, err := op.Write(ctx, path, content)
	assert.Nil(err, "write must succeed")

	bs, err := op.Read(ctx, path, opendal.ReadWithRangeFrom(uint64(offset)))
	assert.Nil(err)
	assert.Equal(int64(size)-offset, int64(len(bs)), "read range-from size")
	assert.Equal(content[offset:], bs, "read range-from content")
}

func testReadWithContentLengthHint(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	path, content, size := fixture.NewFile()

	_, err := op.Write(ctx, path, content)
	assert.Nil(err, "write must succeed")

	// An accurate hint must not change the result of a full read.
	bs, err := op.Read(ctx, path, opendal.ReadWithContentLengthHint(uint64(size)))
	assert.Nil(err)
	assert.Equal(size, uint(len(bs)), "read size")
	assert.Equal(content, bs, "read content")

	// The hint is an execution hint only; it must also work combined with a range.
	offset, length := genOffsetLength(size)
	bs, err = op.Read(ctx, path,
		opendal.ReadWithRange(uint64(offset), uint64(length)),
		opendal.ReadWithContentLengthHint(uint64(size)),
	)
	assert.Nil(err)
	assert.Equal(length, int64(len(bs)), "read range size")
	assert.Equal(content[offset:offset+length], bs, "read range content")
}

func testReadWithIfMatch(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	path, content, _ := fixture.NewFile()

	_, err := op.Write(ctx, path, content)
	assert.Nil(err, "write must succeed")

	meta, err := op.Stat(ctx, path)
	assert.Nil(err)
	etag, ok := meta.ETag()
	if !ok {
		return
	}

	_, err = op.Read(ctx, path, opendal.ReadWithIfMatch("\"invalid_etag\""))
	assert.NotNil(err)
	assert.Equal(opendal.CodeConditionNotMatch, assertErrorCode(err))

	bs, err := op.Read(ctx, path, opendal.ReadWithIfMatch(etag))
	assert.Nil(err, "read with matching etag must succeed")
	assert.Equal(content, bs, "read content")
}

func testReadWithIfNoneMatch(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	path, content, _ := fixture.NewFile()

	_, err := op.Write(ctx, path, content)
	assert.Nil(err, "write must succeed")

	meta, err := op.Stat(ctx, path)
	assert.Nil(err)
	etag, ok := meta.ETag()
	if !ok {
		return
	}

	_, err = op.Read(ctx, path, opendal.ReadWithIfNoneMatch(etag))
	assert.NotNil(err)
	assert.Equal(opendal.CodeConditionNotMatch, assertErrorCode(err))

	bs, err := op.Read(ctx, path, opendal.ReadWithIfNoneMatch("\"invalid_etag\""))
	assert.Nil(err, "read with non-matching etag must succeed")
	assert.Equal(content, bs, "read content")
}

func testReadFull(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	path, content, size := fixture.NewFile()

	_, err := op.Write(ctx, path, content)
	assert.Nil(err, "write must succeed")

	bs, err := op.Read(ctx, path)
	assert.Nil(err)
	assert.Equal(size, uint(len(bs)), "read size")
	assert.Equal(content, bs, "read content")
}

func testReader(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	path, content, size := fixture.NewFile()

	_, err := op.Write(ctx, path, content)
	assert.Nil(err, "write must succeed")

	r, err := op.Reader(ctx, path)
	assert.Nil(err)
	defer r.Close()
	bs := make([]byte, size)
	n, err := io.ReadFull(r, bs)
	assert.Nil(err)
	assert.Equal(size, uint(n), "read size")
	assert.Equal(content, bs[:n], "read content")
}

func testReadNotExist(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	path := fixture.NewFilePath()

	_, err := op.Read(ctx, path)
	assert.NotNil(err)
	assert.Equal(opendal.CodeNotFound, assertErrorCode(err))
}

func testReadWithDirPath(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	if !op.Info().GetCapability().CreateDir() {
		return
	}

	path := fixture.NewDirPath()

	assert.Nil(op.CreateDir(ctx, path), "create must succeed")

	_, err := op.Read(ctx, path)
	assert.NotNil(err)
	assert.Equal(opendal.CodeIsADirectory, assertErrorCode(err))
}

func testReadWithSpecialChars(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	path, content, size := fixture.NewFileWithPath(uuid.NewString() + " !@#$%^&()_+-=;',.txt")

	_, err := op.Write(ctx, path, content)
	assert.Nil(err, "write must succeed")

	bs, err := op.Read(ctx, path)
	assert.Nil(err)
	assert.Equal(size, uint(len(bs)))
	assert.Equal(content, bs)
}

func testIOCopy(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	path := fixture.NewFilePath()
	prefix, tail := []byte("prefix"), []byte("tail")
	maxSize := contentMaxSize(op.Info().GetCapability())
	if maxSize <= uint(len(prefix)+len(tail)) {
		return
	}
	size := min(uint(2*copyBufferSize+17), maxSize-uint(len(prefix)+len(tail)))
	content := genFixedBytes(size)
	_, err := op.Write(ctx, path, content)
	assert.Nil(err)

	// Use a separate operator to test copying between operators.
	other, _, err := newOperator()
	assert.Nil(err)
	defer other.Close()
	for _, method := range []string{"Copy", "CopyBuffer", "ReadFrom", "WriteTo"} {
		r, err := op.Reader(ctx, path)
		assert.Nil(err)
		offset := int64(size / 3)
		_, err = r.Seek(offset, io.SeekStart)
		assert.Nil(err)
		pathCopy := fixture.NewFilePath()
		w, err := other.Writer(ctx, pathCopy)
		assert.Nil(err)
		_, err = w.Write(prefix)
		assert.Nil(err)
		var n int64
		switch method {
		case "Copy":
			n, err = io.Copy(w, r)
		case "CopyBuffer":
			n, err = io.CopyBuffer(w, r, make([]byte, 7))
		case "ReadFrom":
			n, err = w.ReadFrom(r)
		case "WriteTo":
			n, err = r.WriteTo(w)
		}
		assert.Nil(err, method)
		assert.Equal(int64(size)-offset, n, method)
		pos, err := r.Seek(0, io.SeekCurrent)
		assert.Nil(err)
		assert.Equal(int64(size), pos)
		n, err = w.ReadFrom(r)
		assert.Nil(err, "copying a reader already at EOF succeeds")
		assert.Zero(n)
		_, err = w.Write(tail)
		assert.Nil(err, "copy must leave the writer open")
		assert.Nil(r.Close())
		meta, err := w.Close(ctx)
		assert.Nil(err)
		assert.NotNil(meta)
		got, err := other.Read(ctx, pathCopy)
		assert.Nil(err)
		want := bytes.Join([][]byte{prefix, content[offset:], tail}, nil)
		assert.Equal(want, got, method)
	}
}

func testReaderSeek(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	path, content, size := fixture.NewFile()
	offset, length := genOffsetLength(size)

	_, err := op.Write(ctx, path, content)
	assert.Nil(err, "write must succeed")

	r, err := op.Reader(ctx, path)
	assert.Nil(err)
	defer r.Close()

	pos, err := r.Seek(offset, io.SeekStart)
	assert.Nil(err, "seek must succeed")
	assert.Equal(int64(offset), pos, "seek start offset")
	bs := make([]byte, length)
	n, err := io.ReadFull(r, bs)
	assert.Nil(err, "read must succeed")
	assert.Equal(length, int64(n), "read size")
	assert.Equal(content[offset:offset+length], bs[:n], "read content")

	pos, err = r.Seek(-length, io.SeekCurrent)
	assert.Nil(err, "seek must succeed")
	assert.Equal(offset, pos, "seek current offset")
	bs = make([]byte, length)
	n, err = io.ReadFull(r, bs)
	assert.Nil(err, "read must succeed")
	assert.Equal(length, int64(n), "read size")
	assert.Equal(content[offset:offset+length], bs[:n], "read content")

	pos, err = r.Seek(-length, io.SeekEnd)
	assert.Nil(err, "seek must succeed")
	assert.Equal(int64(size)-length, pos, "seek end offset")
	bs = make([]byte, length)
	n, err = io.ReadFull(r, bs)
	assert.Nil(err, "read must succeed")
	assert.Equal(length, int64(n), "read size")
	assert.Equal(content[int64(size)-length:size], bs[:n], "read content")
}

func testReaderWithConcurrentChunkGap(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	path, content, size := fixture.NewFile()

	_, err := op.Write(ctx, path, content)
	assert.Nil(err, "write must succeed")

	r, err := op.Reader(ctx, path,
		opendal.ReaderWithConcurrent(2),
		opendal.ReaderWithChunk(1024*1024),
		opendal.ReaderWithGap(4096),
		opendal.ReaderWithPrefetch(2),
	)
	assert.Nil(err)
	defer r.Close()

	bs := make([]byte, size)
	n, err := io.ReadFull(r, bs)
	assert.Nil(err)
	assert.Equal(size, uint(n), "read size")
	assert.Equal(content, bs[:n], "read content")
}

func testReaderWithIfMatch(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	path, content, size := fixture.NewFile()

	_, err := op.Write(ctx, path, content)
	assert.Nil(err, "write must succeed")

	meta, err := op.Stat(ctx, path)
	assert.Nil(err)
	etag, ok := meta.ETag()
	if !ok {
		return
	}

	// Some backends defer the request to the first read: reader creation then
	// succeeds and the condition failure surfaces from Read(). The C reader maps
	// read-time errors to CodeUnexpected, so only the eager (creation) path
	// carries the precise CodeConditionNotMatch.
	r, err := op.Reader(ctx, path, opendal.ReaderWithIfMatch("\"invalid_etag\""))
	if err != nil {
		assert.Equal(opendal.CodeConditionNotMatch, assertErrorCode(err))
	} else {
		_, readErr := r.Read(make([]byte, size))
		assert.NotNil(readErr, "reader with non-matching etag must fail on read")
		assert.Nil(r.Close(), "close reader must succeed")
	}

	r, err = op.Reader(ctx, path, opendal.ReaderWithIfMatch(etag))
	assert.Nil(err, "reader with matching etag must succeed")
	defer r.Close()
	bs := make([]byte, size)
	n, err := io.ReadFull(r, bs)
	assert.Nil(err)
	assert.Equal(content, bs[:n], "read content")
}

func testReaderWithVersionConditions(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	path, _, _ := fixture.NewFile()
	_, err := op.Write(ctx, path, []byte("first"))
	assert.NoError(err)
	meta, err := op.Stat(ctx, path)
	assert.NoError(err)
	version, ok := meta.Version()
	assert.True(ok)

	read := func(opt opendal.WithReaderFn) ([]byte, error) {
		r, err := op.Reader(ctx, path, opt)
		if err != nil {
			return nil, err
		}
		defer r.Close()
		return io.ReadAll(r)
	}
	match := opendal.ReaderWithIfVersionMatch(version)
	notMatch := opendal.ReaderWithIfVersionNotMatch(version)
	data, err := read(match)
	assert.NoError(err)
	assert.Equal("first", string(data))
	_, err = read(notMatch)
	assert.Error(err)
	assert.Equal(opendal.CodeConditionNotMatch, assertErrorCode(err))

	_, err = op.Write(ctx, path, []byte("second"))
	assert.NoError(err)
	_, err = read(match)
	assert.Error(err)
	assert.Equal(opendal.CodeConditionNotMatch, assertErrorCode(err))
	data, err = read(notMatch)
	assert.NoError(err)
	assert.Equal("second", string(data))
}

func testReaderWithVersion(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	path, content, size := fixture.NewFile()

	_, err := op.Write(ctx, path, content)
	assert.Nil(err, "write must succeed")

	meta, err := op.Stat(ctx, path)
	assert.Nil(err)
	version, ok := meta.Version()
	if !ok {
		return
	}

	r, err := op.Reader(ctx, path, opendal.ReaderWithVersion(version))
	assert.Nil(err)
	defer r.Close()
	bs := make([]byte, size)
	n, err := io.ReadFull(r, bs)
	assert.Nil(err)
	assert.Equal(content, bs[:n], "read version content")
}
