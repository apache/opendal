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
	"context"
	"fmt"

	opendal "github.com/apache/opendal/bindings/go"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func (s *suite) testsCopy(cap *opendal.Capability) {
	enabled := cap.Read() && cap.Write() && cap.Copy()
	s.add(enabled,
		testCopyFileWithASCIIName,
		testCopyFileWithNonASCIIName,
		testCopyNonExistingSource,
		testCopySelf,
		testCopyNested,
		testCopyOverwrite,
		testCopierFile,
		testCopierCompletion,
		testCopierAbort,
		testCopierClosed,
	)
	s.add(enabled && cap.CreateDir(), testCopySourceDir, testCopyTargetDir)
	s.add(enabled && isCapEnabled(cap.CopyWithIfNotExists, "copy_with_if_not_exists"), testCopyWithIfNotExistsToNewFile, testCopyWithIfNotExistsToExistingFile,
		testCopierWithIfNotExistsToNewFile, testCopierWithIfNotExistsToExistingFile)
	s.add(enabled && isCapEnabled(cap.CopyWithIfMatch, "copy_with_if_match"), testCopyWithIfMatchMatch, testCopyWithIfMatchMismatch)
	s.add(enabled && cap.Stat() && (isCapEnabled(cap.CopyWithIfMatch, "copy_with_if_match") || isCapEnabled(cap.CopyWithIfVersionMatch, "copy_with_if_version_match")), testCopyWithIfNotChanged)
	s.add(enabled && isCapEnabled(cap.CopyWithSourceVersion, "copy_with_source_version"), testCopyWithSourceVersionToNewFile, testCopyWithSourceVersionToSameFile)
	s.add(enabled && cap.Stat() && isCapEnabled(cap.WriteWithUserMetadata, "write_with_user_metadata") &&
		isCapEnabled(cap.CopyWithReplaceMetadata, "copy_with_replace_metadata"), testCopyReplaceMetadata)
	s.add(enabled && isCapEnabled(cap.CopyCanMulti, "copy_can_multi"), testCopyWithChunk, testCopyWithChunkAndConcurrent, testCopierMultipart)
}

func testCopyFileWithASCIIName(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	sourcePath, sourceContent, _ := fixture.NewFile()

	_, err := op.Write(ctx, sourcePath, sourceContent)
	assert.Nil(err)

	targetPath := fixture.NewFilePath()

	assert.Nil(op.Copy(ctx, sourcePath, targetPath))

	targetContent, err := op.Read(ctx, targetPath)
	assert.Nil(err, "read must succeed")
	assert.Equal(sourceContent, targetContent)
}

func testCopyFileWithNonASCIIName(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	sourcePath, sourceContent, _ := fixture.NewFileWithPath("🐂🍺中文.docx")
	targetPath := fixture.PushPath("😈🐅Français.docx")

	_, err := op.Write(ctx, sourcePath, sourceContent)
	assert.Nil(err)
	assert.Nil(op.Copy(ctx, sourcePath, targetPath))

	targetContent, err := op.Read(ctx, targetPath)
	assert.Nil(err, "read must succeed")
	assert.Equal(sourceContent, targetContent)
}

func testCopyNonExistingSource(ctx context.Context, assert *require.Assertions, op *opendal.Operator, _ *fixture) {
	sourcePath := uuid.NewString()
	targetPath := uuid.NewString()

	err := op.Copy(ctx, sourcePath, targetPath)
	assert.NotNil(err, "copy must fail")
	assert.Equal(opendal.CodeNotFound, assertErrorCode(err))
}

func testCopySourceDir(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	sourcePath := fixture.NewDirPath()
	targetPath := uuid.NewString()

	assert.Nil(op.CreateDir(ctx, sourcePath))

	err := op.Copy(ctx, sourcePath, targetPath)
	assert.NotNil(err, "copy must fail")
	assert.Equal(opendal.CodeIsADirectory, assertErrorCode(err))
}

func testCopyTargetDir(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	sourcePath, sourceContent, _ := fixture.NewFile()

	_, err := op.Write(ctx, sourcePath, sourceContent)
	assert.Nil(err)

	targetPath := fixture.NewDirPath()

	assert.Nil(op.CreateDir(ctx, targetPath))

	err = op.Copy(ctx, sourcePath, targetPath)
	assert.NotNil(err, "copy must fail")
	assert.Equal(opendal.CodeIsADirectory, assertErrorCode(err))
}

func testCopySelf(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	sourcePath, sourceContent, _ := fixture.NewFile()

	_, err := op.Write(ctx, sourcePath, sourceContent)
	assert.Nil(err)

	err = op.Copy(ctx, sourcePath, sourcePath)
	assert.NotNil(err, "copy must fail")
	assert.Equal(opendal.CodeIsSameFile, assertErrorCode(err))
}

func testCopyNested(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	sourcePath, sourceContent, _ := fixture.NewFile()

	_, err := op.Write(ctx, sourcePath, sourceContent)
	assert.Nil(err)

	targetPath := fixture.PushPath(fmt.Sprintf(
		"%s/%s/%s",
		uuid.NewString(),
		uuid.NewString(),
		uuid.NewString(),
	))

	assert.Nil(op.Copy(ctx, sourcePath, targetPath))

	targetContent, err := op.Read(ctx, targetPath)
	assert.Nil(err, "read must succeed")
	assert.Equal(sourceContent, targetContent)
}

func testCopyOverwrite(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	sourcePath, sourceContent, _ := fixture.NewFile()

	_, err := op.Write(ctx, sourcePath, sourceContent)
	assert.Nil(err)

	targetPath, targetContent, _ := fixture.NewFile()
	assert.NotEqual(sourceContent, targetContent)

	_, err = op.Write(ctx, targetPath, targetContent)
	assert.Nil(err)

	assert.Nil(op.Copy(ctx, sourcePath, targetPath))

	targetContent, err = op.Read(ctx, targetPath)
	assert.Nil(err, "read must succeed")
	assert.Equal(sourceContent, targetContent)
}

func driveCopier(ctx context.Context, copier *opendal.Copier) error {
	for {
		_, ok, err := copier.Next(ctx)
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
	}
}

func testCopierFile(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	sourcePath, sourceContent, _ := fixture.NewFile()
	_, err := op.Write(ctx, sourcePath, sourceContent)
	assert.Nil(err)

	targetPath := fixture.NewFilePath()
	copier, err := op.Copier(ctx, sourcePath, targetPath)
	assert.Nil(err, "create copier must succeed")
	defer copier.Close()

	assert.Nil(driveCopier(ctx, copier), "copier must drive to completion")

	targetContent, err := op.Read(ctx, targetPath)
	assert.Nil(err, "read must succeed")
	assert.Equal(sourceContent, targetContent)
}

func testCopierCompletion(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	sourcePath, sourceContent, _ := fixture.NewFile()
	_, err := op.Write(ctx, sourcePath, sourceContent)
	assert.Nil(err)

	targetPath := fixture.NewFilePath()
	copier, err := op.Copier(ctx, sourcePath, targetPath)
	assert.Nil(err, "create copier must succeed")
	defer copier.Close()

	assert.Nil(driveCopier(ctx, copier), "copier must drive to completion")

	_, ok, err := copier.Next(ctx)
	assert.Nil(err, "next on completed copier must not error")
	assert.False(ok, "completed copier must keep reporting no progress")
}

func testCopierAbort(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	sourcePath, sourceContent, _ := fixture.NewFile()
	_, err := op.Write(ctx, sourcePath, sourceContent)
	assert.Nil(err)

	targetPath := fixture.NewFilePath()
	copier, err := op.Copier(ctx, sourcePath, targetPath)
	assert.Nil(err, "create copier must succeed")
	defer copier.Close()

	assert.Nil(copier.Abort(ctx), "abort must succeed")
}

func testCopierClosed(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	sourcePath, sourceContent, _ := fixture.NewFile()
	_, err := op.Write(ctx, sourcePath, sourceContent)
	assert.Nil(err)

	targetPath := fixture.NewFilePath()
	copier, err := op.Copier(ctx, sourcePath, targetPath)
	assert.Nil(err, "create copier must succeed")

	assert.Nil(copier.Close(), "close must succeed")
	assert.Nil(copier.Close(), "close must be idempotent")

	_, ok, err := copier.Next(ctx)
	assert.Nil(err, "next on a closed copier must not error")
	assert.False(ok, "closed copier must report no progress")
	assert.Nil(copier.Abort(ctx), "abort on a closed copier must be a no-op")
}

func testCopierWithIfNotExistsToNewFile(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	sourcePath, sourceContent, _ := fixture.NewFile()
	_, err := op.Write(ctx, sourcePath, sourceContent)
	assert.Nil(err)

	targetPath := fixture.NewFilePath()
	copier, err := op.CopierWith(ctx, sourcePath, targetPath, &opendal.CopyOptions{IfNotExists: true})
	assert.Nil(err, "create copier must succeed")
	defer copier.Close()

	assert.Nil(driveCopier(ctx, copier), "copier must drive to completion")

	bs, err := op.Read(ctx, targetPath)
	assert.Nil(err, "read must succeed")
	assert.Equal(sourceContent, bs)
}

func testCopierWithIfNotExistsToExistingFile(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	sourcePath, sourceContent, _ := fixture.NewFile()
	_, err := op.Write(ctx, sourcePath, sourceContent)
	assert.Nil(err)

	targetPath, targetContent, _ := fixture.NewFile()
	_, err = op.Write(ctx, targetPath, targetContent)
	assert.Nil(err)

	copier, err := op.CopierWith(ctx, sourcePath, targetPath, &opendal.CopyOptions{IfNotExists: true})
	assert.Nil(err, "create copier must succeed")
	defer copier.Close()

	err = driveCopier(ctx, copier)
	assert.NotNil(err, "copier must fail when target exists")
	assert.Equal(opendal.CodeConditionNotMatch, assertErrorCode(err))

	bs, err := op.Read(ctx, targetPath)
	assert.Nil(err, "read must succeed")
	assert.Equal(targetContent, bs, "target must not be overwritten")
}

func testCopyWithIfNotExistsToNewFile(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	sourcePath, sourceContent, _ := fixture.NewFile()
	_, err := op.Write(ctx, sourcePath, sourceContent)
	assert.Nil(err)

	targetPath := fixture.NewFilePath()
	assert.Nil(op.CopyWith(ctx, sourcePath, targetPath, &opendal.CopyOptions{IfNotExists: true}))

	bs, err := op.Read(ctx, targetPath)
	assert.Nil(err, "read must succeed")
	assert.Equal(sourceContent, bs)
}

func testCopyWithIfNotExistsToExistingFile(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	sourcePath, sourceContent, _ := fixture.NewFile()
	_, err := op.Write(ctx, sourcePath, sourceContent)
	assert.Nil(err)

	targetPath, targetContent, _ := fixture.NewFile()
	_, err = op.Write(ctx, targetPath, targetContent)
	assert.Nil(err)

	err = op.CopyWith(ctx, sourcePath, targetPath, &opendal.CopyOptions{IfNotExists: true})
	assert.NotNil(err)
	assert.Equal(opendal.CodeConditionNotMatch, assertErrorCode(err))

	bs, err := op.Read(ctx, targetPath)
	assert.Nil(err, "read must succeed")
	assert.Equal(targetContent, bs, "target must not be overwritten")
}

func testCopyWithIfMatchMatch(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	sourcePath, sourceContent, _ := fixture.NewFile()
	_, err := op.Write(ctx, sourcePath, sourceContent)
	assert.Nil(err)

	targetPath, targetContent, _ := fixture.NewFile()
	assert.NotEqual(sourceContent, targetContent)
	_, err = op.Write(ctx, targetPath, targetContent)
	assert.Nil(err)

	meta, err := op.Stat(ctx, targetPath)
	assert.Nil(err, "stat must succeed")
	etag, ok := meta.ETag()
	assert.True(ok, "etag must exist")

	assert.Nil(op.CopyWith(ctx, sourcePath, targetPath, &opendal.CopyOptions{IfMatch: &etag}))
	bs, err := op.Read(ctx, targetPath)
	assert.Nil(err, "read must succeed")
	assert.Equal(sourceContent, bs)
}

func testCopyWithIfMatchMismatch(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	sourcePath, sourceContent, _ := fixture.NewFile()
	_, err := op.Write(ctx, sourcePath, sourceContent)
	assert.Nil(err)

	targetPath, targetContent, _ := fixture.NewFile()
	assert.NotEqual(sourceContent, targetContent)
	_, err = op.Write(ctx, targetPath, targetContent)
	assert.Nil(err)

	err = op.CopyWith(ctx, sourcePath, targetPath, &opendal.CopyOptions{IfMatch: new("wrong-etag")})
	assert.NotNil(err)
	assert.Equal(opendal.CodeConditionNotMatch, assertErrorCode(err))

	bs, err := op.Read(ctx, targetPath)
	assert.Nil(err, "read must succeed")
	assert.Equal(targetContent, bs, "target must not be overwritten")
}

func testCopyWithIfNotChanged(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	src, dest := fixture.NewFilePath(), fixture.NewFilePath()
	_, err := op.Write(ctx, src, []byte("staged"))
	assert.NoError(err)
	_, err = op.Write(ctx, dest, []byte("original"))
	assert.NoError(err)
	before, err := op.Stat(ctx, dest)
	assert.NoError(err)
	_, err = op.Write(ctx, dest, []byte("replacement"))
	assert.NoError(err)

	err = op.CopyWith(ctx, src, dest, &opendal.CopyOptions{IfNotChanged: before})
	assert.Error(err)
	assert.Equal(opendal.CodeConditionNotMatch, assertErrorCode(err))
	data, err := op.Read(ctx, dest)
	assert.NoError(err)
	assert.Equal([]byte("replacement"), data)

	current, err := op.Stat(ctx, dest)
	assert.NoError(err)
	assert.NoError(op.CopyWith(ctx, src, dest, &opendal.CopyOptions{IfNotChanged: current}))
	data, err = op.Read(ctx, dest)
	assert.NoError(err)
	assert.Equal([]byte("staged"), data)
}

func testCopyWithSourceVersionToNewFile(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	sourcePath, sourceContent, _ := fixture.NewFile()
	_, err := op.Write(ctx, sourcePath, sourceContent)
	assert.Nil(err)

	meta, err := op.Stat(ctx, sourcePath)
	assert.Nil(err, "stat must succeed")
	version, ok := meta.Version()
	if !ok {
		fixture.t.Skip("stat returned no version")
	}

	newContent := genFixedBytes(uint(len(sourceContent)) + 1)
	_, err = op.Write(ctx, sourcePath, newContent)
	assert.Nil(err, "overwrite must succeed")

	targetPath := fixture.NewFilePath()
	assert.Nil(op.CopyWith(ctx, sourcePath, targetPath, &opendal.CopyOptions{SourceVersion: &version}))

	bs, err := op.Read(ctx, targetPath)
	assert.Nil(err, "read must succeed")
	assert.Equal(sourceContent, bs)
}

func testCopyWithSourceVersionToSameFile(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	sourcePath, sourceContent, _ := fixture.NewFile()
	_, err := op.Write(ctx, sourcePath, sourceContent)
	assert.Nil(err)

	meta, err := op.Stat(ctx, sourcePath)
	assert.Nil(err, "stat must succeed")
	version, ok := meta.Version()
	if !ok {
		fixture.t.Skip("stat returned no version")
	}

	newContent := genFixedBytes(uint(len(sourceContent)) + 1)
	_, err = op.Write(ctx, sourcePath, newContent)
	assert.Nil(err, "overwrite must succeed")

	assert.Nil(op.CopyWith(ctx, sourcePath, sourcePath, &opendal.CopyOptions{SourceVersion: &version}))

	bs, err := op.Read(ctx, sourcePath)
	assert.Nil(err, "read must succeed")
	assert.Equal(sourceContent, bs)
}

func testCopyReplaceMetadata(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	src, content, _ := fixture.NewFile()
	dest := fixture.NewFilePath()
	_, err := op.WriteWith(ctx, src, content, &opendal.WriteOptions{UserMetadata: map[string]string{"old": "value"}})
	assert.NoError(err)
	source, err := op.Stat(ctx, src)
	assert.NoError(err)
	assert.Equal("value", source.UserMetadata()["old"])

	// Use a copy without headers to learn the service defaults for this path.
	copier, err := op.CopierWith(ctx, src, dest, &opendal.CopyOptions{ReplaceMetadata: true})
	assert.NoError(err)
	defer copier.Close()
	assert.NoError(driveCopier(ctx, copier))
	defaults, err := op.Stat(ctx, dest)
	assert.NoError(err)
	assert.Empty(defaults.UserMetadata())

	opts := &opendal.CopyOptions{
		ReplaceMetadata:    true,
		ContentDisposition: new("attachment"),
		ContentEncoding:    new("identity"),
		CacheControl:       new("max-age=60"),
	}
	assert.NoError(op.CopyWith(ctx, src, dest, opts))
	meta, err := op.Stat(ctx, dest)
	assert.NoError(err)
	assert.Empty(meta.UserMetadata())
	for _, header := range []struct {
		want string
		get  func(*opendal.Metadata) (string, bool)
	}{
		{*opts.ContentDisposition, (*opendal.Metadata).ContentDisposition},
		{*opts.ContentEncoding, (*opendal.Metadata).ContentEncoding},
		{*opts.CacheControl, (*opendal.Metadata).CacheControl},
	} {
		if value, ok := header.get(meta); ok && value != header.want {
			fallback, present := header.get(defaults)
			assert.True(present, "unexpected header %q for %q", value, header.want)
			assert.Equal(fallback, value)
		}
	}
	data, err := op.Read(ctx, dest)
	assert.NoError(err)
	assert.Equal(content, data)
}

func copyMultiChunkSize(cap *opendal.Capability) (uint, uint) {
	chunk := cap.CopyMultiMinSize()
	// The test allocates one chunk plus one byte. The limit itself is uint64.
	if chunk == 0 || chunk >= uint64(^uint(0)>>1) {
		return 0, 0
	}
	maxChunk := cap.CopyMultiMaxSize()
	if maxChunk != 0 && chunk > maxChunk {
		return 0, 0
	}
	return uint(chunk), uint(chunk + 1)
}

func testCopyWithChunk(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	chunk, sourceSize := copyMultiChunkSize(op.Info().GetCapability())
	if sourceSize == 0 {
		fixture.t.Skip("multipart source exceeds the supported size")
	}

	sourcePath := fixture.NewFilePath()
	sourceContent := genFixedBytes(sourceSize)
	_, err := op.Write(ctx, sourcePath, sourceContent)
	assert.Nil(err)

	targetPath := fixture.NewFilePath()
	assert.Nil(op.CopyWith(ctx, sourcePath, targetPath, &opendal.CopyOptions{Chunk: chunk}))

	bs, err := op.Read(ctx, targetPath)
	assert.Nil(err, "read must succeed")
	assert.Equal(sourceContent, bs)
}

func testCopyWithChunkAndConcurrent(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	chunk, sourceSize := copyMultiChunkSize(op.Info().GetCapability())
	if sourceSize == 0 {
		fixture.t.Skip("multipart source exceeds the supported size")
	}

	sourcePath := fixture.NewFilePath()
	sourceContent := genFixedBytes(sourceSize)
	_, err := op.Write(ctx, sourcePath, sourceContent)
	assert.Nil(err)

	targetPath := fixture.NewFilePath()
	assert.Nil(op.CopyWith(ctx, sourcePath, targetPath, &opendal.CopyOptions{Chunk: chunk, Concurrent: 4}))

	bs, err := op.Read(ctx, targetPath)
	assert.Nil(err, "read must succeed")
	assert.Equal(sourceContent, bs)
}

func testCopierMultipart(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	chunk, sourceSize := copyMultiChunkSize(op.Info().GetCapability())
	if sourceSize == 0 {
		fixture.t.Skip("multipart source exceeds the supported size")
	}

	sourcePath := fixture.NewFilePath()
	sourceContent := genFixedBytes(sourceSize)
	_, err := op.Write(ctx, sourcePath, sourceContent)
	assert.Nil(err)

	targetPath := fixture.NewFilePath()
	copier, err := op.CopierWith(ctx, sourcePath, targetPath, &opendal.CopyOptions{Chunk: chunk})
	assert.Nil(err, "create copier must succeed")
	defer copier.Close()

	var steps int
	var total uint
	for {
		n, ok, err := copier.Next(ctx)
		assert.Nil(err, "copier next must succeed")
		if !ok {
			break
		}
		steps++
		total += n
	}

	assert.Greater(steps, 0, "multipart copier must report incremental progress")
	assert.Equal(uint(sourceSize), total, "reported progress must sum to source size")

	bs, err := op.Read(ctx, targetPath)
	assert.Nil(err, "read must succeed")
	assert.Equal(sourceContent, bs)
}
