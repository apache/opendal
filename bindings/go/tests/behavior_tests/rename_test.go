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

	"github.com/apache/opendal/bindings/go"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func (s *suite) testsRename(cap *opendal.Capability) {
	enabled := cap.Read() && cap.Write() && cap.Rename()
	s.add(enabled,
		testRenameFile,
		testRenameNonExistingSource,
		testRenameSourceDir,
		testRenameTargetDir,
		testRenameSelf,
		testRenameNested,
		testRenameOverwrite,
		testRenameIfNotExists,
	)
}

func testRenameFile(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	sourcePath, sourceContent, _ := fixture.NewFile()

	_, err := op.Write(ctx, sourcePath, sourceContent)
	assert.Nil(err, "write must succeed")

	targetPath := fixture.NewFilePath()

	assert.Nil(op.Rename(ctx, sourcePath, targetPath))

	_, err = op.Stat(ctx, sourcePath)
	assert.NotNil(err, "stat must fail")
	assert.Equal(opendal.CodeNotFound, assertErrorCode(err))

	targetContent, err := op.Read(ctx, targetPath)
	assert.Nil(err)
	assert.Equal(sourceContent, targetContent)
}

func testRenameNonExistingSource(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	sourcePath := fixture.NewFilePath()
	targetPath := fixture.NewFilePath()

	err := op.Rename(ctx, sourcePath, targetPath)
	assert.NotNil(err, "rename must fail")
	assert.Equal(opendal.CodeNotFound, assertErrorCode(err))
}

func testRenameSourceDir(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	if !op.Info().GetCapability().CreateDir() {
		fixture.t.Skip("requires CreateDir")
	}

	sourcePath := fixture.NewDirPath()
	targetPth := fixture.NewFilePath()

	assert.Nil(op.CreateDir(ctx, sourcePath), "create must succeed")

	err := op.Rename(ctx, sourcePath, targetPth)
	assert.NotNil(err, "rename must fail")
	assert.Equal(opendal.CodeIsADirectory, assertErrorCode(err))
}

func testRenameTargetDir(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	if !op.Info().GetCapability().CreateDir() {
		fixture.t.Skip("requires CreateDir")
	}

	sourcePath, sourceContent, _ := fixture.NewFile()

	_, err := op.Write(ctx, sourcePath, sourceContent)
	assert.Nil(err, "write must succeed")

	targetPath := fixture.NewDirPath()
	assert.Nil(op.CreateDir(ctx, targetPath))

	err = op.Rename(ctx, sourcePath, targetPath)
	assert.NotNil(err)
	assert.Equal(opendal.CodeIsADirectory, assertErrorCode(err))
}

func testRenameSelf(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	sourcePath, sourceContent, _ := fixture.NewFile()

	_, err := op.Write(ctx, sourcePath, sourceContent)
	assert.Nil(err, "write must succeed")

	err = op.Rename(ctx, sourcePath, sourcePath)
	assert.NotNil(err)
	assert.Equal(opendal.CodeIsSameFile, assertErrorCode(err))
}

func testRenameNested(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	sourcePath, sourceContent, _ := fixture.NewFile()

	_, err := op.Write(ctx, sourcePath, sourceContent)
	assert.Nil(err, "write must succeed")

	targetPath := fixture.PushPath(fmt.Sprintf(
		"%s/%s/%s",
		uuid.NewString(),
		uuid.NewString(),
		uuid.NewString(),
	))

	assert.Nil(op.Rename(ctx, sourcePath, targetPath))

	_, err = op.Stat(ctx, sourcePath)
	assert.NotNil(err, "stat must fail")
	assert.Equal(opendal.CodeNotFound, assertErrorCode(err))

	targetContent, err := op.Read(ctx, targetPath)
	assert.Nil(err, "read must succeed")
	assert.Equal(sourceContent, targetContent)
}

func testRenameOverwrite(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	sourcePath, sourceContent, _ := fixture.NewFile()

	_, err := op.Write(ctx, sourcePath, sourceContent)
	assert.Nil(err, "write must succeed")

	targetPath, targetContent, _ := fixture.NewFile()
	assert.NotEqual(sourceContent, targetContent)

	_, err = op.Write(ctx, targetPath, targetContent)
	assert.Nil(err, "write must succeed")

	assert.Nil(op.Rename(ctx, sourcePath, targetPath))

	_, err = op.Stat(ctx, sourcePath)
	assert.NotNil(err, "stat must fail")
	assert.Equal(opendal.CodeNotFound, assertErrorCode(err))

	targetContent, err = op.Read(ctx, targetPath)
	assert.Nil(err, "read must succeed")
	assert.Equal(sourceContent, targetContent)
}

func testRenameIfNotExists(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	src, dest := fixture.NewFilePath(), fixture.NewFilePath()
	_, err := op.Write(ctx, src, []byte("winner"))
	assert.NoError(err)

	err = op.RenameWithOptions(ctx, src, dest, opendal.RenameWithIfNotExists(true))
	if !op.Info().GetCapability().RenameWithIfNotExists() {
		assert.Error(err)
		assert.Equal(opendal.CodeUnsupported, assertErrorCode(err))
		data, err := op.Read(ctx, src)
		assert.NoError(err)
		assert.Equal("winner", string(data))
	} else {
		assert.NoError(err)
		_, err = op.Read(ctx, src)
		assert.Error(err)
		assert.Equal(opendal.CodeNotFound, assertErrorCode(err))

		_, err = op.Write(ctx, src, []byte("challenger"))
		assert.NoError(err)
		err = op.RenameWithOptions(ctx, src, dest, opendal.RenameWithIfNotExists(true))
		assert.Error(err)
		assert.Equal(opendal.CodeConditionNotMatch, assertErrorCode(err))
		for path, want := range map[string]string{src: "challenger", dest: "winner"} {
			data, err := op.Read(ctx, path)
			assert.NoError(err)
			assert.Equal(want, string(data))
		}
	}
}
