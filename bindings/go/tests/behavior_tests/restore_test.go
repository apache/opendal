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

	"github.com/apache/opendal/bindings/go"
	"github.com/stretchr/testify/require"
)

func testsRestore(cap *opendal.Capability) []behaviorTest {
	if !cap.Restore() || !cap.Read() || !cap.Write() || !cap.Delete() || !cap.Stat() || !cap.StatWithVersion() ||
		!isCapEnabled(cap.RestoreWithVersion, "restore_with_version") ||
		!isCapEnabled(cap.RestoreWithIfNotExists, "restore_with_if_not_exists") {
		return nil
	}
	return []behaviorTest{testRestoreWithIfNotExists}
}

func testRestoreWithIfNotExists(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	path := fixture.NewFilePath()
	_, err := op.Write(ctx, path, []byte("original"))
	assert.NoError(err)
	meta, err := op.Stat(ctx, path)
	assert.NoError(err)
	version, ok := meta.Version()
	assert.True(ok, "expected a stored version")
	opts := []opendal.WithRestoreFn{opendal.RestoreWithVersion(version), opendal.RestoreWithIfNotExists(true)}

	_, err = op.Write(ctx, path, []byte("replacement"))
	assert.NoError(err)
	err = op.Restore(ctx, path, opts...)
	assert.Error(err)
	assert.Equal(opendal.CodeConditionNotMatch, assertErrorCode(err))
	data, err := op.Read(ctx, path)
	assert.NoError(err)
	assert.Equal([]byte("replacement"), data)

	assert.NoError(op.Delete(ctx, path))
	assert.NoError(op.Restore(ctx, path, opts...))
	data, err = op.Read(ctx, path)
	assert.NoError(err)
	assert.Equal([]byte("original"), data)
}
