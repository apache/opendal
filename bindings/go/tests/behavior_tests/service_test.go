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
	"net/http"
	"time"

	opendal "github.com/apache/opendal/bindings/go"
	"github.com/stretchr/testify/require"
)

func testGCSListWithDeleted(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	path := writeListedFile(ctx, assert, op, fixture)
	metadata, err := op.Stat(ctx, path)
	assert.NoError(err)
	generation, ok := metadata.Version()
	assert.True(ok, "GCS generation must be present")
	assert.NotEmpty(generation)
	assert.Nil(op.Delete(ctx, path), "delete must succeed")

	versions, err := op.List(ctx, path, opendal.ListWithVersions(true))
	assert.NoError(err)
	defer versions.Close()
	for versions.Next(ctx) {
		entry := versions.Entry()
		if entry.Path() == path {
			version, ok := entry.Metadata().Version()
			if ok && version == generation {
				assert.NoError(op.Delete(ctx, path, opendal.DeleteWithVersion(generation)))
				break
			}
		}
	}
	assert.NoError(versions.Error())

	assert.Equal(generation, deletedVersion(ctx, assert, op, path))
}

func testPresignStatWithOverrideContentType(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture) {
	path, content, _ := fixture.NewFile()
	contentType := "application/octet-stream"

	_, err := op.Write(ctx, path, content)
	assert.Nil(err)

	req, err := op.PresignStat(ctx, path, time.Hour, opendal.StatWithOverrideContentType(contentType))
	assert.Nil(err)

	resp, err := http.DefaultClient.Do(req)
	assert.Nil(err)
	defer resp.Body.Close()
	assert.Equal(http.StatusOK, resp.StatusCode)
	assert.Equal(contentType, resp.Header.Get("Content-Type"))
}
