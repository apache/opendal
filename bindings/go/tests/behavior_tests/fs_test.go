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

//go:build opendal_test_fs

package opendal_test

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	opendal "github.com/apache/opendal/bindings/go"
	"github.com/stretchr/testify/require"
)

func TestBehaviorFSReadAtLastModified(t *testing.T) {
	root := t.TempDir()
	op, err := opendal.NewOperator("fs", opendal.OperatorOptions{"root": root})
	require.NoError(t, err)
	defer op.Close()
	content := []byte("hello")
	_, err = op.Write(t.Context(), "file", content)
	require.NoError(t, err)
	mtime := time.Now().Truncate(time.Second)
	require.NoError(t, os.Chtimes(filepath.Join(root, "file"), mtime, mtime))
	meta, err := op.Stat(t.Context(), "file")
	require.NoError(t, err)
	bs, err := op.Read(t.Context(), "file", opendal.ReadWithIfUnmodifiedSince(meta.LastModified()))
	require.NoError(t, err, "read with if-unmodified-since at last modified must succeed")
	require.Equal(t, content, bs)
}
