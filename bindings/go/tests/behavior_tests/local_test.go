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
	"testing"

	opendal "github.com/apache/opendal/bindings/go"
	"github.com/stretchr/testify/require"
)

func TestBehaviorMemoryHeaders(t *testing.T) {
	op, err := opendal.NewOperator("memory", nil)
	require.NoError(t, err)
	defer op.Close()
	for _, header := range []struct {
		value   string
		options *opendal.WriteOptions
		get     func(*opendal.Metadata) (string, bool)
	}{
		{"max-age=60", &opendal.WriteOptions{CacheControl: new("max-age=60")}, (*opendal.Metadata).CacheControl},
		{"text/plain", &opendal.WriteOptions{ContentType: new("text/plain")}, (*opendal.Metadata).ContentType},
		{"attachment; filename=hello.txt", &opendal.WriteOptions{ContentDisposition: new("attachment; filename=hello.txt")}, (*opendal.Metadata).ContentDisposition},
		{"identity", &opendal.WriteOptions{ContentEncoding: new("identity")}, (*opendal.Metadata).ContentEncoding},
		{"fr-CA", &opendal.WriteOptions{ContentLanguage: new("fr-CA")}, (*opendal.Metadata).ContentLanguage},
	} {
		_, err := op.WriteWith(t.Context(), "file.bin", []byte("hello"), header.options)
		require.NoError(t, err)
		meta, err := op.Stat(t.Context(), "file.bin")
		require.NoError(t, err)
		value, present := header.get(meta)
		require.True(t, present, "memory must persist the header")
		require.Equal(t, header.value, value)
	}
}
