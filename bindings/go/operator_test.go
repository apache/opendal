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
	"testing"
)

func TestOperatorFFIRejectsNulBytes(t *testing.T) {
	ffi := &bindings{
		cOperatorNewWithLayers: func(*byte, *operatorOptions, *operatorLayers, **opendalOperator) *opendalError {
			t.Fatal("cOperatorNewWithLayers must not be called for NUL scheme")
			return nil
		},
		cOperatorOptionsSet: func(*operatorOptions, *byte, *byte) {
			t.Fatal("cOperatorOptionsSet must not be called for NUL key or value")
		},
		cOperatorRename: func(*opendalOperator, *byte, *byte, *opendalRenameOptions, *opendalCancelToken) *opendalError {
			t.Fatal("cOperatorRename must not be called for NUL src or dest")
			return nil
		},
		cOperatorDelete: func(*opendalOperator, *byte, *opendalDeleteOptions, *opendalCancelToken) *opendalError {
			t.Fatal("cOperatorDelete must not be called for NUL path")
			return nil
		},
		cOperatorRestore: func(*opendalOperator, *byte, *opendalRestoreOptions, *opendalCancelToken) *opendalError {
			t.Fatal("cOperatorRestore must not be called for NUL path")
			return nil
		},
	}

	if _, err := ffi.operatorNewWithLayers("mem\x00ory", nil, nil); err == nil {
		t.Fatal("operatorNewWithLayers with NUL scheme succeeded, want error")
	}
	if err := ffi.operatorOptionsSet(nil, "bad\x00key", "val"); err == nil {
		t.Fatal("operatorOptionsSet with NUL key succeeded, want error")
	}
	if err := ffi.operatorOptionsSet(nil, "key", "bad\x00val"); err == nil {
		t.Fatal("operatorOptionsSet with NUL value succeeded, want error")
	}

	op := &Operator{inner: newTestOperatorHandle(), ffi: ffi}
	ctx := context.Background()
	if err := op.Rename(ctx, "bad\x00src", "dest"); err == nil {
		t.Fatal("Rename with NUL src succeeded, want error")
	}
	if err := op.Rename(ctx, "src", "bad\x00dest"); err == nil {
		t.Fatal("Rename with NUL dest succeeded, want error")
	}
	if err := op.Delete(ctx, "bad\x00path"); err == nil {
		t.Fatal("Delete with NUL path succeeded, want error")
	}
	if err := op.Restore(ctx, "bad\x00path"); err == nil {
		t.Fatal("Restore with NUL path succeeded, want error")
	}
}
