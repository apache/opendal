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
	"time"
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

func TestCopierAndPresignRejectNulBytes(t *testing.T) {
	ffi := &bindings{
		cOperatorCopy: func(*opendalOperator, *byte, *byte, *opendalCopyOptions, *opendalCancelToken) *opendalError {
			t.Fatal("cOperatorCopy must not be called for NUL src or dest")
			return nil
		},
		cOperatorCopier: func(*opendalOperator, *byte, *byte, *opendalCopyOptions, *opendalCancelToken, **opendalCopier) *opendalError {
			t.Fatal("cOperatorCopier must not be called for NUL src or dest")
			return nil
		},
		cOperatorPresignRead: func(*opendalOperator, *byte, uint64, *opendalReadOptions, *opendalCancelToken, **opendalPresignedRequest) *opendalError {
			t.Fatal("cOperatorPresignRead must not be called for NUL path")
			return nil
		},
		cOperatorPresignWrite: func(*opendalOperator, *byte, uint64, *opendalWriteOptions, *opendalCancelToken, **opendalPresignedRequest) *opendalError {
			t.Fatal("cOperatorPresignWrite must not be called for NUL path")
			return nil
		},
		cOperatorPresignDelete: func(*opendalOperator, *byte, uint64, *opendalDeleteOptions, *opendalCancelToken, **opendalPresignedRequest) *opendalError {
			t.Fatal("cOperatorPresignDelete must not be called for NUL path")
			return nil
		},
		cOperatorPresignStat: func(*opendalOperator, *byte, uint64, *opendalStatOptions, *opendalCancelToken, **opendalPresignedRequest) *opendalError {
			t.Fatal("cOperatorPresignStat must not be called for NUL path")
			return nil
		},
	}

	op := &Operator{inner: newTestOperatorHandle(), ffi: ffi}
	ctx := context.Background()
	if err := op.Copy(ctx, "bad\x00src", "dest"); err == nil {
		t.Fatal("Copy with NUL src succeeded, want error")
	}
	if err := op.Copy(ctx, "src", "bad\x00dest"); err == nil {
		t.Fatal("Copy with NUL dest succeeded, want error")
	}
	if _, err := op.Copier(ctx, "bad\x00src", "dest"); err == nil {
		t.Fatal("Copier with NUL src succeeded, want error")
	}
	if _, err := op.Copier(ctx, "src", "bad\x00dest"); err == nil {
		t.Fatal("Copier with NUL dest succeeded, want error")
	}
	if _, err := op.PresignRead(ctx, "bad\x00path", time.Second); err == nil {
		t.Fatal("PresignRead with NUL path succeeded, want error")
	}
	if _, err := op.PresignWrite(ctx, "bad\x00path", time.Second); err == nil {
		t.Fatal("PresignWrite with NUL path succeeded, want error")
	}
	if _, err := op.PresignDelete(ctx, "bad\x00path", time.Second); err == nil {
		t.Fatal("PresignDelete with NUL path succeeded, want error")
	}
	if _, err := op.PresignStat(ctx, "bad\x00path", time.Second); err == nil {
		t.Fatal("PresignStat with NUL path succeeded, want error")
	}
}
