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
	"errors"
	"testing"
	"time"
)

func TestParseErrorNil(t *testing.T) {
	ffi := &bindings{
		cErrorFree: func(*opendalError) {
			t.Fatal("cErrorFree must not be called for nil error")
		},
	}

	if err := parseError(ffi, nil); err != nil {
		t.Fatalf("parseError(nil) = %v, want nil", err)
	}
}

func TestParseErrorCopiesMessageAndFreesNativeError(t *testing.T) {
	msg := []byte("object not found")
	nativeErr := &opendalError{
		code:    int32(CodeNotFound),
		message: *toOpendalBytes(msg),
	}

	freed := 0
	ffi := &bindings{
		cErrorFree: func(err *opendalError) {
			if err != nativeErr {
				t.Fatalf("freed unexpected error pointer: %p", err)
			}
			clear(msg)
			freed++
		},
	}

	err := parseError(ffi, nativeErr)
	if freed != 1 {
		t.Fatalf("cErrorFree called %d times, want 1", freed)
	}

	var opErr *Error
	if !errors.As(err, &opErr) {
		t.Fatalf("parseError returned %T, want *Error", err)
	}
	if opErr.Code() != CodeNotFound {
		t.Fatalf("Code() = %v, want %v", opErr.Code(), CodeNotFound)
	}
	if opErr.Message() != "object not found" {
		t.Fatalf("Message() = %q, want %q", opErr.Message(), "object not found")
	}
	if opErr.Error() != "3 object not found" {
		t.Fatalf("Error() = %q, want %q", opErr.Error(), "3 object not found")
	}
	if opErr.Unwrap() != nil {
		t.Fatalf("Unwrap() = %v, want nil", opErr.Unwrap())
	}
}

func TestWrapCanceledError(t *testing.T) {
	if err := wrapCanceledError(context.Background(), nil); err != nil {
		t.Fatalf("wrapCanceledError(nil) = %v, want nil", err)
	}

	notFound := &Error{code: CodeNotFound, message: "missing"}
	if got := wrapCanceledError(context.Background(), notFound); got != notFound {
		t.Fatalf("wrapCanceledError(non-cancelled) = %v, want %v", got, notFound)
	}

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	wrapped := wrapCanceledError(canceledCtx, &Error{code: CodeCancelled, message: "canceled"})
	if !errors.Is(wrapped, context.Canceled) {
		t.Fatalf("wrapped canceled error %v does not match context.Canceled", wrapped)
	}

	expiredCtx, stop := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer stop()
	wrapped = wrapCanceledError(expiredCtx, &Error{code: CodeCancelled, message: "deadline"})
	if !errors.Is(wrapped, context.DeadlineExceeded) {
		t.Fatalf("wrapped deadline error %v does not match context.DeadlineExceeded", wrapped)
	}

	activeCtx, activeCancel := context.WithCancel(context.Background())
	defer activeCancel()
	fallback := wrapCanceledError(activeCtx, &Error{code: CodeCancelled, message: "fallback"})
	if !errors.Is(fallback, context.Canceled) {
		t.Fatalf("wrapped active-ctx error %v does not match context.Canceled", fallback)
	}
}
