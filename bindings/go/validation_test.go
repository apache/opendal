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
	"math"
	"net/http"
	"testing"
	"time"
	"unsafe"
)

func TestStringConversionsValidateUTF8AndNul(t *testing.T) {
	invalidUTF8 := []string{"\xff", "prefix\xfe\xffsuffix", string([]byte{0xc3, 0x28})}
	for _, s := range invalidUTF8 {
		if ptr, err := BytePtrFromString(s); err == nil || ptr != nil {
			t.Fatalf("BytePtrFromString(%q) = (%v, %v), want nil and error", s, ptr, err)
		}
	}

	if ptr, err := BytePtrFromString("a\x00b"); err == nil || ptr != nil {
		t.Fatalf("BytePtrFromString(nul) = (%v, %v), want nil and error", ptr, err)
	}

	valid := []string{"", "hello.txt", "dir/世界.txt"}
	for _, s := range valid {
		ptr, err := BytePtrFromString(s)
		if err != nil || ptr == nil {
			t.Fatalf("BytePtrFromString(%q) = (%v, %v), want non-nil and nil error", s, ptr, err)
		}
		if got, want := string(unsafe.Slice(ptr, len(s)+1)), s+"\x00"; got != want {
			t.Fatalf("BytePtrFromString(%q) bytes = %q, want %q", s, got, want)
		}
		if got := BytePtrToString(ptr); got != s {
			t.Fatalf("BytePtrToString(BytePtrFromString(%q)) = %q", s, got)
		}
	}

	// Verify FFI wrappers reject invalid UTF-8 before invoking native functions.
	readCalled := false
	readFn := (&bindings{cOperatorRead: func(*opendalOperator, *byte, *opendalReadOptions, *opendalCancelToken, *opendalBytes) *opendalError {
		readCalled = true
		return nil
	}}).operatorRead
	if _, err := readFn(newTestOperatorHandle(), "\xff", nil, nil); err == nil {
		t.Fatal("ffiOperatorRead with invalid UTF-8 succeeded, want error")
	}
	if readCalled {
		t.Fatal("ffiOperatorRead invoked native symbol for invalid UTF-8 path")
	}

	deleteManyCalled := false
	deleteManyFn := (&bindings{cDeleterDeleteMany: func(*opendalDeleter, **byte, uint, *opendalCancelToken) *opendalError {
		deleteManyCalled = true
		return nil
	}}).deleterDeleteMany
	if err := deleteManyFn(newTestDeleterHandle(), []string{"ok.txt", "\xff"}, nil); err == nil {
		t.Fatal("ffiDeleterDeleteMany with invalid UTF-8 succeeded, want error")
	}
	if deleteManyCalled {
		t.Fatal("ffiDeleterDeleteMany invoked native symbol for invalid UTF-8 path")
	}
}

func TestListWithStartAfterPropagatesInvalidStringError(t *testing.T) {
	for _, tc := range []struct {
		name       string
		startAfter string
	}{
		{"nul", "a\x00b"},
		{"invalid_utf8", "\xff"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cOpts := &opendalListOptions{}
			freed := 0
			listCalled := false
			setStartAfterCalled := false

			ffi := &bindings{}
			ffi.cListOptionsNew = func() *opendalListOptions { return cOpts }
			ffi.cListOptionsFree = func(opts *opendalListOptions) {
				if opts != cOpts {
					t.Fatalf("freed list options = %p, want %p", opts, cOpts)
				}
				freed++
			}
			ffi.cListOptionsSetRecursive = func(*opendalListOptions, bool) {}
			ffi.cListOptionsSetVersions = func(*opendalListOptions, bool) {}
			ffi.cListOptionsSetDeleted = func(*opendalListOptions, bool) {}
			ffi.cListOptionsSetStartAfter = func(*opendalListOptions, *byte) {
				setStartAfterCalled = true
			}
			ffi.cOperatorListWith = func(*opendalOperator, *byte, *opendalListOptions, *opendalCancelToken, **opendalLister) *opendalError {
				listCalled = true
				return nil
			}

			op := &Operator{ffi: ffi, inner: newTestOperatorHandle()}
			lister, err := op.List(context.Background(), "dir/", ListWithStartAfter(tc.startAfter))
			if err == nil || lister != nil {
				t.Fatalf("List(ListWithStartAfter(%q)) = (%v, %v), want nil and error", tc.startAfter, lister, err)
			}
			if setStartAfterCalled {
				t.Fatal("opendal_list_options_set_start_after was called for invalid string")
			}
			if listCalled {
				t.Fatal("opendal_operator_list_with_cancel was called after startAfter validation failed")
			}
			if freed != 1 {
				t.Fatalf("list options freed %d times, want 1", freed)
			}
		})
	}
}

func TestPresignExpireValidation(t *testing.T) {
	// Empty FFI context: any invalid expire that crosses into FFI panics.
	op := &Operator{ffi: &bindings{}, inner: newTestOperatorHandle()}
	bg := context.Background()

	invalidExpires := []time.Duration{
		-time.Hour,
		-time.Second,
		-time.Nanosecond,
		time.Nanosecond,
		500 * time.Millisecond,
		time.Second - time.Nanosecond,
	}
	for _, expire := range invalidExpires {
		for name, call := range map[string]func() (*http.Request, error){
			"PresignRead":   func() (*http.Request, error) { return op.PresignRead(bg, "file.txt", expire) },
			"PresignWrite":  func() (*http.Request, error) { return op.PresignWrite(bg, "file.txt", expire) },
			"PresignDelete": func() (*http.Request, error) { return op.PresignDelete(bg, "file.txt", expire) },
			"PresignStat":   func() (*http.Request, error) { return op.PresignStat(bg, "file.txt", expire) },
		} {
			if req, err := call(); err == nil || req != nil {
				t.Fatalf("%s(%v) = (%v, %v), want nil and error", name, expire, req, err)
			}
		}
	}

	validCases := []struct {
		expire time.Duration
		want   uint64
	}{
		{0, 0},
		{time.Second, 1},
		{1500 * time.Millisecond, 1},
		{time.Hour, 3600},
	}
	for _, tc := range validCases {
		ffi, reqInner, _ := presignTestBindings(t, "GET", "https://example.com/valid")
		opInner := newTestOperatorHandle()
		notCalled := uint64(math.MaxUint64)
		gotRead, gotWrite, gotDelete, gotStat := notCalled, notCalled, notCalled, notCalled
		ffi.cOperatorPresignRead = func(_ *opendalOperator, _ *byte, expire uint64, _ *opendalReadOptions, _ *opendalCancelToken, out **opendalPresignedRequest) *opendalError {
			gotRead = expire
			*out = reqInner
			return nil
		}
		ffi.cOperatorPresignWrite = func(_ *opendalOperator, _ *byte, expire uint64, _ *opendalWriteOptions, _ *opendalCancelToken, out **opendalPresignedRequest) *opendalError {
			gotWrite = expire
			*out = reqInner
			return nil
		}
		ffi.cOperatorPresignDelete = func(_ *opendalOperator, _ *byte, expire uint64, _ *opendalDeleteOptions, _ *opendalCancelToken, out **opendalPresignedRequest) *opendalError {
			gotDelete = expire
			*out = reqInner
			return nil
		}
		ffi.cOperatorPresignStat = func(_ *opendalOperator, _ *byte, expire uint64, _ *opendalStatOptions, _ *opendalCancelToken, out **opendalPresignedRequest) *opendalError {
			gotStat = expire
			*out = reqInner
			return nil
		}
		validOp := &Operator{ffi: ffi, inner: opInner}

		if _, err := validOp.PresignRead(bg, "file.txt", tc.expire); err != nil {
			t.Fatalf("PresignRead(%v): %v", tc.expire, err)
		}
		if _, err := validOp.PresignWrite(bg, "file.txt", tc.expire); err != nil {
			t.Fatalf("PresignWrite(%v): %v", tc.expire, err)
		}
		if _, err := validOp.PresignDelete(bg, "file.txt", tc.expire); err != nil {
			t.Fatalf("PresignDelete(%v): %v", tc.expire, err)
		}
		if _, err := validOp.PresignStat(bg, "file.txt", tc.expire); err != nil {
			t.Fatalf("PresignStat(%v): %v", tc.expire, err)
		}
		if gotRead != tc.want || gotWrite != tc.want || gotDelete != tc.want || gotStat != tc.want {
			t.Fatalf("expire=%v passed seconds (%d, %d, %d, %d), want all %d", tc.expire, gotRead, gotWrite, gotDelete, gotStat, tc.want)
		}
	}
}

func TestRetryFactorValidation(t *testing.T) {
	invalid := []float64{
		math.NaN(),
		math.Inf(1),
		math.Inf(-1),
		0,
		0.5,
		-2,
		math.Nextafter(math.MaxFloat32, math.Inf(1)),
		1e39,
		math.MaxFloat64,
	}
	for _, factor := range invalid {
		cfg := &operatorConfig{}
		if err := WithRetry(RetryFactor(factor)).apply(cfg); err == nil {
			t.Fatalf("WithRetry(RetryFactor(%v)) succeeded, want error", factor)
		}
	}

	valid := []float64{1, 2.5, math.MaxFloat32}
	for _, factor := range valid {
		cfg := &operatorConfig{}
		if err := WithRetry(RetryFactor(factor)).apply(cfg); err != nil {
			t.Fatalf("WithRetry(RetryFactor(%v)) failed: %v", factor, err)
		}
		if len(cfg.layers) != 1 {
			t.Fatalf("expected 1 retry layer, got %d", len(cfg.layers))
		}
		rl := cfg.layers[0].(retryLayer)
		if math.IsInf(float64(rl.factor), 0) || math.IsNaN(float64(rl.factor)) {
			t.Fatalf("RetryFactor(%v) produced non-finite float32 %v", factor, rl.factor)
		}
		if rl.factor != float32(factor) {
			t.Fatalf("RetryFactor(%v) = %v, want %v", factor, rl.factor, float32(factor))
		}
	}
}

func TestRetryOptionsValidation(t *testing.T) {
	invalid := []struct {
		name string
		opt  OperatorOption
	}{
		{"zero max times", WithRetry(RetryMaxTimes(0))},
		{"negative max times", WithRetry(RetryMaxTimes(-1))},
		{"zero min delay", WithRetry(RetryMinDelay(0))},
		{"negative min delay", WithRetry(RetryMinDelay(-time.Second))},
		{"zero max delay", WithRetry(RetryMaxDelay(0))},
		{"negative max delay", WithRetry(RetryMaxDelay(-time.Second))},
		{"max delay below min delay", WithRetry(RetryMinDelay(2*time.Second), RetryMaxDelay(time.Second))},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &operatorConfig{}
			if err := tc.opt.apply(cfg); err == nil {
				t.Fatalf("%s succeeded, want error", tc.name)
			}
		})
	}

	cfg := &operatorConfig{}
	if err := WithRetry(nil, RetryMaxTimes(5), RetryJitter(), RetryMinDelay(100*time.Millisecond), RetryMaxDelay(5*time.Second)).apply(cfg); err != nil {
		t.Fatalf("valid WithRetry failed: %v", err)
	}
	if len(cfg.layers) != 1 {
		t.Fatalf("expected 1 retry layer, got %d", len(cfg.layers))
	}
	rl := cfg.layers[0].(retryLayer)
	if !rl.jitter || rl.maxTimes != 5 || rl.minDelay != 100*time.Millisecond || rl.maxDelay != 5*time.Second {
		t.Fatalf("unexpected retryLayer config: %+v", rl)
	}
}

func TestTimeoutValidation(t *testing.T) {
	invalid := []struct {
		name      string
		timeout   time.Duration
		ioTimeout time.Duration
	}{
		{"zero timeout", 0, time.Second},
		{"negative timeout", -time.Second, time.Second},
		{"zero ioTimeout", time.Second, 0},
		{"negative ioTimeout", time.Second, -time.Second},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &operatorConfig{}
			if err := WithTimeout(tc.timeout, tc.ioTimeout).apply(cfg); err == nil {
				t.Fatalf("WithTimeout(%v, %v) succeeded, want error", tc.timeout, tc.ioTimeout)
			}
		})
	}

	cfg := &operatorConfig{}
	if err := WithTimeout(2*time.Second, 3*time.Second).apply(cfg); err != nil {
		t.Fatalf("valid WithTimeout failed: %v", err)
	}
	if len(cfg.layers) != 1 {
		t.Fatalf("expected 1 timeout layer, got %d", len(cfg.layers))
	}
	tl := cfg.layers[0].(timeoutLayer)
	if tl.timeout != 2*time.Second || tl.ioTimeout != 3*time.Second {
		t.Fatalf("unexpected timeoutLayer config: %+v", tl)
	}
}

func TestNewMetadataLastModifiedAlwaysUTC(t *testing.T) {
	origLocal := time.Local
	time.Local = time.FixedZone("CST", 8*3600)
	defer func() { time.Local = origLocal }()

	metadataInner := newTestMetadataHandle()
	ffi := &bindings{}
	ffi.cMetaCacheControl = func(*opendalMetadata) *byte { return nil }
	ffi.cMetaContentDisposition = func(*opendalMetadata) *byte { return nil }
	ffi.cMetaContentEncoding = func(*opendalMetadata) *byte { return nil }
	ffi.cMetaContentLanguage = func(*opendalMetadata) *byte { return nil }
	ffi.cMetaContentLength = func(*opendalMetadata) uint64 { return 0 }
	ffi.cMetaContentMD5 = func(*opendalMetadata) *byte { return nil }
	ffi.cMetaContentType = func(*opendalMetadata) *byte { return nil }
	ffi.cMetaETag = func(*opendalMetadata) *byte { return nil }
	ffi.cMetaIsCurrent = func(*opendalMetadata) uint8 { return 2 }
	ffi.cMetaIsDeleted = func(*opendalMetadata) bool { return false }
	ffi.cMetaIsFile = func(*opendalMetadata) bool { return true }
	ffi.cMetaIsDir = func(*opendalMetadata) bool { return false }
	ffi.cMetaLastModified = func(*opendalMetadata) int64 { return 1700000000123 }
	ffi.cMetaMode = func(*opendalMetadata) uint8 { return uint8(EntryModeFile) }
	ffi.cMetaVersion = func(*opendalMetadata) *byte { return nil }
	ffi.cMetaChecksum = func(*opendalMetadata, *opendalBytes) *byte { return nil }
	ffi.cMetaUserMetadata = func(*opendalMetadata) *opendalMetadataUserMetadata { return nil }
	ffi.cMetadataFree = func(*opendalMetadata) {}

	meta := newMetadata(ffi, metadataInner)
	if meta.LastModified().UnixMilli() != 1700000000123 {
		t.Fatalf("LastModified().UnixMilli() = %d, want 1700000000123", meta.LastModified().UnixMilli())
	}
	if meta.LastModified().Location() != time.UTC {
		t.Fatalf("LastModified().Location() = %v, want UTC", meta.LastModified().Location())
	}
}

func TestListerNextClearsStaleErrorOnSuccess(t *testing.T) {
	entryHandle := (*opendalEntry)(unsafe.Pointer(new(byte)))

	ffi := &bindings{}
	ffi.cListerNext = func(_ *opendalLister, _ *opendalCancelToken, out **opendalEntry) *opendalError {
		*out = entryHandle
		return nil
	}
	ffi.cEntryName = func(*opendalEntry) *byte { return mustBytePtrFromString(t, "a.txt") }
	ffi.cEntryPath = func(*opendalEntry) *byte { return mustBytePtrFromString(t, "dir/a.txt") }
	ffi.cEntryMetadata = func(*opendalEntry) *opendalMetadata { return nil }
	ffi.cEntryFree = func(*opendalEntry) {}
	ffi.cStringFree = func(*byte) {}

	lister := &Lister{inner: newTestListerHandle(), ffi: ffi}

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if lister.Next(canceledCtx) {
		t.Fatal("Next(canceledCtx) = true, want false")
	}
	var opErr *Error
	if !errors.As(lister.Error(), &opErr) || opErr.Code() != CodeCancelled {
		t.Fatalf("Error() after canceled Next = %v, want CodeCancelled", lister.Error())
	}

	if !lister.Next(context.Background()) {
		t.Fatalf("Next(bg) = false (err=%v), want true", lister.Error())
	}
	if lister.Error() != nil {
		t.Fatalf("Error() after successful Next = %v, want nil", lister.Error())
	}
	if lister.Entry() == nil || lister.Entry().Path() != "dir/a.txt" {
		t.Fatalf("Entry() = %v, want dir/a.txt", lister.Entry())
	}
}

func TestCopyWithSourceContentLengthHintZero(t *testing.T) {
	run := func(opts ...WithCopyFn) (called bool, got uint64) {
		cOpts := &opendalCopyOptions{}
		ffi := &bindings{}
		ffi.cCopyOptionsNew = func() *opendalCopyOptions { return cOpts }
		ffi.cCopyOptionsFree = func(*opendalCopyOptions) {}
		ffi.cCopyOptionsSetIfNotExists = func(*opendalCopyOptions, bool) {}
		ffi.cCopyOptionsSetIfMatch = func(*opendalCopyOptions, *byte) {}
		ffi.cCopyOptionsSetSourceVersion = func(*opendalCopyOptions, *byte) {}
		ffi.cCopyOptionsSetReplaceMetadata = func(*opendalCopyOptions, bool) {}
		ffi.cCopyOptionsSetSourceContentLengthHint = func(opts *opendalCopyOptions, hint uint64) {
			if opts != cOpts {
				t.Fatalf("copy options = %p, want %p", opts, cOpts)
			}
			called = true
			got = hint
		}

		parsed := parseCopyOptions(opts...)
		built, err := newOpendalCopyOptions(ffi, parsed)
		if err != nil {
			t.Fatalf("newOpendalCopyOptions failed: %v", err)
		}
		ffi.cCopyOptionsFree(built)
		return called, got
	}

	if called, _ := run(); called {
		t.Fatal("sourceContentLengthHint setter called when option was omitted")
	}
	if called, got := run(CopyWithSourceContentLengthHint(0)); !called || got != 0 {
		t.Fatalf("CopyWithSourceContentLengthHint(0): called=%v got=%d, want true, 0", called, got)
	}
	if called, got := run(CopyWithSourceContentLengthHint(42)); !called || got != 42 {
		t.Fatalf("CopyWithSourceContentLengthHint(42): called=%v got=%d, want true, 42", called, got)
	}
}

func TestFunctionalOptionsIgnoreNil(t *testing.T) {
	statOpts := parseStatOptions(nil, StatWithVersion("v1"), nil)
	if statOpts.version == nil || *statOpts.version != "v1" {
		t.Fatal("parseStatOptions did not keep version v1 with nil options")
	}

	deleteOpts := parseDeleteOptions(nil, DeleteWithRecursive(true), nil)
	if !deleteOpts.recursive {
		t.Fatal("parseDeleteOptions recursive = false, want true")
	}

	copyOpts := parseCopyOptions(nil, CopyWithIfNotExists(true), nil)
	if !copyOpts.ifNotExists {
		t.Fatal("parseCopyOptions ifNotExists = false, want true")
	}

	writeOpts := parseWriteOptions(nil, WriteWithContentType("text/plain"), nil)
	if writeOpts.contentType == nil || *writeOpts.contentType != "text/plain" {
		t.Fatal("parseWriteOptions did not keep content type text/plain with nil options")
	}

	readOpts := parseReadOptions(nil, ReadWithVersion("v2"), nil)
	if readOpts.version == nil || *readOpts.version != "v2" {
		t.Fatal("parseReadOptions did not keep version v2 with nil options")
	}

	readerOpts := parseReaderOptions(nil, ReaderWithVersion("v3"), nil)
	if readerOpts.version == nil || *readerOpts.version != "v3" {
		t.Fatal("parseReaderOptions did not keep version v3 with nil options")
	}

	// Operator.List applies functional options inline rather than via a parse* helper.
	cOpts := &opendalListOptions{}
	var gotRecursive bool
	ffi := &bindings{}
	ffi.cListOptionsNew = func() *opendalListOptions { return cOpts }
	ffi.cListOptionsFree = func(*opendalListOptions) {}
	ffi.cListOptionsSetRecursive = func(_ *opendalListOptions, recursive bool) {
		gotRecursive = recursive
	}
	ffi.cListOptionsSetVersions = func(*opendalListOptions, bool) {}
	ffi.cListOptionsSetDeleted = func(*opendalListOptions, bool) {}
	ffi.cOperatorListWith = func(*opendalOperator, *byte, *opendalListOptions, *opendalCancelToken, **opendalLister) *opendalError {
		return nil
	}
	ffi.cListerFree = func(*opendalLister) {}

	op := &Operator{ffi: ffi, inner: newTestOperatorHandle()}
	lister, err := op.List(context.Background(), "dir/", nil, ListWithRecursive(true), nil)
	if err != nil {
		t.Fatalf("List with nil options failed: %v", err)
	}
	_ = lister.Close()
	if !gotRecursive {
		t.Fatal("List with nil options dropped ListWithRecursive(true)")
	}
}
