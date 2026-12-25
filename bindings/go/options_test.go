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
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"
	"unsafe"
)

// The public list options.
// The generator must keep each of them with this exact signature.
var (
	_ func(*listOptions)                 = WithListFn(nil)
	_ func(recursive bool) WithListFn    = ListWithRecursive
	_ func(limit uint) WithListFn        = ListWithLimit
	_ func(startAfter string) WithListFn = ListWithStartAfter
	_ func(versions bool) WithListFn     = ListWithVersions
	_ func(deleted bool) WithListFn      = ListWithDeleted
	_ func(glob string) WithListFn       = ListWithGlob
)

// The generator must keep these stat option signatures.
var (
	_ func(*statOptions)                         = WithStatFn(nil)
	_ func(version string) WithStatFn            = StatWithVersion
	_ func(ifMatch string) WithStatFn            = StatWithIfMatch
	_ func(ifNoneMatch string) WithStatFn        = StatWithIfNoneMatch
	_ func(ifVersionMatch string) WithStatFn     = StatWithIfVersionMatch
	_ func(ifVersionNotMatch string) WithStatFn  = StatWithIfVersionNotMatch
	_ func(t time.Time) WithStatFn               = StatWithIfModifiedSince
	_ func(t time.Time) WithStatFn               = StatWithIfUnmodifiedSince
	_ func(contentType string) WithStatFn        = StatWithOverrideContentType
	_ func(cacheControl string) WithStatFn       = StatWithOverrideCacheControl
	_ func(contentDisposition string) WithStatFn = StatWithOverrideContentDisposition
	_ func(checksum bool) WithStatFn             = StatWithChecksum
)

// The delete options released before options.go was generated from core.
// The generator must keep each of them with this exact signature.
var (
	_ func(*deleteOptions)                        = WithDeleteFn(nil)
	_ func(ifMatch string) WithDeleteFn           = DeleteWithIfMatch
	_ func(ifNoneMatch string) WithDeleteFn       = DeleteWithIfNoneMatch
	_ func(metadata *Metadata) WithDeleteFn       = DeleteWithIfNotChanged
	_ func(ifVersionMatch string) WithDeleteFn    = DeleteWithIfVersionMatch
	_ func(ifVersionNotMatch string) WithDeleteFn = DeleteWithIfVersionNotMatch
	_ func(version string) WithDeleteFn           = DeleteWithVersion
	_ func(recursive bool) WithDeleteFn           = DeleteWithRecursive
)

var (
	_ func(*deleterOptions)                                        = WithDeleterFn(nil)
	_ func(uint) WithDeleterFn                                     = DeleterWithConcurrent
	_ func(*Operator, context.Context) (*Deleter, error)           = (*Operator).Deleter
	_ func(*Operator, context.Context, func(*Deleter) error) error = (*Operator).WithDeleter
)

// The read options released before options.go was generated from core.
// The generator must keep each of them with this exact signature.
var (
	_ func(*readOptions)                         = WithReadFn(nil)
	_ func(limit uint64) WithReadFn              = ReadWithLimit
	_ func(offset, length uint64) WithReadFn     = ReadWithRange
	_ func(offset uint64) WithReadFn             = ReadWithRangeFrom
	_ func(length uint64) WithReadFn             = ReadWithRangeSuffix
	_ func(version string) WithReadFn            = ReadWithVersion
	_ func(ifMatch string) WithReadFn            = ReadWithIfMatch
	_ func(ifNoneMatch string) WithReadFn        = ReadWithIfNoneMatch
	_ func(ifVersionMatch string) WithReadFn     = ReadWithIfVersionMatch
	_ func(ifVersionNotMatch string) WithReadFn  = ReadWithIfVersionNotMatch
	_ func(t time.Time) WithReadFn               = ReadWithIfModifiedSince
	_ func(t time.Time) WithReadFn               = ReadWithIfUnmodifiedSince
	_ func(concurrent uint) WithReadFn           = ReadWithConcurrent
	_ func(chunk uint) WithReadFn                = ReadWithChunk
	_ func(gap uint) WithReadFn                  = ReadWithGap
	_ func(length uint64) WithReadFn             = ReadWithContentLengthHint
	_ func(contentType string) WithReadFn        = ReadWithOverrideContentType
	_ func(cacheControl string) WithReadFn       = ReadWithOverrideCacheControl
	_ func(contentDisposition string) WithReadFn = ReadWithOverrideContentDisposition
)

// The reader options released before options.go was generated from core.
// The generator must keep each of them with this exact signature.
var (
	_ func(*readerOptions)                        = WithReaderFn(nil)
	_ func(version string) WithReaderFn           = ReaderWithVersion
	_ func(ifMatch string) WithReaderFn           = ReaderWithIfMatch
	_ func(ifNoneMatch string) WithReaderFn       = ReaderWithIfNoneMatch
	_ func(ifVersionMatch string) WithReaderFn    = ReaderWithIfVersionMatch
	_ func(ifVersionNotMatch string) WithReaderFn = ReaderWithIfVersionNotMatch
	_ func(t time.Time) WithReaderFn              = ReaderWithIfModifiedSince
	_ func(t time.Time) WithReaderFn              = ReaderWithIfUnmodifiedSince
	_ func(length uint64) WithReaderFn            = ReaderWithContentLengthHint
	_ func(concurrent uint) WithReaderFn          = ReaderWithConcurrent
	_ func(chunk uint) WithReaderFn               = ReaderWithChunk
	_ func(gap uint) WithReaderFn                 = ReaderWithGap
	_ func(prefetch uint) WithReaderFn            = ReaderWithPrefetch
)

// The public write options.
// The generator must keep each of them with this exact signature.
var (
	_ func(*writeOptions)                              = WithWriteFn(nil)
	_ func(append bool) WithWriteFn                    = WriteWithAppend
	_ func(cacheControl string) WithWriteFn            = WriteWithCacheControl
	_ func(contentType string) WithWriteFn             = WriteWithContentType
	_ func(contentDisposition string) WithWriteFn      = WriteWithContentDisposition
	_ func(contentEncoding string) WithWriteFn         = WriteWithContentEncoding
	_ func(contentLanguage string) WithWriteFn         = WriteWithContentLanguage
	_ func(userMetadata map[string]string) WithWriteFn = WriteWithUserMetadata
	_ func(expires time.Duration) WithWriteFn          = WriteWithExpires
	_ func(ifMatch string) WithWriteFn                 = WriteWithIfMatch
	_ func(ifNoneMatch string) WithWriteFn             = WriteWithIfNoneMatch
	_ func(metadata *Metadata) WithWriteFn             = WriteWithIfNotChanged
	_ func(ifVersionMatch string) WithWriteFn          = WriteWithIfVersionMatch
	_ func(ifVersionNotMatch string) WithWriteFn       = WriteWithIfVersionNotMatch
	_ func(ifNotExists bool) WithWriteFn               = WriteWithIfNotExists
	_ func(concurrent uint) WithWriteFn                = WriteWithConcurrent
	_ func(chunk uint) WithWriteFn                     = WriteWithChunk
)

// The copy options released before options.go was generated from core.
// The generator must keep each of them with this exact signature.
var (
	_ func(*copyOptions)                              = WithCopyFn(nil)
	_ func(userMetadata map[string]string) WithCopyFn = CopyWithUserMetadata
	_ func(ifNotExists bool) WithCopyFn               = CopyWithIfNotExists
	_ func(ifNoneMatch string) WithCopyFn             = CopyWithIfNoneMatch
	_ func(ifVersionMatch string) WithCopyFn          = CopyWithIfVersionMatch
	_ func(metadata *Metadata) WithCopyFn             = CopyWithIfNotChanged
	_ func(ifVersionNotMatch string) WithCopyFn       = CopyWithIfVersionNotMatch
	_ func(contentType string) WithCopyFn             = CopyWithContentType
	_ func(contentLanguage string) WithCopyFn         = CopyWithContentLanguage
	_ func(ifMatch string) WithCopyFn                 = CopyWithIfMatch
	_ func(sourceVersion string) WithCopyFn           = CopyWithSourceVersion
	_ func(length uint64) WithCopyFn                  = CopyWithSourceContentLengthHint
	_ func(concurrent uint) WithCopyFn                = CopyWithConcurrent
	_ func(chunk uint) WithCopyFn                     = CopyWithChunk
)

var (
	_ func(*Operator, context.Context, string, string) error                  = (*Operator).Rename
	_ func(*Operator, context.Context, string, string, ...WithRenameFn) error = (*Operator).RenameWithOptions
	_ func(*renameOptions)                                                    = WithRenameFn(nil)
	_ func(bool) WithRenameFn                                                 = RenameWithIfNotExists
)

// exportedFuncs returns the sorted package-level functions whose names start
// with prefix.
func exportedFuncs(t *testing.T, prefix string) []string {
	t.Helper()
	sources, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	var funcs []string
	for _, source := range sources {
		if strings.HasSuffix(source, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), source, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, decl := range file.Decls {
			if fn, ok := decl.(*ast.FuncDecl); ok && fn.Recv == nil && strings.HasPrefix(fn.Name.Name, prefix) {
				funcs = append(funcs, fn.Name.Name)
			}
		}
	}
	sort.Strings(funcs)
	return funcs
}

// TestListOptionsExportedSet fails when the generator adds or drops a list option.
func TestListOptionsExportedSet(t *testing.T) {
	options := exportedFuncs(t, "ListWith")
	want := []string{"ListWithDeleted", "ListWithGlob", "ListWithLimit", "ListWithRecursive", "ListWithStartAfter", "ListWithVersions"}
	if !slices.Equal(options, want) {
		t.Fatalf("exported list options = %v, want %v", options, want)
	}
}

// TestStatOptionsExportedSet fails when the generator adds or drops a stat option.
func TestStatOptionsExportedSet(t *testing.T) {
	options := exportedFuncs(t, "StatWith")
	want := []string{
		"StatWithChecksum", "StatWithIfMatch", "StatWithIfModifiedSince", "StatWithIfNoneMatch",
		"StatWithIfUnmodifiedSince", "StatWithIfVersionMatch", "StatWithIfVersionNotMatch",
		"StatWithOverrideCacheControl", "StatWithOverrideContentDisposition", "StatWithOverrideContentType",
		"StatWithVersion",
	}
	if !slices.Equal(options, want) {
		t.Fatalf("exported stat options = %v, want %v", options, want)
	}
}

// TestDeleteOptionsExportedSet fails when the generator adds or drops a delete option.
func TestDeleteOptionsExportedSet(t *testing.T) {
	options := exportedFuncs(t, "DeleteWith")
	want := []string{
		"DeleteWithIfMatch", "DeleteWithIfNoneMatch", "DeleteWithIfNotChanged",
		"DeleteWithIfVersionMatch", "DeleteWithIfVersionNotMatch",
		"DeleteWithRecursive", "DeleteWithVersion",
	}
	if !slices.Equal(options, want) {
		t.Fatalf("exported delete options = %v, want %v", options, want)
	}
}

func TestDeleterOptionsExportedSet(t *testing.T) {
	options := exportedFuncs(t, "DeleterWith")
	if !slices.Equal(options, []string{"DeleterWithConcurrent"}) {
		t.Fatalf("exported deleter options = %v, want [DeleterWithConcurrent]", options)
	}
}

// TestReadOptionsExportedSet fails when the generator adds or drops a read
// option.
func TestReadOptionsExportedSet(t *testing.T) {
	options := exportedFuncs(t, "ReadWith")
	want := []string{
		"ReadWithChunk", "ReadWithConcurrent", "ReadWithContentLengthHint", "ReadWithGap",
		"ReadWithIfMatch", "ReadWithIfModifiedSince", "ReadWithIfNoneMatch", "ReadWithIfUnmodifiedSince",
		"ReadWithIfVersionMatch", "ReadWithIfVersionNotMatch", "ReadWithLimit",
		"ReadWithOverrideCacheControl", "ReadWithOverrideContentDisposition", "ReadWithOverrideContentType",
		"ReadWithRange", "ReadWithRangeFrom", "ReadWithRangeSuffix", "ReadWithVersion",
	}
	if !slices.Equal(options, want) {
		t.Fatalf("exported read options = %v, want %v", options, want)
	}
}

// TestReaderOptionsExportedSet fails when the generator adds or drops a
// reader option, such as exposing `checksum` as ReaderWithChecksum.
func TestReaderOptionsExportedSet(t *testing.T) {
	options := exportedFuncs(t, "ReaderWith")
	want := []string{
		"ReaderWithChunk", "ReaderWithConcurrent", "ReaderWithContentLengthHint", "ReaderWithGap",
		"ReaderWithIfMatch", "ReaderWithIfModifiedSince", "ReaderWithIfNoneMatch", "ReaderWithIfUnmodifiedSince",
		"ReaderWithIfVersionMatch", "ReaderWithIfVersionNotMatch",
		"ReaderWithPrefetch", "ReaderWithVersion",
	}
	if !slices.Equal(options, want) {
		t.Fatalf("exported reader options = %v, want %v", options, want)
	}
}

// TestWriteOptionsExportedSet fails when the generator adds or drops a write option.
func TestWriteOptionsExportedSet(t *testing.T) {
	options := exportedFuncs(t, "WriteWith")
	want := []string{
		"WriteWithAppend", "WriteWithCacheControl", "WriteWithChunk", "WriteWithConcurrent",
		"WriteWithContentDisposition", "WriteWithContentEncoding", "WriteWithContentLanguage", "WriteWithContentType",
		"WriteWithExpires", "WriteWithIfMatch", "WriteWithIfNoneMatch", "WriteWithIfNotChanged",
		"WriteWithIfNotExists", "WriteWithIfVersionMatch", "WriteWithIfVersionNotMatch", "WriteWithUserMetadata",
	}
	if !slices.Equal(options, want) {
		t.Fatalf("exported write options = %v, want %v", options, want)
	}
}

// TestCopyOptionsExportedSet fails when the generator adds or drops a copy option.
func TestCopyOptionsExportedSet(t *testing.T) {
	options := exportedFuncs(t, "CopyWith")
	want := []string{
		"CopyWithChunk", "CopyWithConcurrent", "CopyWithContentLanguage",
		"CopyWithContentType", "CopyWithIfMatch", "CopyWithIfNoneMatch",
		"CopyWithIfNotChanged", "CopyWithIfNotExists", "CopyWithIfVersionMatch", "CopyWithIfVersionNotMatch",
		"CopyWithReplaceMetadata", "CopyWithSourceContentLengthHint", "CopyWithSourceVersion",
		"CopyWithUserMetadata",
	}
	if !slices.Equal(options, want) {
		t.Fatalf("exported copy options = %v, want %v", options, want)
	}
}

func TestRenameOptionsExportedSet(t *testing.T) {
	options := exportedFuncs(t, "RenameWith")
	want := []string{"RenameWithIfNotExists"}
	if !slices.Equal(options, want) {
		t.Fatalf("exported rename options = %v, want %v", options, want)
	}
}

func TestRenameOptionsOnFs(t *testing.T) {
	requireLocalCLibrary(t)
	op, err := NewOperator("fs", OperatorOptions{"root": t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer op.Close()
	ctx := t.Context()
	if _, err := op.Write(ctx, "dest", []byte("original")); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		src  string
		opts []WithRenameFn
	}{
		{"omitted", nil},
		{"explicit-false", []WithRenameFn{RenameWithIfNotExists(false)}},
		{"last-wins", []WithRenameFn{RenameWithIfNotExists(true), nil, RenameWithIfNotExists(false)}},
	} {
		if _, err := op.Write(ctx, tc.src, []byte(tc.src)); err != nil {
			t.Fatal(err)
		}
		if err := op.RenameWithOptions(ctx, tc.src, "dest", tc.opts...); err != nil {
			t.Fatal(err)
		}
		if data, err := op.Read(ctx, "dest"); err != nil || string(data) != tc.src {
			t.Fatalf("Read(dest) = %q, %v, want %q", data, err, tc.src)
		}
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	err = op.RenameWithOptions(cancelled, "dest", "other", RenameWithIfNotExists(true))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("RenameWithOptions = %v, want context.Canceled", err)
	}
}

var (
	_ func(*restoreOptions)                                            = WithRestoreFn(nil)
	_ func(string) WithRestoreFn                                       = RestoreWithVersion
	_ func(bool) WithRestoreFn                                         = RestoreWithIfNotExists
	_ func(*Operator, context.Context, string, ...WithRestoreFn) error = (*Operator).Restore
)

func TestRestoreOptionsExportedSet(t *testing.T) {
	options := exportedFuncs(t, "RestoreWith")
	want := []string{"RestoreWithIfNotExists", "RestoreWithVersion"}
	if !slices.Equal(options, want) {
		t.Fatalf("exported restore options = %v, want %v", options, want)
	}
}

// Core validates the version requirement before checking service support.
func TestRestoreOptionsOnMemory(t *testing.T) {
	requireLocalCLibrary(t)
	op, err := NewOperator("memory", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer op.Close()

	for _, tc := range []struct {
		name string
		opts []WithRestoreFn
		want ErrorCode
	}{
		{"default", nil, CodeUnsupported},
		{"oversized version", []WithRestoreFn{RestoreWithVersion(strings.Repeat("x", 1<<16))}, CodeConfigInvalid},
		{"missing version", []WithRestoreFn{RestoreWithIfNotExists(true)}, CodeConfigInvalid},
		{"version", []WithRestoreFn{RestoreWithVersion("v1"), RestoreWithIfNotExists(true)}, CodeUnsupported},
		{"explicit empty version", []WithRestoreFn{RestoreWithVersion(""), RestoreWithIfNotExists(true)}, CodeUnsupported},
		{"reset condition", []WithRestoreFn{RestoreWithIfNotExists(true), nil, RestoreWithIfNotExists(false)}, CodeUnsupported},
	} {
		err := op.Restore(t.Context(), "file", tc.opts...)
		var opErr *Error
		if !errors.As(err, &opErr) || opErr.Code() != tc.want {
			t.Errorf("Restore(%s) = %v, want code %v", tc.name, err, tc.want)
		}
	}
	if err := op.Restore(t.Context(), "file", RestoreWithVersion("\xff")); !errors.Is(err, errInvalidUTF8) {
		t.Fatalf("Restore with invalid version = %v, want %v", err, errInvalidUTF8)
	}
}

// TestListOptionsOnMemory lists a memory operator with each list option
// through the live C library.
func TestListOptionsOnMemory(t *testing.T) {
	ctx := context.Background()
	requireLocalCLibrary(t)
	op, err := NewOperator("memory", OperatorOptions{"root": "/list-options"})
	if err != nil {
		t.Fatal(err)
	}
	defer op.Close()
	for _, path := range []string{"dir/a", "dir/b", "dir/sub/c"} {
		if _, err := op.Write(ctx, path, []byte(path)); err != nil {
			t.Fatalf("Write(%q) = %v", path, err)
		}
	}

	list := func(opts ...WithListFn) ([]string, error) {
		lister, err := op.List(ctx, "dir/", opts...)
		if err != nil {
			return nil, err
		}
		var paths []string
		for lister.Next(ctx) {
			paths = append(paths, lister.Entry().Path())
		}
		sort.Strings(paths)
		return paths, errors.Join(lister.Error(), lister.Close())
	}

	for _, tc := range []struct {
		name string
		opts []WithListFn
		want []string
	}{
		{"none", nil, []string{"dir/a", "dir/b", "dir/sub/"}},
		{"recursive", []WithListFn{ListWithRecursive(true)}, []string{"dir/a", "dir/b", "dir/sub/c"}},
		{"not_recursive", []WithListFn{ListWithRecursive(true), ListWithRecursive(false)}, []string{"dir/a", "dir/b", "dir/sub/"}},
		// limit is a per-request hint, so the listing stays complete.
		{"limit", []WithListFn{ListWithLimit(1)}, []string{"dir/a", "dir/b", "dir/sub/"}},
		{"start_after", []WithListFn{ListWithStartAfter("dir/a")}, []string{"dir/b", "dir/sub/"}},
		{"glob", []WithListFn{ListWithGlob("**/[ac]")}, []string{"dir/a", "dir/sub/c"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			paths, err := list(tc.opts...)
			if err != nil || !reflect.DeepEqual(paths, tc.want) {
				t.Fatalf("List(dir/) = %v, %v, want %v, nil", paths, err, tc.want)
			}
		})
	}

	// Memory lacks Capability.ListWithVersions and Capability.ListWithDeleted.
	for _, tc := range []struct {
		name string
		opt  WithListFn
		code ErrorCode
	}{
		{"versions", ListWithVersions(true), CodeUnsupported},
		{"deleted", ListWithDeleted(true), CodeUnsupported},
		{"empty_glob", ListWithGlob(""), CodeConfigInvalid},
		{"malformed_glob", ListWithGlob("["), CodeConfigInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			paths, err := list(tc.opt)
			var opendalErr *Error
			if !errors.As(err, &opendalErr) || opendalErr.Code() != tc.code {
				t.Fatalf("List(dir/) = %v, %v, want error code %d", paths, err, tc.code)
			}
		})
	}
}

// Memory ignores the per-request limit and cannot distinguish an unsupported
// versions request from an unsupported deleted request. Check those values
// and the difference between an empty and an omitted start_after at the C API.
func TestListOptionsReachC(t *testing.T) {
	type values struct {
		limits     []uint
		startAfter []string
		versions   bool
		deleted    bool
	}
	for _, tc := range []struct {
		name string
		opts []WithListFn
		want values
	}{
		{"omitted", nil, values{}},
		{"zero_limit", []WithListFn{ListWithLimit(0)}, values{}},
		{"limit", []WithListFn{ListWithLimit(7)}, values{limits: []uint{7}}},
		{"last_limit", []WithListFn{ListWithLimit(50), ListWithLimit(7)}, values{limits: []uint{7}}},
		{"empty_start_after", []WithListFn{ListWithStartAfter("")}, values{startAfter: []string{""}}},
		{"versions", []WithListFn{ListWithVersions(true), ListWithDeleted(true), ListWithDeleted(false)}, values{versions: true}},
		{"deleted", []WithListFn{ListWithDeleted(true), ListWithVersions(true), ListWithVersions(false)}, values{deleted: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var got values
			ffi := &bindings{}
			ffi.cListOptionsNew = func() *opendalListOptions { return &opendalListOptions{} }
			ffi.cListOptionsSetRecursive = func(*opendalListOptions, bool) {}
			ffi.cListOptionsSetLimit = func(_ *opendalListOptions, limit uint) {
				got.limits = append(got.limits, limit)
			}
			ffi.cListOptionsSetStartAfter = func(_ *opendalListOptions, key *byte) {
				got.startAfter = append(got.startAfter, BytePtrToString(key))
			}
			ffi.cListOptionsSetVersions = func(_ *opendalListOptions, versions bool) { got.versions = versions }
			ffi.cListOptionsSetDeleted = func(_ *opendalListOptions, deleted bool) { got.deleted = deleted }
			if _, err := newOpendalListOptions(ffi, parseListOptions(tc.opts...)); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("C list options = %#v, want %#v", got, tc.want)
			}
		})
	}
}

// TestStatOptionsOnMemory stats a memory operator with each stat option
// through the live C library.
func TestStatOptionsOnMemory(t *testing.T) {
	ctx := context.Background()
	requireLocalCLibrary(t)
	op, err := NewOperator("memory", OperatorOptions{"root": "/stat-options"})
	if err != nil {
		t.Fatal(err)
	}
	defer op.Close()
	if _, err := op.Write(ctx, "file", []byte("hello")); err != nil {
		t.Fatal(err)
	}

	// Memory ignores the response overrides outside presign.
	for _, tc := range []struct {
		name string
		opts []WithStatFn
	}{
		{"none", nil},
		{"checksum", []WithStatFn{StatWithChecksum(true)}},
		{"overrides", []WithStatFn{
			StatWithOverrideContentType("text/plain"),
			StatWithOverrideCacheControl("no-cache"),
			StatWithOverrideContentDisposition("attachment"),
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			meta, err := op.Stat(ctx, "file", tc.opts...)
			if err != nil || meta.ContentLength() != 5 {
				t.Fatalf("Stat(file) = %v, %v, want 5 bytes", meta, err)
			}
		})
	}

	// Memory advertises none of the stat version and condition capabilities.
	now := time.Now()
	for _, tc := range []struct {
		name string
		opt  WithStatFn
		code ErrorCode
	}{
		{"version", StatWithVersion("v1"), CodeUnsupported},
		{"empty_version", StatWithVersion(""), CodeUnsupported},
		{"if_match", StatWithIfMatch(`"etag"`), CodeUnsupported},
		{"empty_if_match", StatWithIfMatch(""), CodeUnsupported},
		{"if_none_match", StatWithIfNoneMatch(`"etag"`), CodeUnsupported},
		{"empty_if_none_match", StatWithIfNoneMatch(""), CodeUnsupported},
		{"if_version_match", StatWithIfVersionMatch("v1"), CodeUnsupported},
		{"empty_if_version_match", StatWithIfVersionMatch(""), CodeUnsupported},
		{"if_version_not_match", StatWithIfVersionNotMatch("v1"), CodeUnsupported},
		{"empty_if_version_not_match", StatWithIfVersionNotMatch(""), CodeUnsupported},
		{"if_modified_since", StatWithIfModifiedSince(now), CodeUnsupported},
		{"if_unmodified_since", StatWithIfUnmodifiedSince(now), CodeUnsupported},
		{"out_of_range_time", StatWithIfModifiedSince(time.Date(100000, 1, 1, 0, 0, 0, 0, time.UTC)), CodeConfigInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := op.Stat(ctx, "file", tc.opt)
			var opendalErr *Error
			if !errors.As(err, &opendalErr) || opendalErr.Code() != tc.code {
				t.Fatalf("Stat(file) = %v, want error code %d", err, tc.code)
			}
		})
	}
}

// TestStatOptionsReachC checks the values passed to C, including empty
// strings, timestamps in Unix milliseconds and the default checksum hint.
func TestStatOptionsReachC(t *testing.T) {
	got := map[string]any{}
	ffi := &bindings{}
	ffi.cStatOptionsNew = func() *opendalStatOptions { return &opendalStatOptions{} }
	ffi.cStatOptionsSetChecksum = func(_ *opendalStatOptions, value bool) {
		got["checksum"] = value
	}
	for name, setter := range map[string]*func(*opendalStatOptions, *byte){
		"version":                      &ffi.cStatOptionsSetVersion,
		"if_match":                     &ffi.cStatOptionsSetIfMatch,
		"if_none_match":                &ffi.cStatOptionsSetIfNoneMatch,
		"if_version_match":             &ffi.cStatOptionsSetIfVersionMatch,
		"if_version_not_match":         &ffi.cStatOptionsSetIfVersionNotMatch,
		"override_content_type":        &ffi.cStatOptionsSetOverrideContentType,
		"override_cache_control":       &ffi.cStatOptionsSetOverrideCacheControl,
		"override_content_disposition": &ffi.cStatOptionsSetOverrideContentDisposition,
	} {
		*setter = func(_ *opendalStatOptions, value *byte) {
			if value == nil {
				t.Fatalf("C setter %s got a null pointer", name)
			}
			got[name] = BytePtrToString(value)
		}
	}
	for name, setter := range map[string]*func(*opendalStatOptions, int64){
		"if_modified_since":   &ffi.cStatOptionsSetIfModifiedSince,
		"if_unmodified_since": &ffi.cStatOptionsSetIfUnmodifiedSince,
	} {
		*setter = func(_ *opendalStatOptions, ms int64) {
			got[name] = ms
		}
	}

	_, err := newOpendalStatOptions(ffi, parseStatOptions(
		StatWithVersion("v1"),
		StatWithIfMatch(`"m"`),
		StatWithIfNoneMatch(`"n"`),
		StatWithIfVersionMatch("v2"),
		StatWithIfVersionNotMatch("v3"),
		StatWithIfModifiedSince(time.UnixMilli(1700000000123)),
		StatWithIfUnmodifiedSince(time.UnixMilli(1700000000456).Add(999*time.Microsecond)),
		StatWithOverrideContentType("text/plain"),
		StatWithOverrideCacheControl("no-cache"),
		StatWithOverrideContentDisposition("attachment"),
		StatWithChecksum(true),
	))
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"version":                      "v1",
		"if_match":                     `"m"`,
		"if_none_match":                `"n"`,
		"if_version_match":             "v2",
		"if_version_not_match":         "v3",
		"if_modified_since":            int64(1700000000123),
		"if_unmodified_since":          int64(1700000000456),
		"override_content_type":        "text/plain",
		"override_cache_control":       "no-cache",
		"override_content_disposition": "attachment",
		"checksum":                     true,
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("C setters got %v, want %v", got, want)
	}

	clear(got)
	_, err = newOpendalStatOptions(ffi, parseStatOptions(
		StatWithVersion(""),
		StatWithIfMatch(""),
		StatWithIfNoneMatch(""),
		StatWithIfVersionMatch(""),
		StatWithIfVersionNotMatch(""),
		StatWithOverrideContentType(""),
		StatWithOverrideCacheControl(""),
		StatWithOverrideContentDisposition(""),
		StatWithChecksum(true), StatWithChecksum(false),
	))
	want = map[string]any{
		"version": "", "if_match": "", "if_none_match": "",
		"if_version_match": "", "if_version_not_match": "",
		"override_content_type": "", "override_cache_control": "", "override_content_disposition": "",
		"checksum": false,
	}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("empty strings reached C setters %v, err %v, want %v", got, err, want)
	}

	clear(got)
	_, err = newOpendalStatOptions(ffi, parseStatOptions())
	want = map[string]any{"checksum": false}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("default options reached C setters %v, err %v, want %v", got, err, want)
	}
}

// TestDeleteOptionsOnMemory deletes on a memory operator with each delete
// option through the live C library.
func TestDeleteOptionsOnMemory(t *testing.T) {
	ctx := context.Background()
	requireLocalCLibrary(t)
	op, err := NewOperator("memory", OperatorOptions{"root": "/delete-options"})
	if err != nil {
		t.Fatal(err)
	}
	defer op.Close()
	write := func(paths ...string) {
		t.Helper()
		for _, path := range paths {
			if _, err := op.Write(ctx, path, []byte(path)); err != nil {
				t.Fatalf("Write(%q) = %v", path, err)
			}
		}
	}
	exists := func(path string) bool {
		t.Helper()
		ok, err := op.IsExist(ctx, path)
		if err != nil {
			t.Fatalf("IsExist(%q) = %v", path, err)
		}
		return ok
	}

	// Memory lacks Capability.DeleteWithVersion, so a version fails whether
	// or not the file exists. An empty version is still a version.
	write("file")
	for _, version := range []string{"v1", ""} {
		for _, path := range []string{"file", "missing"} {
			err := op.Delete(ctx, path, DeleteWithVersion(version))
			var opendalErr *Error
			if !errors.As(err, &opendalErr) || opendalErr.Code() != CodeUnsupported {
				t.Fatalf("Delete(%q, version %q) = %v, want Unsupported error", path, version, err)
			}
		}
	}
	if !exists("file") {
		t.Fatal("Delete with a version removed file")
	}

	for name, option := range map[string]func(string) WithDeleteFn{
		"if_match":             DeleteWithIfMatch,
		"if_none_match":        DeleteWithIfNoneMatch,
		"if_version_match":     DeleteWithIfVersionMatch,
		"if_version_not_match": DeleteWithIfVersionNotMatch,
	} {
		for _, value := range []string{"v2", ""} {
			for _, path := range []string{"file", "missing"} {
				err := op.Delete(ctx, path, option(value))
				var opErr *Error
				if !errors.As(err, &opErr) || opErr.Code() != CodeUnsupported {
					t.Fatalf("Delete(%q, %s=%q) = %v, want Unsupported", path, name, value, err)
				}
			}
		}
		if !exists("file") {
			t.Fatalf("unsupported %s removed file", name)
		}
	}

	// A Stat result without a usable identity must still reach core.
	stat, err := op.Stat(ctx, "file")
	if err != nil {
		t.Fatal(err)
	}
	deleter, err := op.Deleter(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer deleter.Discard()
	version, etag, weak := "v1", `"original"`, `W/"weak"`
	for _, tc := range []struct {
		name     string
		metadata *Metadata
		explicit WithDeleteFn
		want     ErrorCode
	}{
		{"stat", stat, nil, CodeConfigInvalid},
		{"weak", &Metadata{etag: &weak}, nil, CodeConfigInvalid},
		{"unsupported", &Metadata{etag: &etag}, nil, CodeUnsupported},
		{"etag_conflict", &Metadata{version: &version, etag: &etag}, DeleteWithIfMatch(`"other"`), CodeConditionNotMatch},
		{"version_conflict", &Metadata{version: &version, etag: &weak}, DeleteWithIfVersionMatch("v2"), CodeConditionNotMatch},
	} {
		t.Run("if_not_changed_"+tc.name, func(t *testing.T) {
			check := func(call string, err error) {
				t.Helper()
				var opErr *Error
				if !errors.As(err, &opErr) || opErr.Code() != tc.want {
					t.Errorf("%s = %v, want error code %d", call, err, tc.want)
				}
			}
			option := DeleteWithIfNotChanged(tc.metadata)
			check("Delete", op.Delete(ctx, "file", option, tc.explicit))
			check("Deleter.Delete", deleter.Delete(ctx, "file", tc.explicit, option))
			_, err := op.PresignDelete(ctx, "file", time.Minute, option, tc.explicit)
			check("PresignDelete", err)
		})
	}
	if !exists("file") {
		t.Fatal("rejected conditional delete removed file")
	}
	if err := op.Delete(ctx, "file", DeleteWithIfNotChanged(stat), DeleteWithIfNotChanged(nil)); err != nil || exists("file") {
		t.Fatalf("Delete after clearing if_not_changed = %v, want file removed", err)
	}

	for _, opts := range [][]WithDeleteFn{nil, {DeleteWithRecursive(true)}} {
		if err := op.Delete(ctx, "missing", opts...); err != nil {
			t.Fatalf("Delete(missing) with %d options = %v", len(opts), err)
		}
	}

	// Not recursive, a directory's children stay; recursive with a trailing
	// slash deletes only the directory; and on memory "a" also matches
	// entries under "ab/".
	write("a/x", "a/sub/y", "ab/z")
	// Memory fails to delete a directory that has children.
	err = op.Delete(ctx, "a/", DeleteWithRecursive(true), DeleteWithRecursive(false))
	var opendalErr *Error
	if !errors.As(err, &opendalErr) || opendalErr.Code() != CodeUnexpected {
		t.Fatalf("Delete(a/) without recursive = %v, want Unexpected error", err)
	}
	if !exists("a/x") || !exists("a/sub/y") {
		t.Fatal("Delete(a/) without recursive removed its children")
	}
	if err := op.Delete(ctx, "a/", DeleteWithRecursive(true)); err != nil {
		t.Fatal(err)
	}
	if exists("a/x") || exists("a/sub/y") || !exists("ab/z") {
		t.Fatal("Delete(a/) with recursive must remove a/ and keep ab/z")
	}
	write("a/x")
	if err := op.Delete(ctx, "a", DeleteWithRecursive(true)); err != nil {
		t.Fatal(err)
	}
	if exists("a/x") || exists("ab/z") {
		t.Fatal("Delete(a) with recursive must remove a/x and ab/z on memory")
	}
}

func TestDeleteConditionsReachC(t *testing.T) {
	ffi := &bindings{}
	ffi.cDeleteOptionsNew = func() *opendalDeleteOptions { return &opendalDeleteOptions{} }
	ffi.cDeleteOptionsSetRecursive = func(*opendalDeleteOptions, bool) {}
	got := map[string]string{}
	for name, setter := range map[string]*func(*opendalDeleteOptions, *byte){
		"if_match":             &ffi.cDeleteOptionsSetIfMatch,
		"if_none_match":        &ffi.cDeleteOptionsSetIfNoneMatch,
		"if_version_match":     &ffi.cDeleteOptionsSetIfVersionMatch,
		"if_version_not_match": &ffi.cDeleteOptionsSetIfVersionNotMatch,
	} {
		*setter = func(_ *opendalDeleteOptions, value *byte) {
			if value == nil {
				t.Fatalf("%s got a null pointer", name)
			}
			got[name] = BytePtrToString(value)
		}
	}
	for _, tc := range []struct {
		opts []WithDeleteFn
		want map[string]string
	}{
		{nil, map[string]string{}},
		{[]WithDeleteFn{DeleteWithIfMatch("\"a\""), DeleteWithIfNoneMatch("\"b\"")}, map[string]string{"if_match": "\"a\"", "if_none_match": "\"b\""}},
		{[]WithDeleteFn{DeleteWithIfMatch(""), DeleteWithIfNoneMatch("")}, map[string]string{"if_match": "", "if_none_match": ""}},
		{[]WithDeleteFn{DeleteWithIfVersionMatch("v2"), DeleteWithIfVersionNotMatch("v3")}, map[string]string{"if_version_match": "v2", "if_version_not_match": "v3"}},
		{[]WithDeleteFn{DeleteWithIfVersionMatch(""), DeleteWithIfVersionNotMatch("")}, map[string]string{"if_version_match": "", "if_version_not_match": ""}},
	} {
		clear(got)
		_, err := newOpendalDeleteOptions(ffi, parseDeleteOptions(tc.opts...))
		if err != nil || !reflect.DeepEqual(got, tc.want) {
			t.Fatalf("C setters got %v, err %v, want %v", got, err, tc.want)
		}
	}
}

// TestDeleteOptionsReachC covers what memory cannot show: each option reaches
// its C setter with its value, an empty version still reaches C, and the
// version bytes are returned to keep alive.
func TestDeleteOptionsReachC(t *testing.T) {
	var versions []string
	var recursive []bool
	ffi := &bindings{}
	ffi.cDeleteOptionsNew = func() *opendalDeleteOptions { return &opendalDeleteOptions{} }
	ffi.cDeleteOptionsSetVersion = func(_ *opendalDeleteOptions, value *byte) {
		versions = append(versions, BytePtrToString(value))
	}
	ffi.cDeleteOptionsSetRecursive = func(_ *opendalDeleteOptions, value bool) {
		recursive = append(recursive, value)
	}

	for _, tc := range []struct {
		opts      []WithDeleteFn
		versions  []string
		recursive []bool
	}{
		{nil, nil, []bool{false}},
		{[]WithDeleteFn{DeleteWithVersion("v1"), DeleteWithRecursive(true)}, []string{"v1"}, []bool{true}},
		{[]WithDeleteFn{DeleteWithVersion("")}, []string{""}, []bool{false}},
	} {
		versions, recursive = nil, nil
		_, err := newOpendalDeleteOptions(ffi, parseDeleteOptions(tc.opts...))
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(versions, tc.versions) || !slices.Equal(recursive, tc.recursive) {
			t.Fatalf("C setters got versions %q, recursive %v; want %q, %v", versions, recursive, tc.versions, tc.recursive)
		}

	}
}

// TestReadOptionsOnMemory reads from a memory operator with each read option
// through the live C library.
func TestReadOptionsOnMemory(t *testing.T) {
	ctx := context.Background()
	requireLocalCLibrary(t)
	op, err := NewOperator("memory", OperatorOptions{"root": "/read-options"})
	if err != nil {
		t.Fatal(err)
	}
	defer op.Close()
	if _, err := op.Write(ctx, "file", []byte("0123456789abcdef")); err != nil {
		t.Fatal(err)
	}

	// Memory ignores gap and the response overrides outside presign. A
	// chunked read of an open-ended range trusts the content length hint.
	for _, tc := range []struct {
		name string
		path string
		opts []WithReadFn
		want string
	}{
		{"none", "file", nil, "0123456789abcdef"},
		{"range", "file", []WithReadFn{ReadWithRange(2, 3)}, "234"},
		{"zero_limit", "file", []WithReadFn{ReadWithLimit(0)}, ""},
		{"positive_limit", "file", []WithReadFn{ReadWithLimit(3)}, "012"},
		{"zero_limit_missing", "missing", []WithReadFn{ReadWithLimit(0)}, ""},
		{"limit_with_range", "file", []WithReadFn{ReadWithRange(2, 6), ReadWithLimit(3)}, "234"},
		{"range_shorter_than_limit", "file", []WithReadFn{ReadWithRange(2, 2), ReadWithLimit(3)}, "23"},
		{"short_read", "file", []WithReadFn{ReadWithRange(14, 8), ReadWithLimit(8)}, "ef"},
		{"range_from", "file", []WithReadFn{ReadWithRangeFrom(12)}, "cdef"},
		{"suffix", "file", []WithReadFn{ReadWithRangeSuffix(4)}, "cdef"},
		{"suffix_zero", "missing", []WithReadFn{ReadWithRangeSuffix(0)}, ""},
		{"suffix_longer_than_file", "file", []WithReadFn{ReadWithRangeSuffix(20)}, "0123456789abcdef"},
		{"suffix_chunked", "file", []WithReadFn{ReadWithRangeSuffix(5), ReadWithChunk(2)}, "bcdef"},
		{"limit_with_suffix", "file", []WithReadFn{ReadWithRangeSuffix(5), ReadWithLimit(2)}, "bc"},
		{"suffix_after_range", "file", []WithReadFn{ReadWithRange(2, 3), ReadWithRangeSuffix(4)}, "cdef"},
		{"suffix_after_range_from", "file", []WithReadFn{ReadWithRangeFrom(12), ReadWithRangeSuffix(2)}, "ef"},
		{"range_after_suffix", "file", []WithReadFn{ReadWithRangeSuffix(4), ReadWithRange(2, 3)}, "234"},
		{"range_from_after_suffix", "file", []WithReadFn{ReadWithRangeSuffix(2), ReadWithRangeFrom(12)}, "cdef"},
		{"last_range_wins", "file", []WithReadFn{ReadWithRangeFrom(12), ReadWithRange(2, 3)}, "234"},
		{"last_range_from_wins", "file", []WithReadFn{ReadWithRange(2, 3), ReadWithRangeFrom(12)}, "cdef"},
		{"offset_at_end", "file", []WithReadFn{ReadWithRangeFrom(16)}, ""},
		{"offset_past_end", "file", []WithReadFn{ReadWithRangeFrom(100)}, ""},
		{"empty_range_on_missing", "missing", []WithReadFn{ReadWithRange(0, 0)}, ""},
		{"empty_range_past_end", "file", []WithReadFn{ReadWithRange(17, 0), ReadWithChunk(4)}, ""},
		{"chunk_concurrent_gap", "file", []WithReadFn{ReadWithChunk(3), ReadWithConcurrent(4), ReadWithGap(1)}, "0123456789abcdef"},
		{"content_length_hint", "file", []WithReadFn{ReadWithChunk(4), ReadWithContentLengthHint(8)}, "01234567"},
		{"overrides", "file", []WithReadFn{
			ReadWithOverrideContentType("text/plain"),
			ReadWithOverrideCacheControl("no-cache"),
			ReadWithOverrideContentDisposition("attachment"),
		}, "0123456789abcdef"},
		{"zero_values", "file", []WithReadFn{
			ReadWithConcurrent(0), ReadWithChunk(0), ReadWithGap(0),
		}, "0123456789abcdef"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data, err := op.Read(ctx, tc.path, tc.opts...)
			if err != nil || string(data) != tc.want {
				t.Fatalf("Read(%s) = %q, %v, want %q", tc.path, data, err, tc.want)
			}
		})
	}

	// Memory advertises none of the read version and condition capabilities,
	// so each fails before the missing file is found.
	now := time.Now()
	for _, tc := range []struct {
		name string
		path string
		opts []WithReadFn
		code ErrorCode
	}{
		{"missing", "missing", nil, CodeNotFound},
		{"version", "file", []WithReadFn{ReadWithVersion("v1")}, CodeUnsupported},
		{"positive_limit_missing", "missing", []WithReadFn{ReadWithLimit(1)}, CodeNotFound},
		{"limited_read_at_eof", "file", []WithReadFn{ReadWithRangeFrom(16), ReadWithLimit(1)}, CodeRangeNotSatisfied},
		{"zero_limit_with_condition", "missing", []WithReadFn{ReadWithLimit(0), ReadWithIfMatch(`"etag"`)}, CodeUnsupported},
		{"limit_with_chunk", "file", []WithReadFn{ReadWithLimit(2), ReadWithChunk(1)}, CodeConfigInvalid},
		{"limit_with_concurrency", "file", []WithReadFn{ReadWithLimit(2), ReadWithConcurrent(2)}, CodeConfigInvalid},
		{"empty_version", "file", []WithReadFn{ReadWithVersion("")}, CodeUnsupported},
		{"version_missing", "missing", []WithReadFn{ReadWithVersion("v1")}, CodeUnsupported},
		{"if_match", "file", []WithReadFn{ReadWithIfMatch(`"etag"`)}, CodeUnsupported},
		{"empty_if_match", "file", []WithReadFn{ReadWithIfMatch("")}, CodeUnsupported},
		{"if_none_match", "file", []WithReadFn{ReadWithIfNoneMatch(`"etag"`)}, CodeUnsupported},
		{"empty_if_none_match", "file", []WithReadFn{ReadWithIfNoneMatch("")}, CodeUnsupported},
		{"if_version_match", "file", []WithReadFn{ReadWithIfVersionMatch("v1")}, CodeUnsupported},
		{"if_version_not_match", "file", []WithReadFn{ReadWithIfVersionNotMatch("v1")}, CodeUnsupported},
		{"if_modified_since", "file", []WithReadFn{ReadWithIfModifiedSince(now)}, CodeUnsupported},
		{"if_unmodified_since", "file", []WithReadFn{ReadWithIfUnmodifiedSince(now)}, CodeUnsupported},
		{"suffix_zero_if_match", "missing", []WithReadFn{ReadWithRangeSuffix(0), ReadWithIfMatch(`"etag"`)}, CodeUnsupported},
		{"empty_range_if_match", "missing", []WithReadFn{ReadWithRange(0, 0), ReadWithIfMatch(`"etag"`)}, CodeUnsupported},
		{"out_of_range_time", "file", []WithReadFn{ReadWithIfModifiedSince(time.Date(100000, 1, 1, 0, 0, 0, 0, time.UTC))}, CodeConfigInvalid},
		{"length_past_end", "file", []WithReadFn{ReadWithRange(10, 100)}, CodeUnexpected},
		{"offset_past_end_bounded", "file", []WithReadFn{ReadWithRange(100, 4)}, CodeRangeNotSatisfied},
		{"one_byte_past_end", "file", []WithReadFn{ReadWithRange(17, 1)}, CodeRangeNotSatisfied},
		{"offset_past_end_chunk", "file", []WithReadFn{ReadWithRangeFrom(100), ReadWithChunk(4)}, CodeRangeNotSatisfied},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data, err := op.Read(ctx, tc.path, tc.opts...)
			var opendalErr *Error
			if !errors.As(err, &opendalErr) || opendalErr.Code() != tc.code {
				t.Fatalf("Read(%s) = %q, %v, want error code %d", tc.path, data, err, tc.code)
			}
		})
	}
	for _, limit := range []uint64{0, 2} {
		_, err := op.PresignRead(ctx, "file", time.Minute, ReadWithLimit(limit))
		var opendalErr *Error
		if !errors.As(err, &opendalErr) || opendalErr.Code() != CodeConfigInvalid {
			t.Errorf("PresignRead with limit %d: got %v, want ConfigInvalid", limit, err)
		}
	}
}

// TestReadOptionsReachC checks the values passed to C, including empty
// strings, timestamps in Unix milliseconds, and a zero content length hint.
// The last range option wins, and zero counts and omitted options skip setters.
func TestReadOptionsReachC(t *testing.T) {
	got := map[string]any{}
	ffi := &bindings{}
	ffi.cReadOptionsNew = func() *opendalReadOptions { return &opendalReadOptions{} }
	ffi.cReadOptionsSetRange = func(_ *opendalReadOptions, offset, length uint64) {
		got["range"] = [2]uint64{offset, length}
	}
	ffi.cReadOptionsSetRangeFrom = func(_ *opendalReadOptions, offset uint64) {
		got["range_from"] = offset
	}
	ffi.cReadOptionsSetRangeSuffix = func(_ *opendalReadOptions, length uint64) {
		got["range_suffix"] = length
	}
	for name, setter := range map[string]*func(*opendalReadOptions, *byte){
		"version":                      &ffi.cReadOptionsSetVersion,
		"if_match":                     &ffi.cReadOptionsSetIfMatch,
		"if_none_match":                &ffi.cReadOptionsSetIfNoneMatch,
		"if_version_match":             &ffi.cReadOptionsSetIfVersionMatch,
		"if_version_not_match":         &ffi.cReadOptionsSetIfVersionNotMatch,
		"override_content_type":        &ffi.cReadOptionsSetOverrideContentType,
		"override_cache_control":       &ffi.cReadOptionsSetOverrideCacheControl,
		"override_content_disposition": &ffi.cReadOptionsSetOverrideContentDisposition,
	} {
		*setter = func(_ *opendalReadOptions, value *byte) {
			if value == nil {
				t.Fatalf("C setter %s got a null pointer", name)
			}
			got[name] = BytePtrToString(value)
		}
	}
	for name, setter := range map[string]*func(*opendalReadOptions, int64){
		"if_modified_since":   &ffi.cReadOptionsSetIfModifiedSince,
		"if_unmodified_since": &ffi.cReadOptionsSetIfUnmodifiedSince,
	} {
		*setter = func(_ *opendalReadOptions, ms int64) {
			got[name] = ms
		}
	}
	for name, setter := range map[string]*func(*opendalReadOptions, uint){
		"concurrent": &ffi.cReadOptionsSetConcurrent,
		"chunk":      &ffi.cReadOptionsSetChunk,
		"gap":        &ffi.cReadOptionsSetGap,
	} {
		*setter = func(_ *opendalReadOptions, value uint) {
			got[name] = value
		}
	}
	ffi.cReadOptionsSetLimit = func(_ *opendalReadOptions, value uint64) {
		got["limit"] = value
	}
	ffi.cReadOptionsSetContentLengthHint = func(_ *opendalReadOptions, value uint64) {
		got["content_length_hint"] = value
	}

	_, err := newOpendalReadOptions(ffi, parseReadOptions(
		ReadWithLimit(1<<32+3),
		ReadWithRangeFrom(5),
		ReadWithRange(1, 2),
		ReadWithVersion("v1"),
		ReadWithIfMatch(`"m"`),
		ReadWithIfNoneMatch(`"n"`),
		ReadWithIfVersionMatch("v2"),
		ReadWithIfVersionNotMatch("v3"),
		ReadWithIfModifiedSince(time.UnixMilli(1700000000123)),
		ReadWithIfUnmodifiedSince(time.UnixMilli(1700000000456).Add(999*time.Microsecond)),
		ReadWithConcurrent(4),
		ReadWithChunk(1024),
		ReadWithGap(512),
		ReadWithContentLengthHint(4096),
		ReadWithOverrideContentType("text/plain"),
		ReadWithOverrideCacheControl("no-cache"),
		ReadWithOverrideContentDisposition("attachment"),
	))
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"range":                        [2]uint64{1, 2},
		"limit":                        uint64(1<<32 + 3),
		"version":                      "v1",
		"if_match":                     `"m"`,
		"if_none_match":                `"n"`,
		"if_version_match":             "v2",
		"if_version_not_match":         "v3",
		"if_modified_since":            int64(1700000000123),
		"if_unmodified_since":          int64(1700000000456),
		"concurrent":                   uint(4),
		"chunk":                        uint(1024),
		"gap":                          uint(512),
		"content_length_hint":          uint64(4096),
		"override_content_type":        "text/plain",
		"override_cache_control":       "no-cache",
		"override_content_disposition": "attachment",
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("C setters got %v, want %v", got, want)
	}

	clear(got)
	_, err = newOpendalReadOptions(ffi, parseReadOptions(
		ReadWithRange(1, 2),
		ReadWithRangeFrom(0),
		ReadWithLimit(5),
		ReadWithLimit(0),
		ReadWithVersion(""),
		ReadWithIfMatch(""),
		ReadWithIfNoneMatch(""),
		ReadWithIfVersionMatch(""),
		ReadWithIfVersionNotMatch(""),
		ReadWithConcurrent(0),
		ReadWithChunk(0),
		ReadWithGap(0),
		ReadWithContentLengthHint(0),
		ReadWithOverrideContentType(""),
		ReadWithOverrideCacheControl(""),
		ReadWithOverrideContentDisposition(""),
	))
	want = map[string]any{
		"range_from": uint64(0), "content_length_hint": uint64(0), "limit": uint64(0),
		"version": "", "if_match": "", "if_none_match": "",
		"if_version_match": "", "if_version_not_match": "",
		"override_content_type": "", "override_cache_control": "", "override_content_disposition": "",
	}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("zero options reached C setters %v, err %v, want %v", got, err, want)
	}

	clear(got)
	_, err = newOpendalReadOptions(ffi, parseReadOptions(ReadWithRange(1, 2), ReadWithRangeSuffix(0)))
	want = map[string]any{"range_suffix": uint64(0)}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("suffix reached C setters %v, err %v, want %v", got, err, want)
	}

	clear(got)
	if _, err := newOpendalReadOptions(ffi, parseReadOptions()); err != nil || len(got) != 0 {
		t.Fatalf("no options reached C setters %v, err %v", got, err)
	}
}

// TestReadOptionsRejectInvalidStrings covers the error path of each read
// string option: a string that C cannot take fails the read before any C
// setter or the read itself runs, and frees the C options once.
func TestReadOptionsRejectInvalidStrings(t *testing.T) {
	for name, tc := range map[string]struct {
		target func(*bindings) *func(*opendalReadOptions, *byte)
		opt    func(string) WithReadFn
	}{
		"version":                {func(ffi *bindings) *func(*opendalReadOptions, *byte) { return &ffi.cReadOptionsSetVersion }, ReadWithVersion},
		"if_match":               {func(ffi *bindings) *func(*opendalReadOptions, *byte) { return &ffi.cReadOptionsSetIfMatch }, ReadWithIfMatch},
		"if_none_match":          {func(ffi *bindings) *func(*opendalReadOptions, *byte) { return &ffi.cReadOptionsSetIfNoneMatch }, ReadWithIfNoneMatch},
		"if_version_match":       {func(ffi *bindings) *func(*opendalReadOptions, *byte) { return &ffi.cReadOptionsSetIfVersionMatch }, ReadWithIfVersionMatch},
		"if_version_not_match":   {func(ffi *bindings) *func(*opendalReadOptions, *byte) { return &ffi.cReadOptionsSetIfVersionNotMatch }, ReadWithIfVersionNotMatch},
		"override_content_type":  {func(ffi *bindings) *func(*opendalReadOptions, *byte) { return &ffi.cReadOptionsSetOverrideContentType }, ReadWithOverrideContentType},
		"override_cache_control": {func(ffi *bindings) *func(*opendalReadOptions, *byte) { return &ffi.cReadOptionsSetOverrideCacheControl }, ReadWithOverrideCacheControl},
		"override_content_disposition": {func(ffi *bindings) *func(*opendalReadOptions, *byte) {
			return &ffi.cReadOptionsSetOverrideContentDisposition
		}, ReadWithOverrideContentDisposition},
	} {
		for _, value := range []string{"a\x00b", "\xff"} {
			t.Run(fmt.Sprintf("%s/%q", name, value), func(t *testing.T) {
				cOpts := &opendalReadOptions{}
				freed, setterCalled, readCalled := 0, false, false
				ffi := &bindings{}
				ffi.cReadOptionsNew = func() *opendalReadOptions { return cOpts }
				ffi.cReadOptionsFree = func(opts *opendalReadOptions) {
					if opts != cOpts {
						t.Fatalf("freed read options = %p, want %p", opts, cOpts)
					}
					freed++
				}
				*tc.target(ffi) = func(*opendalReadOptions, *byte) {
					setterCalled = true
				}
				ffi.cOperatorRead = func(*opendalOperator, *byte, *opendalReadOptions, *opendalCancelToken, *opendalBytes) *opendalError {
					readCalled = true
					return nil
				}

				op := &Operator{ffi: ffi, inner: newTestOperatorHandle()}
				data, err := op.Read(context.Background(), "file", tc.opt(value))
				if err == nil || data != nil {
					t.Fatalf("Read with %s %q = (%q, %v), want nil and error", name, value, data, err)
				}
				if setterCalled || readCalled {
					t.Fatalf("C setter called: %v, read called: %v; want neither", setterCalled, readCalled)
				}
				if freed != 1 {
					t.Fatalf("read options freed %d times, want 1", freed)
				}
			})
		}
	}
}

// TestReaderOptionsOnMemory creates readers on a memory operator with each
// reader option through the live C library, and reads each one to the end.
func TestReaderOptionsOnMemory(t *testing.T) {
	ctx := context.Background()
	requireLocalCLibrary(t)
	op, err := NewOperator("memory", OperatorOptions{"root": "/reader-options"})
	if err != nil {
		t.Fatal(err)
	}
	defer op.Close()
	if _, err := op.Write(ctx, "file", []byte("0123456789abcdef")); err != nil {
		t.Fatal(err)
	}

	// The first error is from Operator.Reader, the second from reading the
	// returned Reader to the end.
	read := func(path string, opts ...WithReaderFn) (string, error, error) {
		r, err := op.Reader(ctx, path, opts...)
		if err != nil {
			return "", err, nil
		}
		data, err := io.ReadAll(r)
		if closeErr := r.Close(); closeErr != nil {
			t.Fatalf("Close(%s) = %v", path, closeErr)
		}
		return string(data), nil, err
	}
	code := func(err error) ErrorCode {
		var opendalErr *Error
		if !errors.As(err, &opendalErr) {
			t.Fatalf("error %v is not an *Error", err)
		}
		return opendalErr.Code()
	}

	// Memory ignores gap. A chunked reader trusts the content length hint.
	for _, tc := range []struct {
		name string
		opts []WithReaderFn
		want string
	}{
		{"none", nil, "0123456789abcdef"},
		{"chunk_concurrent_gap_prefetch", []WithReaderFn{
			ReaderWithChunk(3), ReaderWithConcurrent(4), ReaderWithGap(1), ReaderWithPrefetch(2),
		}, "0123456789abcdef"},
		{"content_length_hint", []WithReaderFn{ReaderWithChunk(4), ReaderWithContentLengthHint(8)}, "01234567"},
		{"zero_values", []WithReaderFn{
			ReaderWithConcurrent(0), ReaderWithChunk(0), ReaderWithGap(0), ReaderWithPrefetch(0),
		}, "0123456789abcdef"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data, createErr, readErr := read("file", tc.opts...)
			if createErr != nil || readErr != nil || data != tc.want {
				t.Fatalf("Reader(file) read %q, errors %v, %v; want %q", data, createErr, readErr, tc.want)
			}
		})
	}

	// Without a positive chunk, creating a reader does not access storage,
	// so a missing file fails the first read. With a positive chunk and no
	// content length hint, creating the reader stats the file.
	for _, tc := range []struct {
		name string
		opts []WithReaderFn
		stat bool
	}{
		{"none", nil, false},
		{"concurrent_gap_prefetch", []WithReaderFn{ReaderWithConcurrent(4), ReaderWithGap(1), ReaderWithPrefetch(2)}, false},
		{"chunk", []WithReaderFn{ReaderWithChunk(4)}, true},
		{"chunk_content_length_hint", []WithReaderFn{ReaderWithChunk(4), ReaderWithContentLengthHint(16)}, false},
	} {
		t.Run("missing_"+tc.name, func(t *testing.T) {
			_, createErr, readErr := read("missing", tc.opts...)
			err := readErr
			if tc.stat {
				err = createErr
			}
			if err == nil || code(err) != CodeNotFound || (tc.stat && readErr != nil) || (!tc.stat && createErr != nil) {
				t.Fatalf("Reader(missing) errors %v, %v; want CodeNotFound from %s", createErr, readErr,
					map[bool]string{true: "Operator.Reader", false: "the read"}[tc.stat])
			}
		})
	}

	// Seeking from the end stats the file unless the Reader knows its length,
	// here from the content length hint.
	for _, tc := range []struct {
		name  string
		opts  []WithReaderFn
		pos   int64
		fails bool
	}{
		{"none", nil, 0, true},
		{"content_length_hint", []WithReaderFn{ReaderWithContentLengthHint(16)}, 12, false},
	} {
		t.Run("seek_end_missing_"+tc.name, func(t *testing.T) {
			r, err := op.Reader(ctx, "missing", tc.opts...)
			if err != nil {
				t.Fatalf("Reader(missing) = %v", err)
			}
			pos, err := r.Seek(-4, io.SeekEnd)
			if closeErr := r.Close(); closeErr != nil {
				t.Fatalf("Close(missing) = %v", closeErr)
			}
			if tc.fails {
				if err == nil || code(err) != CodeNotFound {
					t.Fatalf("Seek(-4, io.SeekEnd) = %d, %v; want CodeNotFound", pos, err)
				}
			} else if err != nil || pos != tc.pos {
				t.Fatalf("Seek(-4, io.SeekEnd) = %d, %v; want %d", pos, err, tc.pos)
			}
		})
	}

	// With a hint of 0, no read reaches storage, so a missing file reads as
	// empty.
	if data, createErr, readErr := read("missing", ReaderWithChunk(4), ReaderWithContentLengthHint(0)); createErr != nil || readErr != nil || data != "" {
		t.Fatalf("Reader(missing) with a hint of 0 read %q, errors %v, %v; want an empty read", data, createErr, readErr)
	}

	// A successful end-relative seek also gives the Reader the length, so a
	// later one does not stat the file again.
	if _, err := op.Write(ctx, "seek", []byte("0123456789abcdef")); err != nil {
		t.Fatal(err)
	}
	r, err := op.Reader(ctx, "seek")
	if err != nil {
		t.Fatal(err)
	}
	if pos, err := r.Seek(0, io.SeekEnd); err != nil || pos != 16 {
		t.Fatalf("Seek(0, io.SeekEnd) = %d, %v; want 16", pos, err)
	}
	if err := op.Delete(ctx, "seek"); err != nil {
		t.Fatal(err)
	}
	if pos, err := r.Seek(-2, io.SeekEnd); err != nil || pos != 14 {
		t.Fatalf("Seek(-2, io.SeekEnd) after delete = %d, %v; want 14", pos, err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}

	// Memory advertises none of the read version and condition capabilities,
	// so each fails reader creation before the file is found.
	now := time.Now()
	for _, tc := range []struct {
		name string
		opt  WithReaderFn
		code ErrorCode
	}{
		{"version", ReaderWithVersion("v1"), CodeUnsupported},
		{"empty_version", ReaderWithVersion(""), CodeUnsupported},
		{"if_match", ReaderWithIfMatch(`"etag"`), CodeUnsupported},
		{"empty_if_match", ReaderWithIfMatch(""), CodeUnsupported},
		{"if_none_match", ReaderWithIfNoneMatch(`"etag"`), CodeUnsupported},
		{"empty_if_none_match", ReaderWithIfNoneMatch(""), CodeUnsupported},
		{"if_version_match", ReaderWithIfVersionMatch("v2"), CodeUnsupported},
		{"empty_if_version_match", ReaderWithIfVersionMatch(""), CodeUnsupported},
		{"if_version_not_match", ReaderWithIfVersionNotMatch("v3"), CodeUnsupported},
		{"empty_if_version_not_match", ReaderWithIfVersionNotMatch(""), CodeUnsupported},
		{"if_modified_since", ReaderWithIfModifiedSince(now), CodeUnsupported},
		{"if_unmodified_since", ReaderWithIfUnmodifiedSince(now), CodeUnsupported},
		{"out_of_range_time", ReaderWithIfModifiedSince(time.Date(100000, 1, 1, 0, 0, 0, 0, time.UTC)), CodeConfigInvalid},
	} {
		for _, path := range []string{"file", "missing"} {
			t.Run(tc.name+"_"+path, func(t *testing.T) {
				_, createErr, _ := read(path, tc.opt)
				if createErr == nil || code(createErr) != tc.code {
					t.Fatalf("Reader(%s) = %v, want error code %d", path, createErr, tc.code)
				}
			})
		}
	}
}

// TestReaderOptionsReachC checks the values passed to C, including empty
// strings, timestamps in Unix milliseconds, and a zero content length hint.
// Zero counts and omitted options skip setters.
func TestReaderOptionsReachC(t *testing.T) {
	got := map[string]any{}
	ffi := &bindings{}
	ffi.cReaderOptionsNew = func() *opendalReaderOptions { return &opendalReaderOptions{} }
	for name, setter := range map[string]*func(*opendalReaderOptions, *byte){
		"version":              &ffi.cReaderOptionsSetVersion,
		"if_match":             &ffi.cReaderOptionsSetIfMatch,
		"if_none_match":        &ffi.cReaderOptionsSetIfNoneMatch,
		"if_version_match":     &ffi.cReaderOptionsSetIfVersionMatch,
		"if_version_not_match": &ffi.cReaderOptionsSetIfVersionNotMatch,
	} {
		*setter = func(_ *opendalReaderOptions, value *byte) {
			if value == nil {
				t.Fatalf("C setter %s got a null pointer", name)
			}
			got[name] = BytePtrToString(value)
		}
	}
	for name, setter := range map[string]*func(*opendalReaderOptions, int64){
		"if_modified_since":   &ffi.cReaderOptionsSetIfModifiedSince,
		"if_unmodified_since": &ffi.cReaderOptionsSetIfUnmodifiedSince,
	} {
		*setter = func(_ *opendalReaderOptions, ms int64) {
			got[name] = ms
		}
	}
	ffi.cReaderOptionsSetContentLengthHint = func(_ *opendalReaderOptions, value uint64) {
		got["content_length_hint"] = value
	}
	for name, setter := range map[string]*func(*opendalReaderOptions, uint){
		"concurrent": &ffi.cReaderOptionsSetConcurrent,
		"chunk":      &ffi.cReaderOptionsSetChunk,
		"gap":        &ffi.cReaderOptionsSetGap,
		"prefetch":   &ffi.cReaderOptionsSetPrefetch,
	} {
		*setter = func(_ *opendalReaderOptions, value uint) {
			got[name] = value
		}
	}

	_, err := newOpendalReaderOptions(ffi, parseReaderOptions(
		ReaderWithVersion("v1"),
		ReaderWithIfMatch(`"m"`),
		ReaderWithIfNoneMatch(`"n"`),
		ReaderWithIfVersionMatch("v2"),
		ReaderWithIfVersionNotMatch("v3"),
		ReaderWithIfModifiedSince(time.UnixMilli(1700000000123)),
		ReaderWithIfUnmodifiedSince(time.UnixMilli(1700000000456).Add(999*time.Microsecond)),
		ReaderWithContentLengthHint(4096),
		ReaderWithConcurrent(4),
		ReaderWithChunk(1024),
		ReaderWithGap(512),
		ReaderWithPrefetch(3),
	))
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"version":              "v1",
		"if_match":             `"m"`,
		"if_none_match":        `"n"`,
		"if_version_match":     "v2",
		"if_version_not_match": "v3",
		"if_modified_since":    int64(1700000000123),
		"if_unmodified_since":  int64(1700000000456),
		"content_length_hint":  uint64(4096),
		"concurrent":           uint(4),
		"chunk":                uint(1024),
		"gap":                  uint(512),
		"prefetch":             uint(3),
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("C setters got %v, want %v", got, want)
	}

	clear(got)
	_, err = newOpendalReaderOptions(ffi, parseReaderOptions(
		ReaderWithVersion(""),
		ReaderWithIfMatch(""),
		ReaderWithIfNoneMatch(""),
		ReaderWithIfVersionMatch(""),
		ReaderWithIfVersionNotMatch(""),
		ReaderWithContentLengthHint(0),
		ReaderWithConcurrent(0),
		ReaderWithChunk(0),
		ReaderWithGap(0),
		ReaderWithPrefetch(0),
	))
	want = map[string]any{
		"content_length_hint": uint64(0), "version": "", "if_match": "", "if_none_match": "",
		"if_version_match": "", "if_version_not_match": "",
	}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("zero options reached C setters %v, err %v, want %v", got, err, want)
	}

	clear(got)
	if _, err := newOpendalReaderOptions(ffi, parseReaderOptions()); err != nil || len(got) != 0 {
		t.Fatalf("no options reached C setters %v, err %v", got, err)
	}
}

// TestReaderOptionsRejectInvalidStrings covers the error path of each reader
// string option: a string that C cannot take fails Operator.Reader before any
// C setter or the C reader runs, and frees the C options once.
func TestReaderOptionsRejectInvalidStrings(t *testing.T) {
	for name, tc := range map[string]struct {
		target func(*bindings) *func(*opendalReaderOptions, *byte)
		opt    func(string) WithReaderFn
	}{
		"version":          {func(ffi *bindings) *func(*opendalReaderOptions, *byte) { return &ffi.cReaderOptionsSetVersion }, ReaderWithVersion},
		"if_match":         {func(ffi *bindings) *func(*opendalReaderOptions, *byte) { return &ffi.cReaderOptionsSetIfMatch }, ReaderWithIfMatch},
		"if_none_match":    {func(ffi *bindings) *func(*opendalReaderOptions, *byte) { return &ffi.cReaderOptionsSetIfNoneMatch }, ReaderWithIfNoneMatch},
		"if_version_match": {func(ffi *bindings) *func(*opendalReaderOptions, *byte) { return &ffi.cReaderOptionsSetIfVersionMatch }, ReaderWithIfVersionMatch},
		"if_version_not_match": {func(ffi *bindings) *func(*opendalReaderOptions, *byte) {
			return &ffi.cReaderOptionsSetIfVersionNotMatch
		}, ReaderWithIfVersionNotMatch},
	} {
		for _, value := range []string{"a\x00b", "\xff"} {
			t.Run(fmt.Sprintf("%s/%q", name, value), func(t *testing.T) {
				cOpts := &opendalReaderOptions{}
				freed, setterCalled, readerCalled := 0, false, false
				ffi := &bindings{}
				ffi.cReaderOptionsNew = func() *opendalReaderOptions { return cOpts }
				ffi.cReaderOptionsFree = func(opts *opendalReaderOptions) {
					if opts != cOpts {
						t.Fatalf("freed reader options = %p, want %p", opts, cOpts)
					}
					freed++
				}
				*tc.target(ffi) = func(*opendalReaderOptions, *byte) {
					setterCalled = true
				}
				ffi.cOperatorReader = func(*opendalOperator, *byte, *opendalReaderOptions, *opendalCancelToken, **opendalReader) *opendalError {
					readerCalled = true
					return nil
				}

				op := &Operator{ffi: ffi, inner: newTestOperatorHandle()}
				r, err := op.Reader(context.Background(), "file", tc.opt(value))
				if err == nil || r != nil {
					t.Fatalf("Reader with %s %q = (%v, %v), want nil and error", name, value, r, err)
				}
				if setterCalled || readerCalled {
					t.Fatalf("C setter called: %v, reader called: %v; want neither", setterCalled, readerCalled)
				}
				if freed != 1 {
					t.Fatalf("reader options freed %d times, want 1", freed)
				}
			})
		}
	}
}

// TestWriteOptionsOnMemory writes to a memory operator with each write option
// through the live C library.
func TestWriteOptionsOnMemory(t *testing.T) {
	ctx := context.Background()
	requireLocalCLibrary(t)
	op, err := NewOperator("memory", OperatorOptions{"root": "/write-options"})
	if err != nil {
		t.Fatal(err)
	}
	defer op.Close()
	if _, err := op.Write(ctx, "file", []byte("previous contents")); err != nil {
		t.Fatal(err)
	}
	code := func(err error) ErrorCode {
		var opendalErr *Error
		if !errors.As(err, &opendalErr) {
			t.Fatalf("error %v is not an *Error", err)
		}
		return opendalErr.Code()
	}
	// The errors of Operator.Writer, of its two writes, and of Close.
	writer := func(path string, opts ...WithWriteFn) [4]error {
		w, err := op.Writer(ctx, path, opts...)
		if err != nil {
			return [4]error{err}
		}
		_, first := w.Write([]byte("01234"))
		_, second := w.Write([]byte("56789"))
		_, closeErr := w.Close(ctx)
		return [4]error{nil, first, second, closeErr}
	}

	// Memory supports these write options, including empty header values.
	for _, tc := range []struct {
		name string
		opts []WithWriteFn
		meta map[string]string
	}{
		{"none", nil, nil},
		{"chunk_concurrent", []WithWriteFn{WriteWithChunk(3), WriteWithConcurrent(2)}, nil},
		{"strings", []WithWriteFn{
			WriteWithCacheControl("max-age=60"), WriteWithContentType("text/plain"),
			WriteWithContentDisposition("attachment"), WriteWithContentEncoding("identity"),
		}, nil},
		{"user_metadata", []WithWriteFn{WriteWithUserMetadata(map[string]string{"a": "1", "b": "2"})}, map[string]string{"a": "1", "b": "2"}},
		{"empty_map_clears_user_metadata", []WithWriteFn{
			WriteWithUserMetadata(map[string]string{"a": "1"}),
			WriteWithUserMetadata(map[string]string{}),
		}, nil},
		{"zero_values", []WithWriteFn{
			WriteWithAppend(false), WriteWithCacheControl(""), WriteWithContentType(""),
			WriteWithContentDisposition(""), WriteWithContentEncoding(""),
			WriteWithIfNotExists(false), WriteWithConcurrent(0),
			WriteWithChunk(0), WriteWithUserMetadata(map[string]string{}),
		}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if errs := writer(tc.name, tc.opts...); errs != [4]error{} {
				t.Fatalf("Writer(%s) errors %v, want none", tc.name, errs)
			}
			data, err := op.Read(ctx, tc.name)
			if err != nil || string(data) != "0123456789" {
				t.Fatalf("Read(%s) = %q, %v", tc.name, data, err)
			}
			meta, err := op.Stat(ctx, tc.name)
			if err != nil {
				t.Fatal(err)
			}
			if got := meta.UserMetadata(); !reflect.DeepEqual(got, tc.meta) {
				t.Fatalf("Stat(%s).UserMetadata() = %v, want %v", tc.name, got, tc.meta)
			}
		})
	}

	t.Run("content_language", func(t *testing.T) {
		const path = "guide.txt"
		const languages = "fr-CA, en"
		meta, err := op.Write(ctx, path, []byte("guide"), WriteWithContentLanguage(languages))
		if err != nil {
			t.Fatal(err)
		}
		assertOptionalString(t, "Write.ContentLanguage", meta.ContentLanguage, languages)
		if errs := writer(path, WriteWithContentLanguage("")); errs != [4]error{} {
			t.Fatalf("Writer(%s) errors %v, want none", path, errs)
		}
		meta, err = op.Stat(ctx, path)
		if err != nil {
			t.Fatal(err)
		}
		assertOptionalString(t, "Stat.ContentLanguage", meta.ContentLanguage, "")
		meta, err = op.Write(ctx, path, []byte("updated"))
		if err != nil {
			t.Fatal(err)
		}
		if got, ok := meta.ContentLanguage(); ok {
			t.Fatalf("ContentLanguage() after overwrite = %q, want unset", got)
		}
	})

	// Memory rejects these options before accessing storage, even on a missing path.
	for _, tc := range []struct {
		name string
		opt  WithWriteFn
	}{
		{"expires", WriteWithExpires(time.Nanosecond)},
		{"zero_expires", WriteWithExpires(0)},
		{"append", WriteWithAppend(true)},
		{"if_match", WriteWithIfMatch(`"x"`)},
		{"empty_if_match", WriteWithIfMatch("")},
		{"if_none_match", WriteWithIfNoneMatch(`"x"`)},
		{"empty_if_none_match", WriteWithIfNoneMatch("")},
		{"if_version_match", WriteWithIfVersionMatch("v1")},
		{"empty_if_version_match", WriteWithIfVersionMatch("")},
		{"if_version_not_match", WriteWithIfVersionNotMatch("v2")},
		{"empty_if_version_not_match", WriteWithIfVersionNotMatch("")},
	} {
		for _, path := range []string{"file", "missing"} {
			t.Run(tc.name+"_"+path, func(t *testing.T) {
				if _, err := op.Write(ctx, path, []byte("x"), tc.opt); err == nil || code(err) != CodeUnsupported {
					t.Errorf("Write(%s) = %v, want CodeUnsupported", path, err)
				}
				if errs := writer(path, tc.opt); errs[0] == nil || code(errs[0]) != CodeUnsupported {
					t.Fatalf("Writer(%s) errors %v, want CodeUnsupported from Operator.Writer", path, errs)
				}
			})
		}
	}

	// Memory stat has neither a version nor an ETag. A non-nil result must
	// reach core even when it contains no usable identity.
	stat, err := op.Stat(ctx, "file")
	if err != nil {
		t.Fatal(err)
	}
	version, etag, weak := "v1", `"old"`, `W/"old"`
	oversized := strings.Repeat("x", 1<<16)
	for _, tc := range []struct {
		name     string
		meta     *Metadata
		explicit WithWriteFn
		want     ErrorCode
	}{
		{"stat", stat, nil, CodeConfigInvalid},
		{"weak", &Metadata{etag: &weak}, nil, CodeConfigInvalid},
		{"unsupported", &Metadata{etag: &etag}, nil, CodeUnsupported},
		{"etag_conflict", &Metadata{version: &version, etag: &etag}, WriteWithIfMatch(`"other"`), CodeConditionNotMatch},
		{"version_conflict", &Metadata{version: &version, etag: &weak}, WriteWithIfVersionMatch("v2"), CodeConditionNotMatch},
		{"oversized", &Metadata{version: &oversized}, nil, CodeConfigInvalid},
	} {
		t.Run("if_not_changed_"+tc.name, func(t *testing.T) {
			opt := WriteWithIfNotChanged(tc.meta)
			if _, err := op.Write(ctx, "file", []byte("x"), tc.explicit, opt); err == nil || code(err) != tc.want {
				t.Errorf("Write = %v, want error code %d", err, tc.want)
			}
			if errs := writer("file", opt, tc.explicit); errs[0] == nil || code(errs[0]) != tc.want {
				t.Errorf("Writer = %v, want error code %d on creation", errs, tc.want)
			}
		})
	}
	cleared := []WithWriteFn{WriteWithIfNotChanged(stat), WriteWithIfNotChanged(nil)}
	if _, err := op.Write(ctx, "cleared", []byte("x"), cleared...); err != nil {
		t.Fatal(err)
	}
	if errs := writer("cleared", cleared...); errs != [4]error{} {
		t.Fatalf("Writer after clearing if_not_changed = %v", errs)
	}

	for _, ttl := range []time.Duration{-1, -1 << 63} {
		if _, err := op.Write(ctx, "file", []byte("x"), WriteWithExpires(ttl)); err == nil || code(err) != CodeConfigInvalid {
			t.Errorf("Write with TTL %v = %v, want CodeConfigInvalid", ttl, err)
		}
		if errs := writer("file", WriteWithExpires(ttl)); errs[0] == nil || code(errs[0]) != CodeConfigInvalid {
			t.Errorf("Writer with TTL %v = %v, want CodeConfigInvalid on open", ttl, errs)
		}
	}

	if data, err := op.Read(ctx, "file"); err != nil || string(data) != "previous contents" {
		t.Fatalf("Read(file) after rejected writes = %q, %v, want previous contents", data, err)
	}

	// Operator.Writer does not access storage, so on memory an existing file
	// fails WriteWithIfNotExists when the Writer closes.
	if _, err := op.Write(ctx, "file", []byte("x"), WriteWithIfNotExists(true)); err == nil || code(err) != CodeConditionNotMatch {
		t.Fatalf("Write(file) with WriteWithIfNotExists = %v, want CodeConditionNotMatch", err)
	}
	if errs := writer("file", WriteWithIfNotExists(true)); errs[0] != nil || errs[1] != nil || errs[2] != nil || errs[3] == nil || code(errs[3]) != CodeConditionNotMatch {
		t.Fatalf("Writer(file) with WriteWithIfNotExists errors %v, want CodeConditionNotMatch from Close", errs)
	}
	if errs := writer("new", WriteWithIfNotExists(true)); errs != [4]error{} {
		t.Fatalf("Writer(new) with WriteWithIfNotExists errors %v, want none", errs)
	}
}

// TestWriteOptionsReachC checks the values passed to C, including empty strings
// and the default booleans. Zero counts and an empty map skip setters.
func TestWriteOptionsReachC(t *testing.T) {
	got := map[string]any{}
	ffi := &bindings{}
	ffi.cWriteOptionsNew = func() *opendalWriteOptions { return &opendalWriteOptions{} }
	for name, setter := range map[string]*func(*opendalWriteOptions, *byte){
		"cache_control":        &ffi.cWriteOptionsSetCacheControl,
		"content_type":         &ffi.cWriteOptionsSetContentType,
		"content_disposition":  &ffi.cWriteOptionsSetContentDisposition,
		"content_encoding":     &ffi.cWriteOptionsSetContentEncoding,
		"content_language":     &ffi.cWriteOptionsSetContentLanguage,
		"if_match":             &ffi.cWriteOptionsSetIfMatch,
		"if_none_match":        &ffi.cWriteOptionsSetIfNoneMatch,
		"if_version_match":     &ffi.cWriteOptionsSetIfVersionMatch,
		"if_version_not_match": &ffi.cWriteOptionsSetIfVersionNotMatch,
	} {
		*setter = func(_ *opendalWriteOptions, value *byte) {
			if value == nil {
				t.Fatalf("C setter %s got a null pointer", name)
			}
			got[name] = BytePtrToString(value)
		}
	}
	for name, setter := range map[string]*func(*opendalWriteOptions, bool){
		"append":        &ffi.cWriteOptionsSetAppend,
		"if_not_exists": &ffi.cWriteOptionsSetIfNotExists,
	} {
		*setter = func(_ *opendalWriteOptions, value bool) {
			got[name] = value
		}
	}
	for name, setter := range map[string]*func(*opendalWriteOptions, uint){
		"concurrent": &ffi.cWriteOptionsSetConcurrent,
		"chunk":      &ffi.cWriteOptionsSetChunk,
	} {
		*setter = func(_ *opendalWriteOptions, value uint) {
			got[name] = value
		}
	}
	ffi.cWriteOptionsSetExpires = func(_ *opendalWriteOptions, nanos uint64) {
		got["expires"] = nanos
	}
	ffi.cWriteOptionsSetUserMetadata = func(_ *opendalWriteOptions, pairs *opendalWriteUserMetadataPair, length uint) {
		metadata := map[string]string{}
		for _, pair := range unsafe.Slice(pairs, length) {
			metadata[BytePtrToString(pair.key)] = BytePtrToString(pair.value)
		}
		got["user_metadata"] = metadata
	}

	_, err := newOpendalWriteOptions(ffi, parseWriteOptions(
		WriteWithAppend(true),
		WriteWithCacheControl("max-age=60"),
		WriteWithContentType("text/plain"),
		WriteWithContentDisposition("attachment"),
		WriteWithContentEncoding("gzip"),
		WriteWithContentLanguage("fr-CA, en"),
		WriteWithUserMetadata(map[string]string{"a": "1", "b": "2"}),
		WriteWithIfMatch(`"m"`),
		WriteWithIfNoneMatch(`"n"`),
		WriteWithIfVersionMatch("v1"),
		WriteWithIfVersionNotMatch("v2"),
		WriteWithIfNotExists(true),
		WriteWithConcurrent(4),
		WriteWithChunk(1024),
		WriteWithExpires(1<<63-1),
	))
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"append":               true,
		"cache_control":        "max-age=60",
		"content_type":         "text/plain",
		"content_disposition":  "attachment",
		"content_encoding":     "gzip",
		"content_language":     "fr-CA, en",
		"expires":              uint64(1<<63 - 1),
		"user_metadata":        map[string]string{"a": "1", "b": "2"},
		"if_match":             `"m"`,
		"if_none_match":        `"n"`,
		"if_version_match":     "v1",
		"if_version_not_match": "v2",
		"if_not_exists":        true,
		"concurrent":           uint(4),
		"chunk":                uint(1024),
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("C setters got %v, want %v", got, want)
	}

	clear(got)
	_, err = newOpendalWriteOptions(ffi, parseWriteOptions(
		WriteWithCacheControl(""),
		WriteWithContentType(""),
		WriteWithContentDisposition(""),
		WriteWithContentEncoding(""),
		WriteWithContentLanguage(""),
		WriteWithUserMetadata(map[string]string{}),
		WriteWithIfMatch(`"x"`),
		WriteWithIfMatch(""),
		WriteWithIfNoneMatch(""),
		WriteWithIfVersionMatch(""),
		WriteWithIfVersionNotMatch(""),
		WriteWithConcurrent(0),
		WriteWithChunk(0),
		WriteWithExpires(time.Second),
		WriteWithExpires(0),
	))
	want = map[string]any{
		"append": false, "if_not_exists": false, "expires": uint64(0),
		"cache_control": "", "content_type": "", "content_disposition": "", "content_encoding": "",
		"content_language": "", "if_match": "", "if_none_match": "",
		"if_version_match": "", "if_version_not_match": "",
	}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("zero options reached C setters %v, err %v, want %v", got, err, want)
	}

	clear(got)
	_, err = newOpendalWriteOptions(ffi, parseWriteOptions())
	want = map[string]any{"append": false, "if_not_exists": false}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("default options reached C setters %v, err %v, want %v", got, err, want)
	}
}

// TestWriteOptionsRejectInvalidStrings covers the error path of each write
// string option and of a user metadata key or value: a string that C cannot
// take fails Operator.Write before any later C setter or the C write runs,
// and frees the C options once.
func TestWriteOptionsRejectInvalidStrings(t *testing.T) {
	options := map[string]func(string) WithWriteFn{
		"cache_control":        WriteWithCacheControl,
		"content_type":         WriteWithContentType,
		"content_disposition":  WriteWithContentDisposition,
		"content_encoding":     WriteWithContentEncoding,
		"content_language":     WriteWithContentLanguage,
		"if_match":             WriteWithIfMatch,
		"if_none_match":        WriteWithIfNoneMatch,
		"if_version_match":     WriteWithIfVersionMatch,
		"if_version_not_match": WriteWithIfVersionNotMatch,
		"user_metadata_key": func(key string) WithWriteFn {
			return WriteWithUserMetadata(map[string]string{key: "v"})
		},
		"user_metadata_value": func(value string) WithWriteFn {
			return WriteWithUserMetadata(map[string]string{"k": value})
		},
	}
	for name, opt := range options {
		for _, value := range []string{"a\x00b", "\xff"} {
			t.Run(fmt.Sprintf("%s/%q", name, value), func(t *testing.T) {
				cOpts := &opendalWriteOptions{}
				freed, setterCalled, writeCalled := 0, false, false
				ffi := &bindings{}
				ffi.cWriteOptionsNew = func() *opendalWriteOptions { return cOpts }
				ffi.cWriteOptionsFree = func(opts *opendalWriteOptions) {
					if opts != cOpts {
						t.Fatalf("freed write options = %p, want %p", opts, cOpts)
					}
					freed++
				}
				ffi.cWriteOptionsSetAppend = func(*opendalWriteOptions, bool) {}
				ffi.cWriteOptionsSetIfNotExists = func(*opendalWriteOptions, bool) {}
				for _, setter := range []*func(*opendalWriteOptions, *byte){
					&ffi.cWriteOptionsSetCacheControl, &ffi.cWriteOptionsSetContentType,
					&ffi.cWriteOptionsSetContentDisposition, &ffi.cWriteOptionsSetContentEncoding,
					&ffi.cWriteOptionsSetContentLanguage,
					&ffi.cWriteOptionsSetIfMatch, &ffi.cWriteOptionsSetIfNoneMatch,
					&ffi.cWriteOptionsSetIfVersionMatch, &ffi.cWriteOptionsSetIfVersionNotMatch,
				} {
					*setter = func(*opendalWriteOptions, *byte) {
						setterCalled = true
					}
				}
				ffi.cWriteOptionsSetUserMetadata = func(*opendalWriteOptions, *opendalWriteUserMetadataPair, uint) {
					setterCalled = true
				}
				ffi.cOperatorWriteWithMetadata = func(*opendalOperator, *byte, *opendalBytes, *opendalWriteOptions, *opendalCancelToken, **opendalMetadata) *opendalError {
					writeCalled = true
					return nil
				}

				op := &Operator{ffi: ffi, inner: newTestOperatorHandle()}
				meta, err := op.Write(context.Background(), "file", []byte("x"), opt(value))
				if err == nil || meta != nil {
					t.Fatalf("Write with %s %q = (%v, %v), want nil and error", name, value, meta, err)
				}
				if setterCalled || writeCalled {
					t.Fatalf("C setter called: %v, write called: %v; want neither", setterCalled, writeCalled)
				}
				if freed != 1 {
					t.Fatalf("write options freed %d times, want 1", freed)
				}
			})
		}
	}
}

// TestCopyOptionsOnFs copies on fs through the live C library, because
// memory has no copy. fs advertises copy without conditions, source
// versions, or segmented copy.
func TestCopyOptionsOnFs(t *testing.T) {
	ctx := context.Background()
	requireLocalCLibrary(t)
	op, err := NewOperator("fs", OperatorOptions{"root": t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer op.Close()
	if _, err := op.Write(ctx, "file", []byte("0123456789")); err != nil {
		t.Fatal(err)
	}
	code := func(err error) ErrorCode {
		var opendalErr *Error
		if !errors.As(err, &opendalErr) {
			t.Fatalf("error %v is not an *Error", err)
		}
		return opendalErr.Code()
	}
	// The errors of Operator.Copier and of driving the Copier to the end.
	copier := func(src, dest string, opts ...WithCopyFn) [2]error {
		c, err := op.Copier(ctx, src, dest, opts...)
		if err != nil {
			return [2]error{err}
		}
		defer func() {
			if err := c.Close(); err != nil {
				t.Errorf("Copier.Close() = %v", err)
			}
		}()
		for {
			_, ok, err := c.Next(ctx)
			if err != nil || !ok {
				return [2]error{nil, err}
			}
		}
	}

	if _, err := op.Write(ctx, "live", []byte("old")); err != nil {
		t.Fatal(err)
	}
	meta, err := op.Stat(ctx, "live")
	if err != nil {
		t.Fatal(err)
	}
	weak, etag, version := `W/"old"`, `"old"`, "v1"
	for _, tc := range []struct {
		name string
		opts []WithCopyFn
		want ErrorCode
	}{
		{"no_identity", []WithCopyFn{CopyWithIfNotChanged(meta)}, CodeConfigInvalid},
		{"weak_etag", []WithCopyFn{CopyWithIfNotChanged(&Metadata{etag: &weak})}, CodeConfigInvalid},
		{"unsupported", []WithCopyFn{CopyWithIfNotChanged(&Metadata{etag: &etag})}, CodeUnsupported},
		{"etag_conflict", []WithCopyFn{CopyWithIfNotChanged(&Metadata{version: &version, etag: &etag}), CopyWithIfMatch(`"new"`)}, CodeConditionNotMatch},
		{"version_conflict", []WithCopyFn{CopyWithIfNotChanged(&Metadata{version: &version}), CopyWithIfVersionMatch("v2")}, CodeConditionNotMatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := op.Copy(ctx, "file", "live", tc.opts...); err == nil || code(err) != tc.want {
				t.Fatalf("Copy = %v, want %v", err, tc.want)
			}
			if errs := copier("file", "live", tc.opts...); errs[0] == nil || code(errs[0]) != tc.want {
				t.Fatalf("Copier = %v, want %v on creation", errs, tc.want)
			}
			if data, err := op.Read(ctx, "live"); err != nil || string(data) != "old" {
				t.Fatalf("Read(live) = %q, %v, want old", data, err)
			}
		})
	}

	// fs cannot split a copy, so it ignores chunk and concurrent, and a hint
	// that matches the source changes nothing. Zero values leave options
	// unset.
	for _, tc := range []struct {
		name string
		opts []WithCopyFn
	}{
		{"clear_condition", []WithCopyFn{CopyWithIfNotChanged(meta), CopyWithIfNotChanged(nil)}},
		{"unset_metadata", []WithCopyFn{
			CopyWithUserMetadata(map[string]string{"channel": "stable"}), CopyWithUserMetadata(nil),
		}},
		{"execution", []WithCopyFn{CopyWithChunk(3), CopyWithConcurrent(4), CopyWithSourceContentLengthHint(10)}},
		{"zero_values", []WithCopyFn{
			CopyWithIfNotExists(false), CopyWithConcurrent(0), CopyWithChunk(0),
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := op.Copy(ctx, "file", tc.name, tc.opts...); err != nil {
				t.Fatalf("Copy(%s) = %v, want nil", tc.name, err)
			}
			if errs := copier("file", tc.name+"_copier", tc.opts...); errs != [2]error{} {
				t.Fatalf("Copier(%s) errors %v, want none", tc.name, errs)
			}
			for _, path := range []string{tc.name, tc.name + "_copier"} {
				data, err := op.Read(ctx, path)
				if err != nil || string(data) != "0123456789" {
					t.Fatalf("Read(%s) = %q, %v", path, data, err)
				}
			}
		})
	}

	for name, option := range map[string]WithCopyFn{
		"content_type":        CopyWithContentType("text/html"),
		"content_language":    CopyWithContentLanguage("fr-CA"),
		"user_metadata":       CopyWithUserMetadata(map[string]string{"channel": "stable"}),
		"empty_user_metadata": CopyWithUserMetadata(map[string]string{}),
	} {
		if err := op.Copy(ctx, "file", "dest", option); err == nil || code(err) != CodeConfigInvalid {
			t.Fatalf("Copy with %s and no replacement = %v, want CodeConfigInvalid", name, err)
		}
		if errs := copier("file", "dest", option); errs[0] == nil || code(errs[0]) != CodeConfigInvalid {
			t.Fatalf("Copier with %s and no replacement = %v, want CodeConfigInvalid", name, errs)
		}
		if err := op.Copy(ctx, "file", "dest", CopyWithReplaceMetadata(true), option); err == nil || code(err) != CodeUnsupported {
			t.Fatalf("Copy with %s on fs = %v, want CodeUnsupported", name, err)
		}
	}

	// fs advertises none of these options, so
	// each fails Operator.Copy and Operator.Copier before storage is
	// accessed, even for a missing source.
	for _, tc := range []struct {
		name string
		opt  WithCopyFn
	}{
		{"if_not_exists", CopyWithIfNotExists(true)},
		{"if_match", CopyWithIfMatch(`"x"`)},
		{"empty_if_match", CopyWithIfMatch("")},
		{"if_none_match", CopyWithIfNoneMatch("\"b\"")},
		{"empty_if_none_match", CopyWithIfNoneMatch("")},
		{"if_version_match", CopyWithIfVersionMatch("v2")},
		{"empty_if_version_match", CopyWithIfVersionMatch("")},
		{"if_version_not_match", CopyWithIfVersionNotMatch("v3")},
		{"empty_if_version_not_match", CopyWithIfVersionNotMatch("")},
		{"source_version", CopyWithSourceVersion("v1")},
		{"empty_source_version", CopyWithSourceVersion("")},
		{"replace_metadata", CopyWithReplaceMetadata(true)},
	} {
		for _, src := range []string{"file", "missing"} {
			t.Run(tc.name+"_"+src, func(t *testing.T) {
				if err := op.Copy(ctx, src, "dest", tc.opt); err == nil || code(err) != CodeUnsupported {
					t.Errorf("Copy(%s) = %v, want CodeUnsupported", src, err)
				}
				if errs := copier(src, "dest", tc.opt); errs[0] == nil || code(errs[0]) != CodeUnsupported {
					t.Fatalf("Copier(%s) errors %v, want CodeUnsupported from Operator.Copier", src, errs)
				}
			})
		}
	}
	if _, err := op.Stat(ctx, "dest"); err == nil || code(err) != CodeNotFound {
		t.Fatalf("Stat(dest) = %v, want CodeNotFound", err)
	}

	// Without a condition, a missing source fails the copy with
	// CodeNotFound. Operator.Copier does not access storage, so the Copier
	// fails on its first step.
	if err := op.Copy(ctx, "missing", "dest", CopyWithConcurrent(2)); err == nil || code(err) != CodeNotFound {
		t.Fatalf("Copy(missing) = %v, want CodeNotFound", err)
	}
	if errs := copier("missing", "dest", CopyWithConcurrent(2)); errs[0] != nil || errs[1] == nil || code(errs[1]) != CodeNotFound {
		t.Fatalf("Copier(missing) errors %v, want CodeNotFound from Next", errs)
	}
}

// TestCopyOptionsReachC checks the values passed to C, including empty strings
// and the default boolean. Zero counts skip setters. The strings that C borrows
// are returned to keep alive.
func TestCopyOptionsReachC(t *testing.T) {
	got := map[string]any{}
	ffi := &bindings{}
	ffi.cCopyOptionsNew = func() *opendalCopyOptions { return &opendalCopyOptions{} }
	for name, setter := range map[string]*func(*opendalCopyOptions, *byte){
		"if_match":             &ffi.cCopyOptionsSetIfMatch,
		"if_none_match":        &ffi.cCopyOptionsSetIfNoneMatch,
		"if_version_match":     &ffi.cCopyOptionsSetIfVersionMatch,
		"if_version_not_match": &ffi.cCopyOptionsSetIfVersionNotMatch,
		"content_type":         &ffi.cCopyOptionsSetContentType,
		"content_language":     &ffi.cCopyOptionsSetContentLanguage,
		"source_version":       &ffi.cCopyOptionsSetSourceVersion,
	} {
		*setter = func(_ *opendalCopyOptions, value *byte) {
			if value == nil {
				t.Fatalf("C setter %s got a null pointer", name)
			}
			got[name] = BytePtrToString(value)
		}
	}
	ffi.cCopyOptionsSetIfNotExists = func(_ *opendalCopyOptions, value bool) {
		got["if_not_exists"] = value
	}
	ffi.cCopyOptionsSetUserMetadata = func(_ *opendalCopyOptions, pairs *opendalWriteUserMetadataPair, length uint) {
		if pairs == nil {
			t.Fatal("a supplied map requires a non-NULL pointer")
		}
		metadata := map[string]string{}
		for _, pair := range unsafe.Slice(pairs, length) {
			metadata[BytePtrToString(pair.key)] = BytePtrToString(pair.value)
		}
		got["user_metadata"] = metadata
	}
	ffi.cCopyOptionsSetReplaceMetadata = func(_ *opendalCopyOptions, value bool) {
		got["replace_metadata"] = value
	}
	ffi.cCopyOptionsSetSourceContentLengthHint = func(_ *opendalCopyOptions, value uint64) {
		got["source_content_length_hint"] = value
	}
	for name, setter := range map[string]*func(*opendalCopyOptions, uint){
		"concurrent": &ffi.cCopyOptionsSetConcurrent,
		"chunk":      &ffi.cCopyOptionsSetChunk,
	} {
		*setter = func(_ *opendalCopyOptions, value uint) {
			got[name] = value
		}
	}

	_, err := newOpendalCopyOptions(ffi, parseCopyOptions(
		CopyWithIfNotExists(true),
		CopyWithIfMatch(`"m"`),
		CopyWithIfNoneMatch("\"b\""),
		CopyWithIfVersionMatch("v2"),
		CopyWithIfVersionNotMatch("v3"),
		CopyWithContentType("text/html"),
		CopyWithContentLanguage("fr-CA"),
		CopyWithUserMetadata(map[string]string{"channel": "stable", "release": "2026.12"}),
		CopyWithSourceVersion("v1"),
		CopyWithSourceContentLengthHint(4096),
		CopyWithConcurrent(4),
		CopyWithChunk(1024),
		CopyWithReplaceMetadata(true),
	))
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"if_not_exists":              true,
		"if_match":                   `"m"`,
		"if_none_match":              "\"b\"",
		"if_version_match":           "v2",
		"if_version_not_match":       "v3",
		"content_type":               "text/html",
		"content_language":           "fr-CA",
		"source_version":             "v1",
		"replace_metadata":           true,
		"user_metadata":              map[string]string{"channel": "stable", "release": "2026.12"},
		"source_content_length_hint": uint64(4096),
		"concurrent":                 uint(4),
		"chunk":                      uint(1024),
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("C setters got %v, want %v", got, want)
	}

	clear(got)
	_, err = newOpendalCopyOptions(ffi, parseCopyOptions(
		CopyWithIfMatch(""),
		CopyWithIfNoneMatch(""),
		CopyWithIfVersionMatch(""),
		CopyWithIfVersionNotMatch(""),
		CopyWithContentType(""),
		CopyWithContentLanguage(""),
		CopyWithUserMetadata(map[string]string{}),
		CopyWithSourceVersion(""),
		CopyWithConcurrent(0),
		CopyWithChunk(0),
	))
	want = map[string]any{"if_not_exists": false, "replace_metadata": false, "if_match": "", "source_version": "",
		"if_none_match": "", "if_version_match": "", "if_version_not_match": "",
		"user_metadata": map[string]string{},
		"content_type":  "", "content_language": "",
	}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("zero options reached C setters %v, err %v, want %v", got, err, want)
	}

	clear(got)
	_, err = newOpendalCopyOptions(ffi, parseCopyOptions())
	want = map[string]any{"if_not_exists": false, "replace_metadata": false}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("default options reached C setters %v, err %v, want %v", got, err, want)
	}
}

// TestCopyOptionsRejectInvalidStrings covers the error path of each copy
// string option: a string that C cannot take fails Operator.Copy and
// Operator.Copier before any later C setter or the C copy runs, and frees
// the C options once.
func TestCopyOptionsRejectInvalidStrings(t *testing.T) {
	options := map[string]func(string) WithCopyFn{
		"if_match":             CopyWithIfMatch,
		"if_none_match":        CopyWithIfNoneMatch,
		"if_version_match":     CopyWithIfVersionMatch,
		"if_version_not_match": CopyWithIfVersionNotMatch,
		"content_type":         CopyWithContentType,
		"content_language":     CopyWithContentLanguage,
		"source_version":       CopyWithSourceVersion,
		"user_metadata_key": func(key string) WithCopyFn {
			return CopyWithUserMetadata(map[string]string{key: "v"})
		},
		"user_metadata_value": func(value string) WithCopyFn {
			return CopyWithUserMetadata(map[string]string{"k": value})
		},
	}
	for name, opt := range options {
		for _, value := range []string{"a\x00b", "\xff"} {
			t.Run(fmt.Sprintf("%s/%q", name, value), func(t *testing.T) {
				cOpts := &opendalCopyOptions{}
				freed, setterCalled, copyCalled := 0, false, false
				ffi := &bindings{}
				ffi.cCopyOptionsNew = func() *opendalCopyOptions { return cOpts }
				ffi.cCopyOptionsFree = func(opts *opendalCopyOptions) {
					if opts != cOpts {
						t.Fatalf("freed copy options = %p, want %p", opts, cOpts)
					}
					freed++
				}
				ffi.cCopyOptionsSetIfNotExists = func(*opendalCopyOptions, bool) {}
				for _, setter := range []*func(*opendalCopyOptions, *byte){
					&ffi.cCopyOptionsSetIfNoneMatch, &ffi.cCopyOptionsSetIfVersionMatch, &ffi.cCopyOptionsSetIfVersionNotMatch,
					&ffi.cCopyOptionsSetContentType, &ffi.cCopyOptionsSetContentLanguage,
					&ffi.cCopyOptionsSetIfMatch, &ffi.cCopyOptionsSetSourceVersion,
				} {
					*setter = func(*opendalCopyOptions, *byte) {
						setterCalled = true
					}
				}
				ffi.cCopyOptionsSetUserMetadata = func(*opendalCopyOptions, *opendalWriteUserMetadataPair, uint) {
					setterCalled = true
				}
				ffi.cCopyOptionsSetConcurrent = func(*opendalCopyOptions, uint) {
					setterCalled = true
				}
				ffi.cOperatorCopy = func(*opendalOperator, *byte, *byte, *opendalCopyOptions, *opendalCancelToken) *opendalError {
					copyCalled = true
					return nil
				}
				ffi.cOperatorCopier = func(*opendalOperator, *byte, *byte, *opendalCopyOptions, *opendalCancelToken, **opendalCopier) *opendalError {
					copyCalled = true
					return nil
				}

				op := &Operator{ffi: ffi, inner: newTestOperatorHandle()}
				if err := op.Copy(context.Background(), "a", "b", opt(value), CopyWithConcurrent(2)); err == nil {
					t.Fatalf("Copy with %s %q = nil, want error", name, value)
				}
				if copier, err := op.Copier(context.Background(), "a", "b", opt(value), CopyWithConcurrent(2)); err == nil || copier != nil {
					t.Fatalf("Copier with %s %q = (%v, %v), want nil and error", name, value, copier, err)
				}
				if setterCalled || copyCalled {
					t.Fatalf("C setter called: %v, copy called: %v; want neither", setterCalled, copyCalled)
				}
				if freed != 2 {
					t.Fatalf("copy options freed %d times, want once per call", freed)
				}
			})
		}
	}
}
