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
	"net/http"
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
	_ func(*Operator, context.Context, *DeleterOptions) (*Deleter, error) = (*Operator).DeleterWith
	_ func(*Operator, context.Context) (*Deleter, error)                  = (*Operator).Deleter
	_ func(*Operator, context.Context, func(*Deleter) error) error        = (*Operator).WithDeleter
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
	_ func(prefetch uint) WithReaderFn            = ReaderWithPrefetch
)

var (
	_ func(*Operator, context.Context, string, []byte) (*Metadata, error)                           = (*Operator).Write
	_ func(*Operator, context.Context, string, []byte, *WriteOptions) (*Metadata, error)            = (*Operator).WriteWith
	_ func(*Operator, context.Context, string) (*Writer, error)                                     = (*Operator).Writer
	_ func(*Operator, context.Context, string, *WriteOptions) (*Writer, error)                      = (*Operator).WriterWith
	_ func(*Operator, context.Context, string, time.Duration) (*http.Request, error)                = (*Operator).PresignWrite
	_ func(*Operator, context.Context, string, time.Duration, *WriteOptions) (*http.Request, error) = (*Operator).PresignWriteWith
)

var (
	_ func(*Operator, context.Context, string, string) error                          = (*Operator).Copy
	_ func(*Operator, context.Context, string, string, *CopyOptions) error            = (*Operator).CopyWith
	_ func(*Operator, context.Context, string, string) (*Copier, error)               = (*Operator).Copier
	_ func(*Operator, context.Context, string, string, *CopyOptions) (*Copier, error) = (*Operator).CopierWith
)

var (
	_ func(*Operator, context.Context, string, string) error                 = (*Operator).Rename
	_ func(*Operator, context.Context, string, string, *RenameOptions) error = (*Operator).RenameWith
	_ func(*Operator, context.Context, string) error                         = (*Operator).Restore
	_ func(*Operator, context.Context, string, *RestoreOptions) error        = (*Operator).RestoreWith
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

func checkOptionFields(t *testing.T, typ reflect.Type, want ...string) {
	t.Helper()
	prefix := strings.TrimSuffix(typ.Name(), "Options") + "With"
	if funcs := exportedFuncs(t, prefix); len(funcs) != 0 {
		t.Fatalf("unexpected %s constructors: %v", typ, funcs)
	}
	var fields []string
	for _, field := range reflect.VisibleFields(typ) {
		if field.IsExported() {
			fields = append(fields, field.Name)
		}
	}
	slices.Sort(fields)
	if !slices.Equal(fields, want) {
		t.Fatalf("exported %s fields = %v, want %v", typ, fields, want)
	}
}

func TestDeleterOptionsExportedSet(t *testing.T) {
	checkOptionFields(t, reflect.TypeFor[DeleterOptions](), "Concurrent")
}

// TestReadOptionsExportedSet fails when the generator adds or drops a read
// option.
func TestReadOptionsExportedSet(t *testing.T) {
	options := exportedFuncs(t, "ReadWith")
	want := []string{
		"ReadWithChunk", "ReadWithConcurrent", "ReadWithContentLengthHint",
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
		"ReaderWithChunk", "ReaderWithConcurrent", "ReaderWithContentLengthHint",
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
	checkOptionFields(t, reflect.TypeFor[WriteOptions](),
		"Append", "CacheControl", "Checksum", "Chunk", "Concurrent", "ContentDisposition", "ContentEncoding", "ContentLanguage", "ContentType", "Expires",
		"IfMatch", "IfNoneMatch", "IfNotChanged", "IfNotExists", "IfVersionMatch", "IfVersionNotMatch",
		"UserMetadata",
	)
}

func TestCopyOptionsExportedSet(t *testing.T) {
	checkOptionFields(t, reflect.TypeFor[CopyOptions](),
		"CacheControl", "Chunk", "Concurrent", "ContentDisposition", "ContentEncoding", "ContentLanguage", "ContentType",
		"IfMatch", "IfNoneMatch", "IfNotChanged", "IfNotExists", "IfVersionMatch", "IfVersionNotMatch",
		"ReplaceMetadata", "SourceContentLengthHint", "SourceVersion", "UserMetadata",
	)
}

func TestRenameOptionsExportedSet(t *testing.T) {
	checkOptionFields(t, reflect.TypeFor[RenameOptions](), "IfNotExists")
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
		opts *RenameOptions
	}{
		{"omitted", nil},
		{"explicit-false", &RenameOptions{IfNotExists: false}},
	} {
		if _, err := op.Write(ctx, tc.src, []byte(tc.src)); err != nil {
			t.Fatal(err)
		}
		if err := op.RenameWith(ctx, tc.src, "dest", tc.opts); err != nil {
			t.Fatal(err)
		}
		if data, err := op.Read(ctx, "dest"); err != nil || string(data) != tc.src {
			t.Fatalf("Read(dest) = %q, %v, want %q", data, err, tc.src)
		}
	}
	if _, err := op.Write(ctx, "source", []byte("replacement")); err != nil {
		t.Fatal(err)
	}
	opts := &RenameOptions{IfNotExists: true}
	err = op.RenameWith(ctx, "source", "dest", opts)
	var opErr *Error
	want := CodeConditionNotMatch
	if !op.Info().GetCapability().RenameWithIfNotExists() {
		want = CodeUnsupported
	}
	if !errors.As(err, &opErr) || opErr.Code() != want {
		t.Fatalf("conditional rename = %v, want code %v", err, want)
	}
	opts.IfNotExists = false
	if err := op.RenameWith(ctx, "source", "dest", opts); err != nil {
		t.Fatal(err)
	}
	if data, err := op.Read(ctx, "dest"); err != nil || string(data) != "replacement" {
		t.Fatalf("Read(dest) = %q, %v, want replacement", data, err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	err = op.RenameWith(cancelled, "dest", "other", &RenameOptions{IfNotExists: true})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("RenameWith = %v, want context.Canceled", err)
	}
}

func TestRestoreOptionsExportedSet(t *testing.T) {
	checkOptionFields(t, reflect.TypeFor[RestoreOptions](), "IfNotExists", "Version")
}

func TestRestoreOptionsReachC(t *testing.T) {
	ffi := &bindings{}
	op := &Operator{ffi: ffi, inner: &opendalOperator{}}
	var calls []string
	ffi.cRestoreOptionsNew = func() *opendalRestoreOptions { return &opendalRestoreOptions{} }
	ffi.cRestoreOptionsSetVersion = func(_ *opendalRestoreOptions, v *byte) {
		calls = append(calls, "version="+BytePtrToString(v))
	}
	ffi.cRestoreOptionsSetIfNotExists = func(_ *opendalRestoreOptions, v bool) {
		if v {
			calls = append(calls, "if-not-exists")
		}
	}
	ffi.cOperatorRestore = func(_ *opendalOperator, _ *byte, opts *opendalRestoreOptions, _ *opendalCancelToken) *opendalError {
		if opts == nil {
			calls = append(calls, "default")
		} else {
			calls = append(calls, "restore")
		}
		return nil
	}
	ffi.cRestoreOptionsFree = func(*opendalRestoreOptions) { calls = append(calls, "free") }

	for _, tc := range []struct {
		opts *RestoreOptions
		want []string
	}{
		{nil, []string{"default"}},
		{&RestoreOptions{}, []string{"restore", "free"}},
		{&RestoreOptions{Version: new("")}, []string{"version=", "restore", "free"}},
		{&RestoreOptions{Version: new("v1"), IfNotExists: true}, []string{"version=v1", "if-not-exists", "restore", "free"}},
	} {
		calls = nil
		if err := op.RestoreWith(context.Background(), "file", tc.opts); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(calls, tc.want) {
			t.Fatalf("restore calls = %v, want %v", calls, tc.want)
		}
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
		opts *RestoreOptions
		want ErrorCode
	}{
		{"default", nil, CodeUnsupported},
		{"zero value", &RestoreOptions{}, CodeUnsupported},
		{"oversized version", &RestoreOptions{Version: new(strings.Repeat("x", 1<<16))}, CodeConfigInvalid},
		{"missing version", &RestoreOptions{IfNotExists: true}, CodeConfigInvalid},
		{"version", &RestoreOptions{Version: new("v1"), IfNotExists: true}, CodeUnsupported},
		{"explicit empty version", &RestoreOptions{Version: new(""), IfNotExists: true}, CodeUnsupported},
	} {
		err := op.RestoreWith(t.Context(), "file", tc.opts)
		var opErr *Error
		if !errors.As(err, &opErr) || opErr.Code() != tc.want {
			t.Errorf("Restore(%s) = %v, want code %v", tc.name, err, tc.want)
		}
	}
	if err := op.RestoreWith(t.Context(), "file", &RestoreOptions{Version: new("\xff")}); !errors.Is(err, errInvalidUTF8) {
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

	// Both recursive spellings preserve sibling paths.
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
	write("a", "a/x")
	if err := op.Delete(ctx, "a", DeleteWithRecursive(true)); err != nil {
		t.Fatal(err)
	}
	if exists("a") || exists("a/x") || !exists("ab/z") {
		t.Fatal("Delete(a) with recursive must remove a and a/x and keep ab/z")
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

// TestDeleteOptionsReachC checks the values passed to C, including the
// distinction between an empty version and an omitted version.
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

	// Memory ignores the response overrides outside presign. A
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
		{"chunk_concurrent", "file", []WithReadFn{ReadWithChunk(3), ReadWithConcurrent(4)}, "0123456789abcdef"},
		{"content_length_hint", "file", []WithReadFn{ReadWithChunk(4), ReadWithContentLengthHint(8)}, "01234567"},
		{"overrides", "file", []WithReadFn{
			ReadWithOverrideContentType("text/plain"),
			ReadWithOverrideCacheControl("no-cache"),
			ReadWithOverrideContentDisposition("attachment"),
		}, "0123456789abcdef"},
		{"zero_values", "file", []WithReadFn{
			ReadWithConcurrent(0), ReadWithChunk(0),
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

	// A chunked reader trusts the content length hint.
	for _, tc := range []struct {
		name string
		opts []WithReaderFn
		want string
	}{
		{"none", nil, "0123456789abcdef"},
		{"chunk_concurrent_prefetch", []WithReaderFn{
			ReaderWithChunk(3), ReaderWithConcurrent(4), ReaderWithPrefetch(2),
		}, "0123456789abcdef"},
		{"content_length_hint", []WithReaderFn{ReaderWithChunk(4), ReaderWithContentLengthHint(8)}, "01234567"},
		{"zero_values", []WithReaderFn{
			ReaderWithConcurrent(0), ReaderWithChunk(0), ReaderWithPrefetch(0),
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
		{"concurrent_prefetch", []WithReaderFn{ReaderWithConcurrent(4), ReaderWithPrefetch(2)}, false},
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
	writer := func(path string, opts *WriteOptions) [4]error {
		w, err := op.WriterWith(ctx, path, opts)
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
		opts *WriteOptions
		meta map[string]string
	}{
		{"none", nil, nil},
		{"chunk_concurrent", &WriteOptions{Chunk: 3, Concurrent: 2}, nil},
		{"strings", &WriteOptions{
			CacheControl: new("max-age=60"), ContentType: new("text/plain"),
			ContentDisposition: new("attachment"), ContentEncoding: new("identity"),
		}, nil},
		{"user_metadata", &WriteOptions{UserMetadata: map[string]string{"a": "1", "b": "2"}}, map[string]string{"a": "1", "b": "2"}},
		{"empty_map_clears_user_metadata", &WriteOptions{
			UserMetadata: map[string]string{},
		}, nil},
		{"zero_values", &WriteOptions{
			Append: false, CacheControl: new(""), ContentType: new(""),
			ContentDisposition: new(""), ContentEncoding: new(""),
			IfNotExists: false, Concurrent: 0,
			Chunk: 0, UserMetadata: map[string]string{},
		}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if errs := writer(tc.name, tc.opts); errs != [4]error{} {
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
		meta, err := op.WriteWith(ctx, path, []byte("guide"), &WriteOptions{ContentLanguage: new(languages)})
		if err != nil {
			t.Fatal(err)
		}
		assertOptionalString(t, "Write.ContentLanguage", meta.ContentLanguage, languages)
		if errs := writer(path, &WriteOptions{ContentLanguage: new("")}); errs != [4]error{} {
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
		opt  *WriteOptions
	}{
		{"expires", &WriteOptions{Expires: new(time.Nanosecond)}},
		{"zero_expires", &WriteOptions{Expires: new(time.Duration(0))}},
		{"any_checksum", &WriteOptions{Checksum: &WriteChecksum{Algorithm: "any"}}},
		{"algorithm", &WriteOptions{Checksum: &WriteChecksum{Algorithm: "sha256"}}},
		{"expected", &WriteOptions{Checksum: &WriteChecksum{Algorithm: "crc32c", Digest: []byte{0, 1, 2, 3}}}},
		{"append", &WriteOptions{Append: true}},
		{"if_match", &WriteOptions{IfMatch: new(`"x"`)}},
		{"empty_if_match", &WriteOptions{IfMatch: new("")}},
		{"if_none_match", &WriteOptions{IfNoneMatch: new(`"x"`)}},
		{"empty_if_none_match", &WriteOptions{IfNoneMatch: new("")}},
		{"if_version_match", &WriteOptions{IfVersionMatch: new("v1")}},
		{"empty_if_version_match", &WriteOptions{IfVersionMatch: new("")}},
		{"if_version_not_match", &WriteOptions{IfVersionNotMatch: new("v2")}},
		{"empty_if_version_not_match", &WriteOptions{IfVersionNotMatch: new("")}},
	} {
		for _, path := range []string{"file", "missing"} {
			t.Run(tc.name+"_"+path, func(t *testing.T) {
				if _, err := op.WriteWith(ctx, path, []byte("x"), tc.opt); err == nil || code(err) != CodeUnsupported {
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
		explicit *WriteOptions
		want     ErrorCode
	}{
		{"stat", stat, nil, CodeConfigInvalid},
		{"weak", &Metadata{etag: &weak}, nil, CodeConfigInvalid},
		{"unsupported", &Metadata{etag: &etag}, nil, CodeUnsupported},
		{"etag_conflict", &Metadata{version: &version, etag: &etag}, &WriteOptions{IfMatch: new(`"other"`)}, CodeConditionNotMatch},
		{"version_conflict", &Metadata{version: &version, etag: &weak}, &WriteOptions{IfVersionMatch: new("v2")}, CodeConditionNotMatch},
		{"oversized", &Metadata{version: &oversized}, nil, CodeConfigInvalid},
	} {
		t.Run("if_not_changed_"+tc.name, func(t *testing.T) {
			opt := tc.explicit
			if opt == nil {
				opt = &WriteOptions{}
			}
			opt.IfNotChanged = tc.meta
			if _, err := op.WriteWith(ctx, "file", []byte("x"), opt); err == nil || code(err) != tc.want {
				t.Errorf("Write = %v, want error code %d", err, tc.want)
			}
			if errs := writer("file", opt); errs[0] == nil || code(errs[0]) != tc.want {
				t.Errorf("Writer = %v, want error code %d on creation", errs, tc.want)
			}
		})
	}
	cleared := &WriteOptions{IfNotChanged: stat}
	cleared.IfNotChanged = nil
	if _, err := op.WriteWith(ctx, "cleared", []byte("x"), cleared); err != nil {
		t.Fatal(err)
	}
	if errs := writer("cleared", cleared); errs != [4]error{} {
		t.Fatalf("Writer after clearing if_not_changed = %v", errs)
	}

	for _, checksum := range []*WriteChecksum{
		{}, {Algorithm: "fast"}, {Algorithm: "unknown"},
		{Algorithm: "crc32c\x00"}, {Algorithm: "crc32c", Digest: []byte{}},
		{Algorithm: "crc32c", Digest: []byte{1}}, {Algorithm: "any", Digest: []byte{1}},
	} {
		opts := &WriteOptions{Checksum: checksum}
		_, err := op.WriteWith(ctx, "file", []byte("x"), opts)
		if err == nil || code(err) != CodeConfigInvalid {
			t.Errorf("WriteWith(%v) = %v, want CodeConfigInvalid", checksum, err)
		}
		if errs := writer("file", opts); errs[0] == nil || code(errs[0]) != CodeConfigInvalid {
			t.Errorf("WriterWith(%v) = %v, want CodeConfigInvalid on open", checksum, errs)
		}
		_, err = op.PresignWriteWith(ctx, "file", time.Minute, opts)
		if err == nil || code(err) != CodeConfigInvalid {
			t.Errorf("PresignWriteWith(%v) = %v, want CodeConfigInvalid", checksum, err)
		}
	}

	for _, ttl := range []time.Duration{-1, -1 << 63} {
		if _, err := op.WriteWith(ctx, "file", []byte("x"), &WriteOptions{Expires: &ttl}); err == nil || code(err) != CodeConfigInvalid {
			t.Errorf("Write with TTL %v = %v, want CodeConfigInvalid", ttl, err)
		}
		if errs := writer("file", &WriteOptions{Expires: &ttl}); errs[0] == nil || code(errs[0]) != CodeConfigInvalid {
			t.Errorf("Writer with TTL %v = %v, want CodeConfigInvalid on open", ttl, errs)
		}
	}

	if data, err := op.Read(ctx, "file"); err != nil || string(data) != "previous contents" {
		t.Fatalf("Read(file) after rejected writes = %q, %v, want previous contents", data, err)
	}

	// Operator.Writer does not access storage, so on memory an existing file
	// fails WriteOptions.IfNotExists when the Writer closes.
	if _, err := op.WriteWith(ctx, "file", []byte("x"), &WriteOptions{IfNotExists: true}); err == nil || code(err) != CodeConditionNotMatch {
		t.Fatalf("Write(file) with WriteOptions.IfNotExists = %v, want CodeConditionNotMatch", err)
	}
	if errs := writer("file", &WriteOptions{IfNotExists: true}); errs[0] != nil || errs[1] != nil || errs[2] != nil || errs[3] == nil || code(errs[3]) != CodeConditionNotMatch {
		t.Fatalf("Writer(file) with WriteOptions.IfNotExists errors %v, want CodeConditionNotMatch from Close", errs)
	}
	if errs := writer("new", &WriteOptions{IfNotExists: true}); errs != [4]error{} {
		t.Fatalf("Writer(new) with WriteOptions.IfNotExists errors %v, want none", errs)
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
	ffi.cWriteOptionsSetChecksum = func(_ *opendalWriteOptions, name *byte, digest *byte, length uint) *opendalError {
		got["checksum"] = WriteChecksum{Algorithm: BytePtrToString(name), Digest: slices.Clone(unsafe.Slice(digest, length))}
		return nil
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

	for _, checksum := range []WriteChecksum{
		{Algorithm: "any"}, {Algorithm: "crc32c"}, {Algorithm: "crc32c", Digest: []byte{0, 1, 0, 2}},
	} {
		clear(got)
		_, err := newOpendalWriteOptions(ffi, &WriteOptions{Checksum: &checksum})
		if err != nil || !reflect.DeepEqual(got["checksum"], checksum) {
			t.Fatalf("checksum = %v, err = %v, want %v", got["checksum"], err, checksum)
		}
	}
	clear(got)
	_, err := newOpendalWriteOptions(ffi, &WriteOptions{
		Append:             true,
		CacheControl:       new("max-age=60"),
		ContentType:        new("text/plain"),
		ContentDisposition: new("attachment"),
		ContentEncoding:    new("gzip"),
		ContentLanguage:    new("fr-CA, en"),
		UserMetadata:       map[string]string{"a": "1", "b": "2"},
		IfMatch:            new(`"m"`),
		IfNoneMatch:        new(`"n"`),
		IfVersionMatch:     new("v1"),
		IfVersionNotMatch:  new("v2"),
		IfNotExists:        true,
		Concurrent:         4,
		Chunk:              1024,
		Expires:            new(time.Duration(1<<63 - 1)),
	})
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
	_, err = newOpendalWriteOptions(ffi, &WriteOptions{
		CacheControl:       new(""),
		ContentType:        new(""),
		ContentDisposition: new(""),
		ContentEncoding:    new(""),
		ContentLanguage:    new(""),
		UserMetadata:       map[string]string{},
		IfMatch:            new(""),
		IfNoneMatch:        new(""),
		IfVersionMatch:     new(""),
		IfVersionNotMatch:  new(""),
		Concurrent:         0,
		Chunk:              0,
		Expires:            new(time.Duration(0)),
	})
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
	_, err = newOpendalWriteOptions(ffi, &WriteOptions{})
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
	options := map[string]func(string) *WriteOptions{
		"cache_control":        func(v string) *WriteOptions { return &WriteOptions{CacheControl: &v} },
		"content_type":         func(v string) *WriteOptions { return &WriteOptions{ContentType: &v} },
		"content_disposition":  func(v string) *WriteOptions { return &WriteOptions{ContentDisposition: &v} },
		"content_encoding":     func(v string) *WriteOptions { return &WriteOptions{ContentEncoding: &v} },
		"content_language":     func(v string) *WriteOptions { return &WriteOptions{ContentLanguage: &v} },
		"if_match":             func(v string) *WriteOptions { return &WriteOptions{IfMatch: &v} },
		"if_none_match":        func(v string) *WriteOptions { return &WriteOptions{IfNoneMatch: &v} },
		"if_version_match":     func(v string) *WriteOptions { return &WriteOptions{IfVersionMatch: &v} },
		"if_version_not_match": func(v string) *WriteOptions { return &WriteOptions{IfVersionNotMatch: &v} },
		"user_metadata_key": func(key string) *WriteOptions {
			return &WriteOptions{UserMetadata: map[string]string{key: "v"}}
		},
		"user_metadata_value": func(value string) *WriteOptions {
			return &WriteOptions{UserMetadata: map[string]string{"k": value}}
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
				meta, err := op.WriteWith(context.Background(), "file", []byte("x"), opt(value))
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

// The fs service supports copy without conditions, source versions, or
// metadata replacement. Use the live C library to check option validation.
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
	// The errors of Operator.CopierWith and of driving the Copier to the end.
	copier := func(src, dest string, opts *CopyOptions) [2]error {
		c, err := op.CopierWith(ctx, src, dest, opts)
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
		opts *CopyOptions
		want ErrorCode
	}{
		{"no_identity", &CopyOptions{IfNotChanged: meta}, CodeConfigInvalid},
		{"weak_etag", &CopyOptions{IfNotChanged: &Metadata{etag: &weak}}, CodeConfigInvalid},
		{"unsupported", &CopyOptions{IfNotChanged: &Metadata{etag: &etag}}, CodeUnsupported},
		{"etag_conflict", &CopyOptions{IfNotChanged: &Metadata{version: &version, etag: &etag}, IfMatch: new(`"new"`)}, CodeConditionNotMatch},
		{"version_conflict", &CopyOptions{IfNotChanged: &Metadata{version: &version}, IfVersionMatch: new("v2")}, CodeConditionNotMatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := op.CopyWith(ctx, "file", "live", tc.opts); err == nil || code(err) != tc.want {
				t.Fatalf("CopyWith = %v, want %v", err, tc.want)
			}
			if errs := copier("file", "live", tc.opts); errs[0] == nil || code(errs[0]) != tc.want {
				t.Fatalf("CopierWith = %v, want %v on creation", errs, tc.want)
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
		opts *CopyOptions
	}{
		{"nil_options", nil},
		{"zero_values", &CopyOptions{}},
		{"execution", &CopyOptions{Chunk: 3, Concurrent: 4, SourceContentLengthHint: new(uint64(10))}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := op.CopyWith(ctx, "file", tc.name, tc.opts); err != nil {
				t.Fatalf("CopyWith(%s) = %v, want nil", tc.name, err)
			}
			if errs := copier("file", tc.name+"_copier", tc.opts); errs != [2]error{} {
				t.Fatalf("CopierWith(%s) errors %v, want none", tc.name, errs)
			}
			for _, path := range []string{tc.name, tc.name + "_copier"} {
				data, err := op.Read(ctx, path)
				if err != nil || string(data) != "0123456789" {
					t.Fatalf("Read(%s) = %q, %v", path, data, err)
				}
			}
		})
	}

	for name, opts := range map[string]CopyOptions{
		"content_type":              {ContentType: new("text/html")},
		"content_language":          {ContentLanguage: new("fr-CA")},
		"content_disposition":       {ContentDisposition: new("inline")},
		"content_encoding":          {ContentEncoding: new("gzip")},
		"cache_control":             {CacheControl: new("max-age=3600")},
		"empty_content_type":        {ContentType: new("")},
		"empty_content_language":    {ContentLanguage: new("")},
		"empty_content_disposition": {ContentDisposition: new("")},
		"empty_content_encoding":    {ContentEncoding: new("")},
		"empty_cache_control":       {CacheControl: new("")},
		"user_metadata":             {UserMetadata: map[string]string{"channel": "stable"}},
		"empty_user_metadata":       {UserMetadata: map[string]string{}},
	} {
		if err := op.CopyWith(ctx, "file", "dest", &opts); err == nil || code(err) != CodeConfigInvalid {
			t.Fatalf("CopyWith(%s) without replacement = %v, want CodeConfigInvalid", name, err)
		}
		if errs := copier("file", "dest", &opts); errs[0] == nil || code(errs[0]) != CodeConfigInvalid {
			t.Fatalf("CopierWith(%s) without replacement = %v, want CodeConfigInvalid", name, errs)
		}
		opts.ReplaceMetadata = true
		if err := op.CopyWith(ctx, "file", "dest", &opts); err == nil || code(err) != CodeUnsupported {
			t.Fatalf("CopyWith(%s) on fs = %v, want CodeUnsupported", name, err)
		}
	}

	// Both methods reject unsupported options before accessing storage,
	// even for a missing source.
	for _, tc := range []struct {
		name string
		opts *CopyOptions
	}{
		{"if_not_exists", &CopyOptions{IfNotExists: true}},
		{"if_match", &CopyOptions{IfMatch: new(`"x"`)}},
		{"empty_if_match", &CopyOptions{IfMatch: new("")}},
		{"if_none_match", &CopyOptions{IfNoneMatch: new(`"b"`)}},
		{"empty_if_none_match", &CopyOptions{IfNoneMatch: new("")}},
		{"if_version_match", &CopyOptions{IfVersionMatch: new("v2")}},
		{"empty_if_version_match", &CopyOptions{IfVersionMatch: new("")}},
		{"if_version_not_match", &CopyOptions{IfVersionNotMatch: new("v3")}},
		{"empty_if_version_not_match", &CopyOptions{IfVersionNotMatch: new("")}},
		{"source_version", &CopyOptions{SourceVersion: new("v1")}},
		{"empty_source_version", &CopyOptions{SourceVersion: new("")}},
		{"replace_metadata", &CopyOptions{ReplaceMetadata: true}},
	} {
		for _, src := range []string{"file", "missing"} {
			t.Run(tc.name+"_"+src, func(t *testing.T) {
				if err := op.CopyWith(ctx, src, "dest", tc.opts); err == nil || code(err) != CodeUnsupported {
					t.Errorf("CopyWith(%s) = %v, want CodeUnsupported", src, err)
				}
				if errs := copier(src, "dest", tc.opts); errs[0] == nil || code(errs[0]) != CodeUnsupported {
					t.Fatalf("CopierWith(%s) errors %v, want CodeUnsupported from Operator.CopierWith", src, errs)
				}
			})
		}
	}
	if _, err := op.Stat(ctx, "dest"); err == nil || code(err) != CodeNotFound {
		t.Fatalf("Stat(dest) = %v, want CodeNotFound", err)
	}

	// Without a condition, a missing source fails the copy with
	// CodeNotFound. Operator.CopierWith does not access storage, so the Copier
	// fails on its first step.
	if err := op.CopyWith(ctx, "missing", "dest", &CopyOptions{Concurrent: 2}); err == nil || code(err) != CodeNotFound {
		t.Fatalf("CopyWith(missing) = %v, want CodeNotFound", err)
	}
	if errs := copier("missing", "dest", &CopyOptions{Concurrent: 2}); errs[0] != nil || errs[1] == nil || code(errs[1]) != CodeNotFound {
		t.Fatalf("CopierWith(missing) errors %v, want CodeNotFound from Next", errs)
	}
}

// TestCopyOptionsReachC checks the values passed to C, including empty strings
// and the default boolean. Zero counts skip setters.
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
		"content_disposition":  &ffi.cCopyOptionsSetContentDisposition,
		"content_encoding":     &ffi.cCopyOptionsSetContentEncoding,
		"cache_control":        &ffi.cCopyOptionsSetCacheControl,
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

	_, err := newOpendalCopyOptions(ffi, &CopyOptions{
		IfNotExists:             true,
		IfMatch:                 new(`"m"`),
		IfNoneMatch:             new(`"b"`),
		IfVersionMatch:          new("v2"),
		IfVersionNotMatch:       new("v3"),
		ContentType:             new("text/html"),
		ContentLanguage:         new("fr-CA"),
		ContentDisposition:      new("inline"),
		ContentEncoding:         new("gzip"),
		CacheControl:            new("max-age=3600"),
		UserMetadata:            map[string]string{"channel": "stable", "release": "2026.12"},
		SourceVersion:           new("v1"),
		SourceContentLengthHint: new(uint64(4096)),
		Concurrent:              4,
		Chunk:                   1024,
		ReplaceMetadata:         true,
	})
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
		"content_disposition":        "inline",
		"content_encoding":           "gzip",
		"cache_control":              "max-age=3600",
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
	_, err = newOpendalCopyOptions(ffi, &CopyOptions{
		IfMatch:            new(""),
		IfNoneMatch:        new(""),
		IfVersionMatch:     new(""),
		IfVersionNotMatch:  new(""),
		ContentType:        new(""),
		ContentLanguage:    new(""),
		ContentDisposition: new(""),
		ContentEncoding:    new(""),
		CacheControl:       new(""),
		UserMetadata:       map[string]string{},
		SourceVersion:      new(""),
		Concurrent:         0,
		Chunk:              0,
	})
	want = map[string]any{"if_not_exists": false, "replace_metadata": false, "if_match": "", "source_version": "",
		"if_none_match": "", "if_version_match": "", "if_version_not_match": "",
		"user_metadata": map[string]string{},
		"content_type":  "", "content_language": "",
		"content_disposition": "", "content_encoding": "", "cache_control": "",
	}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("zero options reached C setters %v, err %v, want %v", got, err, want)
	}

	clear(got)
	_, err = newOpendalCopyOptions(ffi, &CopyOptions{})
	want = map[string]any{"if_not_exists": false, "replace_metadata": false}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("default options reached C setters %v, err %v, want %v", got, err, want)
	}
}

// Both methods must free the options on invalid input without calling any
// later setter or dispatching the copy.
func TestCopyOptionsRejectInvalidStrings(t *testing.T) {
	for _, value := range []string{"a\x00b", "\xff"} {
		for name, opts := range map[string]CopyOptions{
			"if_match":             {IfMatch: &value},
			"if_none_match":        {IfNoneMatch: &value},
			"if_version_match":     {IfVersionMatch: &value},
			"if_version_not_match": {IfVersionNotMatch: &value},
			"content_type":         {ContentType: &value},
			"content_language":     {ContentLanguage: &value},
			"content_disposition":  {ContentDisposition: &value},
			"content_encoding":     {ContentEncoding: &value},
			"cache_control":        {CacheControl: &value},
			"source_version":       {SourceVersion: &value},
			"user_metadata_key":    {UserMetadata: map[string]string{value: "v"}},
			"user_metadata_value":  {UserMetadata: map[string]string{"k": value}},
		} {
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
					&ffi.cCopyOptionsSetContentDisposition, &ffi.cCopyOptionsSetContentEncoding, &ffi.cCopyOptionsSetCacheControl,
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
				opts.Concurrent = 2
				if err := op.CopyWith(t.Context(), "a", "b", &opts); err == nil {
					t.Fatalf("CopyWith(%s = %q) = nil, want error", name, value)
				}
				if copier, err := op.CopierWith(t.Context(), "a", "b", &opts); err == nil || copier != nil {
					t.Fatalf("CopierWith(%s = %q) = (%v, %v), want nil and error", name, value, copier, err)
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
