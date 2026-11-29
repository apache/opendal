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
)

// The list options released before options.go was generated from core.
// The generator must keep each of them with this exact signature.
var (
	_ func(*listOptions)                 = WithListFn(nil)
	_ func(recursive bool) WithListFn    = ListWithRecursive
	_ func(limit uint) WithListFn        = ListWithLimit
	_ func(startAfter string) WithListFn = ListWithStartAfter
	_ func(versions bool) WithListFn     = ListWithVersions
	_ func(deleted bool) WithListFn      = ListWithDeleted
)

// The stat options released before options.go was generated from core.
// The generator must keep each of them with this exact signature.
var (
	_ func(*statOptions)                         = WithStatFn(nil)
	_ func(version string) WithStatFn            = StatWithVersion
	_ func(ifMatch string) WithStatFn            = StatWithIfMatch
	_ func(ifNoneMatch string) WithStatFn        = StatWithIfNoneMatch
	_ func(t time.Time) WithStatFn               = StatWithIfModifiedSince
	_ func(t time.Time) WithStatFn               = StatWithIfUnmodifiedSince
	_ func(contentType string) WithStatFn        = StatWithOverrideContentType
	_ func(cacheControl string) WithStatFn       = StatWithOverrideCacheControl
	_ func(contentDisposition string) WithStatFn = StatWithOverrideContentDisposition
)

// The delete options released before options.go was generated from core.
// The generator must keep each of them with this exact signature.
var (
	_ func(*deleteOptions)              = WithDeleteFn(nil)
	_ func(version string) WithDeleteFn = DeleteWithVersion
	_ func(recursive bool) WithDeleteFn = DeleteWithRecursive
)

// The read options released before options.go was generated from core.
// The generator must keep each of them with this exact signature.
var (
	_ func(*readOptions)                         = WithReadFn(nil)
	_ func(offset, length uint64) WithReadFn     = ReadWithRange
	_ func(offset uint64) WithReadFn             = ReadWithRangeFrom
	_ func(version string) WithReadFn            = ReadWithVersion
	_ func(ifMatch string) WithReadFn            = ReadWithIfMatch
	_ func(ifNoneMatch string) WithReadFn        = ReadWithIfNoneMatch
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
	_ func(*readerOptions)                  = WithReaderFn(nil)
	_ func(version string) WithReaderFn     = ReaderWithVersion
	_ func(ifMatch string) WithReaderFn     = ReaderWithIfMatch
	_ func(ifNoneMatch string) WithReaderFn = ReaderWithIfNoneMatch
	_ func(t time.Time) WithReaderFn        = ReaderWithIfModifiedSince
	_ func(t time.Time) WithReaderFn        = ReaderWithIfUnmodifiedSince
	_ func(length uint64) WithReaderFn      = ReaderWithContentLengthHint
	_ func(concurrent uint) WithReaderFn    = ReaderWithConcurrent
	_ func(chunk uint) WithReaderFn         = ReaderWithChunk
	_ func(gap uint) WithReaderFn           = ReaderWithGap
	_ func(prefetch uint) WithReaderFn      = ReaderWithPrefetch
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

// TestListOptionsExportedSet fails when the generator adds or drops a list
// option, such as exposing `glob` as ListWithGlob.
func TestListOptionsExportedSet(t *testing.T) {
	options := exportedFuncs(t, "ListWith")
	want := []string{"ListWithDeleted", "ListWithLimit", "ListWithRecursive", "ListWithStartAfter", "ListWithVersions"}
	if !slices.Equal(options, want) {
		t.Fatalf("exported list options = %v, want %v", options, want)
	}
}

// TestStatOptionsExportedSet fails when the generator adds or drops a stat
// option, such as exposing `checksum` as StatWithChecksum.
func TestStatOptionsExportedSet(t *testing.T) {
	options := exportedFuncs(t, "StatWith")
	want := []string{
		"StatWithIfMatch", "StatWithIfModifiedSince", "StatWithIfNoneMatch", "StatWithIfUnmodifiedSince",
		"StatWithOverrideCacheControl", "StatWithOverrideContentDisposition", "StatWithOverrideContentType",
		"StatWithVersion",
	}
	if !slices.Equal(options, want) {
		t.Fatalf("exported stat options = %v, want %v", options, want)
	}
}

// TestDeleteOptionsExportedSet fails when the generator adds or drops a
// delete option, such as exposing `if_match` as DeleteWithIfMatch.
func TestDeleteOptionsExportedSet(t *testing.T) {
	options := exportedFuncs(t, "DeleteWith")
	want := []string{"DeleteWithRecursive", "DeleteWithVersion"}
	if !slices.Equal(options, want) {
		t.Fatalf("exported delete options = %v, want %v", options, want)
	}
}

// TestReadOptionsExportedSet fails when the generator adds or drops a read
// option, such as exposing `limit` as ReadWithLimit.
func TestReadOptionsExportedSet(t *testing.T) {
	options := exportedFuncs(t, "ReadWith")
	want := []string{
		"ReadWithChunk", "ReadWithConcurrent", "ReadWithContentLengthHint", "ReadWithGap",
		"ReadWithIfMatch", "ReadWithIfModifiedSince", "ReadWithIfNoneMatch", "ReadWithIfUnmodifiedSince",
		"ReadWithOverrideCacheControl", "ReadWithOverrideContentDisposition", "ReadWithOverrideContentType",
		"ReadWithRange", "ReadWithRangeFrom", "ReadWithVersion",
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
		"ReaderWithPrefetch", "ReaderWithVersion",
	}
	if !slices.Equal(options, want) {
		t.Fatalf("exported reader options = %v, want %v", options, want)
	}
}

// TestListOptionsOnMemory lists a memory operator with each list option
// through the live C library.
func TestListOptionsOnMemory(t *testing.T) {
	ctx := context.Background()
	op, err := NewOperator(localTestScheme{name: "memory", path: findLocalCLibrary(t)}, OperatorOptions{"root": "/list-options"})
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
	}{
		{"versions", ListWithVersions(true)},
		{"deleted", ListWithDeleted(true)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			paths, err := list(tc.opt)
			var opendalErr *Error
			if !errors.As(err, &opendalErr) || opendalErr.Code() != CodeUnsupported {
				t.Fatalf("List(dir/) = %v, %v, want Unsupported error", paths, err)
			}
		})
	}
}

// TestListWithLimitReachesC covers the option that memory ignores: a limit
// other than 0 reaches opendal_list_options_set_limit, and 0 leaves it unset.
func TestListWithLimitReachesC(t *testing.T) {
	for _, tc := range []struct {
		limit uint
		want  []uint
	}{{0, nil}, {7, []uint{7}}} {
		var got []uint
		ctx := context.Background()
		ctx = context.WithValue(ctx, ffiListOptionsNew.sym, func() *opendalListOptions { return &opendalListOptions{} })
		ctx = context.WithValue(ctx, ffiListOptionsSetRecursive.sym, func(*opendalListOptions, bool) {})
		ctx = context.WithValue(ctx, ffiListOptionsSetVersions.sym, func(*opendalListOptions, bool) {})
		ctx = context.WithValue(ctx, ffiListOptionsSetDeleted.sym, func(*opendalListOptions, bool) {})
		ctx = context.WithValue(ctx, ffiListOptionsSetLimit.sym, func(_ *opendalListOptions, limit uint) {
			got = append(got, limit)
		})
		if _, err := newOpendalListOptions(ctx, parseListOptions(ListWithLimit(tc.limit))); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(got, tc.want) {
			t.Fatalf("ListWithLimit(%d) set limits %v, want %v", tc.limit, got, tc.want)
		}
	}
}

// TestStatOptionsOnMemory stats a memory operator with each stat option
// through the live C library.
func TestStatOptionsOnMemory(t *testing.T) {
	ctx := context.Background()
	op, err := NewOperator(localTestScheme{name: "memory", path: findLocalCLibrary(t)}, OperatorOptions{"root": "/stat-options"})
	if err != nil {
		t.Fatal(err)
	}
	defer op.Close()
	if _, err := op.Write(ctx, "file", []byte("hello")); err != nil {
		t.Fatal(err)
	}

	// Memory ignores the response overrides outside presign, and an empty
	// string leaves an option unset.
	for _, tc := range []struct {
		name string
		opts []WithStatFn
	}{
		{"none", nil},
		{"overrides", []WithStatFn{
			StatWithOverrideContentType("text/plain"),
			StatWithOverrideCacheControl("no-cache"),
			StatWithOverrideContentDisposition("attachment"),
		}},
		{"empty_strings", []WithStatFn{StatWithVersion(""), StatWithIfMatch(""), StatWithIfNoneMatch("")}},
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
		{"if_match", StatWithIfMatch(`"etag"`), CodeUnsupported},
		{"if_none_match", StatWithIfNoneMatch(`"etag"`), CodeUnsupported},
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

// TestStatOptionsReachC covers the options that memory ignores or rejects
// alike: each set option reaches its C setter with its value, times arrive
// in Unix milliseconds, and empty strings and unset times reach no setter.
func TestStatOptionsReachC(t *testing.T) {
	got := map[string]any{}
	ctx := context.Background()
	ctx = context.WithValue(ctx, ffiStatOptionsNew.sym, func() *opendalStatOptions { return &opendalStatOptions{} })
	for name, ffi := range map[string]*FFI[func(*opendalStatOptions, string) ([]byte, error), func(*opendalStatOptions, *byte)]{
		"version":                      ffiStatOptionsSetVersion,
		"if_match":                     ffiStatOptionsSetIfMatch,
		"if_none_match":                ffiStatOptionsSetIfNoneMatch,
		"override_content_type":        ffiStatOptionsSetOverrideContentType,
		"override_cache_control":       ffiStatOptionsSetOverrideCacheControl,
		"override_content_disposition": ffiStatOptionsSetOverrideContentDisposition,
	} {
		ctx = context.WithValue(ctx, ffi.sym, func(_ *opendalStatOptions, value string) ([]byte, error) {
			got[name] = value
			return append([]byte(value), 0), nil
		})
	}
	for name, ffi := range map[string]*FFI[func(*opendalStatOptions, int64), func(*opendalStatOptions, int64)]{
		"if_modified_since":   ffiStatOptionsSetIfModifiedSince,
		"if_unmodified_since": ffiStatOptionsSetIfUnmodifiedSince,
	} {
		ctx = context.WithValue(ctx, ffi.sym, func(_ *opendalStatOptions, ms int64) {
			got[name] = ms
		})
	}

	_, keepAlive, err := newOpendalStatOptions(ctx, parseStatOptions(
		StatWithVersion("v1"),
		StatWithIfMatch(`"m"`),
		StatWithIfNoneMatch(`"n"`),
		StatWithIfModifiedSince(time.UnixMilli(1700000000123)),
		StatWithIfUnmodifiedSince(time.UnixMilli(1700000000456).Add(999*time.Microsecond)),
		StatWithOverrideContentType("text/plain"),
		StatWithOverrideCacheControl("no-cache"),
		StatWithOverrideContentDisposition("attachment"),
	))
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"version":                      "v1",
		"if_match":                     `"m"`,
		"if_none_match":                `"n"`,
		"if_modified_since":            int64(1700000000123),
		"if_unmodified_since":          int64(1700000000456),
		"override_content_type":        "text/plain",
		"override_cache_control":       "no-cache",
		"override_content_disposition": "attachment",
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("C setters got %v, want %v", got, want)
	}
	if len(keepAlive) != 6 {
		t.Fatalf("kept %d strings alive, want 6", len(keepAlive))
	}

	clear(got)
	_, keepAlive, err = newOpendalStatOptions(ctx, parseStatOptions(
		StatWithVersion(""),
		StatWithIfMatch(""),
		StatWithIfNoneMatch(""),
		StatWithOverrideContentType(""),
		StatWithOverrideCacheControl(""),
		StatWithOverrideContentDisposition(""),
	))
	if err != nil || len(got) != 0 || len(keepAlive) != 0 {
		t.Fatalf("empty options reached C setters %v, kept %d strings, err %v", got, len(keepAlive), err)
	}
}

// TestDeleteOptionsOnMemory deletes on a memory operator with each delete
// option through the live C library.
func TestDeleteOptionsOnMemory(t *testing.T) {
	ctx := context.Background()
	op, err := NewOperator(localTestScheme{name: "memory", path: findLocalCLibrary(t)}, OperatorOptions{"root": "/delete-options"})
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

// TestDeleteOptionsReachC covers what memory cannot show: each option reaches
// its C setter with its value, an empty version still reaches C, and the
// version bytes are returned to keep alive.
func TestDeleteOptionsReachC(t *testing.T) {
	var versions []string
	var recursive []bool
	ctx := context.Background()
	ctx = context.WithValue(ctx, ffiDeleteOptionsNew.sym, func() *opendalDeleteOptions { return &opendalDeleteOptions{} })
	ctx = context.WithValue(ctx, ffiDeleteOptionsSetVersion.sym, func(_ *opendalDeleteOptions, value string) ([]byte, error) {
		versions = append(versions, value)
		return append([]byte(value), 0), nil
	})
	ctx = context.WithValue(ctx, ffiDeleteOptionsSetRecursive.sym, func(_ *opendalDeleteOptions, value bool) {
		recursive = append(recursive, value)
	})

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
		_, keepAlive, err := newOpendalDeleteOptions(ctx, parseDeleteOptions(tc.opts...))
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(versions, tc.versions) || !slices.Equal(recursive, tc.recursive) {
			t.Fatalf("C setters got versions %q, recursive %v; want %q, %v", versions, recursive, tc.versions, tc.recursive)
		}
		if len(keepAlive) != len(tc.versions) {
			t.Fatalf("kept %d strings alive, want %d", len(keepAlive), len(tc.versions))
		}
	}
}

// TestReadOptionsOnMemory reads from a memory operator with each read option
// through the live C library.
func TestReadOptionsOnMemory(t *testing.T) {
	ctx := context.Background()
	op, err := NewOperator(localTestScheme{name: "memory", path: findLocalCLibrary(t)}, OperatorOptions{"root": "/read-options"})
	if err != nil {
		t.Fatal(err)
	}
	defer op.Close()
	if _, err := op.Write(ctx, "file", []byte("0123456789abcdef")); err != nil {
		t.Fatal(err)
	}

	// Memory ignores gap and the response overrides outside presign, an
	// empty string or a zero count leaves an option unset, and a chunked
	// read of an open-ended range trusts the content length hint.
	for _, tc := range []struct {
		name string
		path string
		opts []WithReadFn
		want string
	}{
		{"none", "file", nil, "0123456789abcdef"},
		{"range", "file", []WithReadFn{ReadWithRange(2, 3)}, "234"},
		{"range_from", "file", []WithReadFn{ReadWithRangeFrom(12)}, "cdef"},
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
			ReadWithVersion(""), ReadWithIfMatch(""), ReadWithIfNoneMatch(""),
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
		{"version_missing", "missing", []WithReadFn{ReadWithVersion("v1")}, CodeUnsupported},
		{"if_match", "file", []WithReadFn{ReadWithIfMatch(`"etag"`)}, CodeUnsupported},
		{"if_none_match", "file", []WithReadFn{ReadWithIfNoneMatch(`"etag"`)}, CodeUnsupported},
		{"if_modified_since", "file", []WithReadFn{ReadWithIfModifiedSince(now)}, CodeUnsupported},
		{"if_unmodified_since", "file", []WithReadFn{ReadWithIfUnmodifiedSince(now)}, CodeUnsupported},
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
}

// TestReadOptionsReachC covers the options that memory ignores or rejects
// alike: each set option reaches its C setter with its value, times arrive
// in Unix milliseconds, the last range option wins, and empty strings and
// zero counts reach no setter, while a zero content length hint does.
func TestReadOptionsReachC(t *testing.T) {
	got := map[string]any{}
	ctx := context.Background()
	ctx = context.WithValue(ctx, ffiReadOptionsNew.sym, func() *opendalReadOptions { return &opendalReadOptions{} })
	ctx = context.WithValue(ctx, ffiReadOptionsSetRange.sym, func(_ *opendalReadOptions, offset, length uint64) {
		got["range"] = [2]uint64{offset, length}
	})
	ctx = context.WithValue(ctx, ffiReadOptionsSetRangeFrom.sym, func(_ *opendalReadOptions, offset uint64) {
		got["range_from"] = offset
	})
	for name, ffi := range map[string]*FFI[func(*opendalReadOptions, string) ([]byte, error), func(*opendalReadOptions, *byte)]{
		"version":                      ffiReadOptionsSetVersion,
		"if_match":                     ffiReadOptionsSetIfMatch,
		"if_none_match":                ffiReadOptionsSetIfNoneMatch,
		"override_content_type":        ffiReadOptionsSetOverrideContentType,
		"override_cache_control":       ffiReadOptionsSetOverrideCacheControl,
		"override_content_disposition": ffiReadOptionsSetOverrideContentDisposition,
	} {
		ctx = context.WithValue(ctx, ffi.sym, func(_ *opendalReadOptions, value string) ([]byte, error) {
			got[name] = value
			return append([]byte(value), 0), nil
		})
	}
	for name, ffi := range map[string]*FFI[func(*opendalReadOptions, int64), func(*opendalReadOptions, int64)]{
		"if_modified_since":   ffiReadOptionsSetIfModifiedSince,
		"if_unmodified_since": ffiReadOptionsSetIfUnmodifiedSince,
	} {
		ctx = context.WithValue(ctx, ffi.sym, func(_ *opendalReadOptions, ms int64) {
			got[name] = ms
		})
	}
	for name, ffi := range map[string]*FFI[func(*opendalReadOptions, uint), func(*opendalReadOptions, uint)]{
		"concurrent": ffiReadOptionsSetConcurrent,
		"chunk":      ffiReadOptionsSetChunk,
		"gap":        ffiReadOptionsSetGap,
	} {
		ctx = context.WithValue(ctx, ffi.sym, func(_ *opendalReadOptions, value uint) {
			got[name] = value
		})
	}
	ctx = context.WithValue(ctx, ffiReadOptionsSetContentLengthHint.sym, func(_ *opendalReadOptions, value uint64) {
		got["content_length_hint"] = value
	})

	_, keepAlive, err := newOpendalReadOptions(ctx, parseReadOptions(
		ReadWithRangeFrom(5),
		ReadWithRange(1, 2),
		ReadWithVersion("v1"),
		ReadWithIfMatch(`"m"`),
		ReadWithIfNoneMatch(`"n"`),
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
		"version":                      "v1",
		"if_match":                     `"m"`,
		"if_none_match":                `"n"`,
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
	if len(keepAlive) != 6 {
		t.Fatalf("kept %d strings alive, want 6", len(keepAlive))
	}

	clear(got)
	_, keepAlive, err = newOpendalReadOptions(ctx, parseReadOptions(
		ReadWithRange(1, 2),
		ReadWithRangeFrom(0),
		ReadWithVersion(""),
		ReadWithIfMatch(""),
		ReadWithIfNoneMatch(""),
		ReadWithConcurrent(0),
		ReadWithChunk(0),
		ReadWithGap(0),
		ReadWithContentLengthHint(0),
		ReadWithOverrideContentType(""),
		ReadWithOverrideCacheControl(""),
		ReadWithOverrideContentDisposition(""),
	))
	want = map[string]any{"range_from": uint64(0), "content_length_hint": uint64(0)}
	if err != nil || !reflect.DeepEqual(got, want) || len(keepAlive) != 0 {
		t.Fatalf("zero options reached C setters %v, kept %d strings, err %v; want %v", got, len(keepAlive), err, want)
	}

	clear(got)
	if _, _, err := newOpendalReadOptions(ctx, parseReadOptions()); err != nil || len(got) != 0 {
		t.Fatalf("no options reached C setters %v, err %v", got, err)
	}
}

// TestReadOptionsRejectInvalidStrings covers the error path of each read
// string option: a string that C cannot take fails the read before any C
// setter or the read itself runs, and frees the C options once.
func TestReadOptionsRejectInvalidStrings(t *testing.T) {
	for name, tc := range map[string]struct {
		ffi *FFI[func(*opendalReadOptions, string) ([]byte, error), func(*opendalReadOptions, *byte)]
		opt func(string) WithReadFn
	}{
		"version":                      {ffiReadOptionsSetVersion, ReadWithVersion},
		"if_match":                     {ffiReadOptionsSetIfMatch, ReadWithIfMatch},
		"if_none_match":                {ffiReadOptionsSetIfNoneMatch, ReadWithIfNoneMatch},
		"override_content_type":        {ffiReadOptionsSetOverrideContentType, ReadWithOverrideContentType},
		"override_cache_control":       {ffiReadOptionsSetOverrideCacheControl, ReadWithOverrideCacheControl},
		"override_content_disposition": {ffiReadOptionsSetOverrideContentDisposition, ReadWithOverrideContentDisposition},
	} {
		for _, value := range []string{"a\x00b", "\xff"} {
			t.Run(fmt.Sprintf("%s/%q", name, value), func(t *testing.T) {
				cOpts := &opendalReadOptions{}
				freed, setterCalled, readCalled := 0, false, false
				ctx := context.Background()
				ctx = context.WithValue(ctx, ffiReadOptionsNew.sym, func() *opendalReadOptions { return cOpts })
				ctx = context.WithValue(ctx, ffiReadOptionsFree.sym, func(opts *opendalReadOptions) {
					if opts != cOpts {
						t.Fatalf("freed read options = %p, want %p", opts, cOpts)
					}
					freed++
				})
				ctx = context.WithValue(ctx, tc.ffi.sym, tc.ffi.withFunc(ctx, func(*opendalReadOptions, *byte) {
					setterCalled = true
				}))
				ctx = context.WithValue(ctx, ffiOperatorRead.sym, func(*opendalOperator, string, *opendalReadOptions, *opendalCancelToken) (opendalBytes, error) {
					readCalled = true
					return opendalBytes{}, nil
				})

				op := &Operator{ctx: ctx, inner: newTestOperatorHandle()}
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
	op, err := NewOperator(localTestScheme{name: "memory", path: findLocalCLibrary(t)}, OperatorOptions{"root": "/reader-options"})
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

	// Memory ignores gap, an empty string or a zero count leaves an option
	// unset, and a chunked reader trusts the content length hint.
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
			ReaderWithVersion(""), ReaderWithIfMatch(""), ReaderWithIfNoneMatch(""),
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
		{"if_match", ReaderWithIfMatch(`"etag"`), CodeUnsupported},
		{"if_none_match", ReaderWithIfNoneMatch(`"etag"`), CodeUnsupported},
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

// TestReaderOptionsReachC covers what memory cannot show: each set option
// reaches its C setter with its value, times arrive in Unix milliseconds,
// and empty strings and zero counts reach no setter, while a zero content
// length hint does.
func TestReaderOptionsReachC(t *testing.T) {
	got := map[string]any{}
	ctx := context.Background()
	ctx = context.WithValue(ctx, ffiReaderOptionsNew.sym, func() *opendalReaderOptions { return &opendalReaderOptions{} })
	for name, ffi := range map[string]*FFI[func(*opendalReaderOptions, string) ([]byte, error), func(*opendalReaderOptions, *byte)]{
		"version":       ffiReaderOptionsSetVersion,
		"if_match":      ffiReaderOptionsSetIfMatch,
		"if_none_match": ffiReaderOptionsSetIfNoneMatch,
	} {
		ctx = context.WithValue(ctx, ffi.sym, func(_ *opendalReaderOptions, value string) ([]byte, error) {
			got[name] = value
			return append([]byte(value), 0), nil
		})
	}
	for name, ffi := range map[string]*FFI[func(*opendalReaderOptions, int64), func(*opendalReaderOptions, int64)]{
		"if_modified_since":   ffiReaderOptionsSetIfModifiedSince,
		"if_unmodified_since": ffiReaderOptionsSetIfUnmodifiedSince,
	} {
		ctx = context.WithValue(ctx, ffi.sym, func(_ *opendalReaderOptions, ms int64) {
			got[name] = ms
		})
	}
	ctx = context.WithValue(ctx, ffiReaderOptionsSetContentLengthHint.sym, func(_ *opendalReaderOptions, value uint64) {
		got["content_length_hint"] = value
	})
	for name, ffi := range map[string]*FFI[func(*opendalReaderOptions, uint), func(*opendalReaderOptions, uint)]{
		"concurrent": ffiReaderOptionsSetConcurrent,
		"chunk":      ffiReaderOptionsSetChunk,
		"gap":        ffiReaderOptionsSetGap,
		"prefetch":   ffiReaderOptionsSetPrefetch,
	} {
		ctx = context.WithValue(ctx, ffi.sym, func(_ *opendalReaderOptions, value uint) {
			got[name] = value
		})
	}

	_, keepAlive, err := newOpendalReaderOptions(ctx, parseReaderOptions(
		ReaderWithVersion("v1"),
		ReaderWithIfMatch(`"m"`),
		ReaderWithIfNoneMatch(`"n"`),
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
		"version":             "v1",
		"if_match":            `"m"`,
		"if_none_match":       `"n"`,
		"if_modified_since":   int64(1700000000123),
		"if_unmodified_since": int64(1700000000456),
		"content_length_hint": uint64(4096),
		"concurrent":          uint(4),
		"chunk":               uint(1024),
		"gap":                 uint(512),
		"prefetch":            uint(3),
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("C setters got %v, want %v", got, want)
	}
	if len(keepAlive) != 3 {
		t.Fatalf("kept %d strings alive, want 3", len(keepAlive))
	}

	clear(got)
	_, keepAlive, err = newOpendalReaderOptions(ctx, parseReaderOptions(
		ReaderWithVersion(""),
		ReaderWithIfMatch(""),
		ReaderWithIfNoneMatch(""),
		ReaderWithContentLengthHint(0),
		ReaderWithConcurrent(0),
		ReaderWithChunk(0),
		ReaderWithGap(0),
		ReaderWithPrefetch(0),
	))
	want = map[string]any{"content_length_hint": uint64(0)}
	if err != nil || !reflect.DeepEqual(got, want) || len(keepAlive) != 0 {
		t.Fatalf("zero options reached C setters %v, kept %d strings, err %v; want %v", got, len(keepAlive), err, want)
	}

	clear(got)
	if _, _, err := newOpendalReaderOptions(ctx, parseReaderOptions()); err != nil || len(got) != 0 {
		t.Fatalf("no options reached C setters %v, err %v", got, err)
	}
}

// TestReaderOptionsRejectInvalidStrings covers the error path of each reader
// string option: a string that C cannot take fails Operator.Reader before any
// C setter or the C reader runs, and frees the C options once.
func TestReaderOptionsRejectInvalidStrings(t *testing.T) {
	for name, tc := range map[string]struct {
		ffi *FFI[func(*opendalReaderOptions, string) ([]byte, error), func(*opendalReaderOptions, *byte)]
		opt func(string) WithReaderFn
	}{
		"version":       {ffiReaderOptionsSetVersion, ReaderWithVersion},
		"if_match":      {ffiReaderOptionsSetIfMatch, ReaderWithIfMatch},
		"if_none_match": {ffiReaderOptionsSetIfNoneMatch, ReaderWithIfNoneMatch},
	} {
		for _, value := range []string{"a\x00b", "\xff"} {
			t.Run(fmt.Sprintf("%s/%q", name, value), func(t *testing.T) {
				cOpts := &opendalReaderOptions{}
				freed, setterCalled, readerCalled := 0, false, false
				ctx := context.Background()
				ctx = context.WithValue(ctx, ffiReaderOptionsNew.sym, func() *opendalReaderOptions { return cOpts })
				ctx = context.WithValue(ctx, ffiReaderOptionsFree.sym, func(opts *opendalReaderOptions) {
					if opts != cOpts {
						t.Fatalf("freed reader options = %p, want %p", opts, cOpts)
					}
					freed++
				})
				ctx = context.WithValue(ctx, tc.ffi.sym, tc.ffi.withFunc(ctx, func(*opendalReaderOptions, *byte) {
					setterCalled = true
				}))
				ctx = context.WithValue(ctx, ffiOperatorReader.sym, func(*opendalOperator, string, *opendalReaderOptions, *opendalCancelToken) (*opendalReader, error) {
					readerCalled = true
					return &opendalReader{}, nil
				})

				op := &Operator{ctx: ctx, inner: newTestOperatorHandle()}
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
