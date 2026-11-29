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
	"go/ast"
	"go/parser"
	"go/token"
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
