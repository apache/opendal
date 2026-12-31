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
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"testing/fstest"
)

func TestOperatorFS(t *testing.T) {
	requireLocalCLibrary(t)
	for _, scheme := range []string{"memory", "fs"} {
		t.Run(scheme, func(t *testing.T) {
			op, err := NewOperator(scheme, OperatorOptions{"root": t.TempDir()})
			if err != nil {
				t.Fatal(err)
			}
			defer op.Close()
			ctx := t.Context()
			if err := op.CreateDir(ctx, "empty/"); err != nil {
				t.Fatal(err)
			}
			for _, name := range []string{"z", "sub/data", "a"} {
				if _, err := op.Write(ctx, name, []byte(name)); err != nil {
					t.Fatal(err)
				}
			}
			view := op.FS(ctx)
			if err := fstest.TestFS(view, "z", "sub/data", "empty", "a"); err != nil {
				t.Fatal(err)
			}
			root, err := view.Open(".")
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = root.Close() }()
			dir := root.(fs.ReadDirFile)
			for _, want := range []string{"a", "empty", "sub", "z"} {
				batch, err := dir.ReadDir(1)
				if err != nil || len(batch) != 1 || batch[0].Name() != want {
					t.Fatalf("ReadDir(1) = %v, %v, want %q", batch, err, want)
				}
			}
			if _, err := dir.ReadDir(1); err != io.EOF {
				t.Fatalf("ReadDir at end = %v", err)
			}
			if err := dir.Close(); err != nil {
				t.Fatal(err)
			}
			if _, err := dir.ReadDir(0); !errors.Is(err, fs.ErrClosed) {
				t.Fatalf("ReadDir after Close = %v", err)
			}
			data, err := fs.ReadFile(view, "sub/data")
			if err != nil || string(data) != "sub/data" {
				t.Fatalf("ReadFile = %q, %v", data, err)
			}
			info, err := view.(fs.StatFS).Stat("sub/data")
			if err != nil || info.Size() != int64(len(data)) {
				t.Fatalf("Stat = %v, %v", info, err)
			}
			if _, err := view.(fs.ReadDirFS).ReadDir("a"); !errors.Is(err, fs.ErrInvalid) {
				t.Fatalf("ReadDir on file = %v", err)
			}
			if _, err := view.Open("absent"); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("Open missing file = %v", err)
			}
		})
	}
}

func TestFSPaths(t *testing.T) {
	view := new(Operator).FS(t.Context())
	for _, name := range []string{"", "/", "/file", "..", "./a", "a/../b", "a//b", "a/", "a\\b", "a\x00b", "\xff"} {
		_, err := view.Open(name)
		pe, ok := err.(*fs.PathError)
		if !ok || pe.Op != "open" || pe.Path != name || !errors.Is(err, fs.ErrInvalid) {
			t.Errorf("Open(%q) = %v", name, err)
		}
	}
}

func TestFSReadDirPermission(t *testing.T) {
	requireLocalCLibrary(t)
	root := t.TempDir()
	dir := filepath.Join(root, "private")
	if err := os.Mkdir(dir, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := os.ReadDir(dir); err == nil {
		t.Skip("process can list a directory with mode 0000")
	} else if !errors.Is(err, fs.ErrPermission) {
		t.Fatal(err)
	}
	op, err := NewOperator("fs", OperatorOptions{"root": root})
	if err != nil {
		t.Fatal(err)
	}
	defer op.Close()
	_, err = fs.ReadDir(op.FS(t.Context()), "private")
	pe, ok := err.(*fs.PathError)
	if !ok || pe.Path != "private" || pe.Op != "readdir" || !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("ReadDir = %v", err)
	}
}

func TestFSDuplicateName(t *testing.T) {
	requireLocalCLibrary(t)
	op, err := NewOperator("memory", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer op.Close()
	for _, name := range []string{"0", "a", "a/b"} {
		if _, err := op.Write(t.Context(), name, []byte(name)); err != nil {
			t.Fatal(err)
		}
	}
	view := op.FS(t.Context())
	root, err := view.Open(".")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = root.Close() }()
	entries, err := root.(fs.ReadDirFile).ReadDir(-1)
	if !errors.Is(err, fs.ErrInvalid) || len(entries) != 1 || entries[0].Name() != "0" {
		t.Fatalf("ReadDir with duplicate names = %v, %v", entries, err)
	}
	if data, err := fs.ReadFile(view, "a"); err != nil || string(data) != "a" {
		t.Fatalf("ReadFile = %q, %v", data, err)
	}
}

func TestFSContext(t *testing.T) {
	requireLocalCLibrary(t)
	op, err := NewOperator("memory", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer op.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if _, err := op.Write(ctx, "file", []byte("data")); err != nil {
		t.Fatal(err)
	}
	view := op.FS(ctx)
	file, err := view.Open("file")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = file.Close() }()
	cancel()
	if _, err := file.Read(make([]byte, 1)); !errors.Is(err, context.Canceled) {
		t.Fatalf("Read after cancellation = %v", err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := file.Stat(); !errors.Is(err, fs.ErrClosed) {
		t.Fatalf("Stat after Close = %v", err)
	}
	if _, err := view.Open("."); !errors.Is(err, context.Canceled) {
		t.Fatalf("Open after cancellation = %v", err)
	}
}

func TestFSErrorMapping(t *testing.T) {
	if err := fsError("open", "a", nil); err != nil {
		t.Fatalf("fsError(nil) = %v, want nil", err)
	}
	if err := fsError("read", "a", io.EOF); err != io.EOF {
		t.Fatalf("fsError(io.EOF) = %v, want io.EOF", err)
	}

	cases := []struct {
		name string
		err  error
		want error
	}{
		{"not found", &Error{code: CodeNotFound, message: "missing"}, fs.ErrNotExist},
		{"permission denied", &Error{code: CodePermissioDenied, message: "denied"}, fs.ErrPermission},
		{"is a directory", &Error{code: CodeIsADirectory, message: "is dir"}, fs.ErrInvalid},
		{"not a directory", &Error{code: CodeNotADirectory, message: "not dir"}, fs.ErrInvalid},
		{"already exists", &Error{code: CodeAlreadyExists, message: "exists"}, fs.ErrExist},
		{"unsupported", &Error{code: CodeUnsupported, message: "unsupported"}, errors.ErrUnsupported},
		{"operator closed", ErrOperatorClosed, fs.ErrClosed},
		{"reader closed", ErrReaderClosed, fs.ErrClosed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := fsError("stat", "sub/file", tc.err)
			var pe *fs.PathError
			if !errors.As(got, &pe) || pe.Op != "stat" || pe.Path != "sub/file" {
				t.Fatalf("fsError = %#v, want *fs.PathError{Op: stat, Path: sub/file}", got)
			}
			if !errors.Is(got, tc.want) {
				t.Fatalf("errors.Is(%v, %v) = false", got, tc.want)
			}
			if !errors.Is(got, tc.err) {
				t.Fatalf("errors.Is(%v, %v) = false (original error lost)", got, tc.err)
			}
		})
	}

	unmapped := &Error{code: CodeRateLimited, message: "slow down"}
	got := fsError("open", "file", unmapped)
	if !errors.Is(got, unmapped) {
		t.Fatalf("unmapped fsError = %v, want wrapped %v", got, unmapped)
	}
}
