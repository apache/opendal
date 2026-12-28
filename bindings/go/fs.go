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
	"io"
	"io/fs"
	"path"
	"slices"
	"strings"
	"time"
)

// FS returns a read-only [fs.FS] that also implements [fs.StatFS] and
// [fs.ReadDirFS]. Regular files support [io.Seeker]. Directories implement
// [fs.ReadDirFile] and buffer one sorted listing on the first ReadDir call.
//
// The view borrows op and uses ctx for all storage calls, including reads
// and [fs.DirEntry.Info]. Keep both alive while using the view and close
// each opened file. Closing a file leaves op open.
//
// Use "." for the root and [fs.ValidPath] names without trailing slashes.
// NUL and backslash are rejected. Use a tree with distinct file and directory
// names. Lookup tries the file first and ReadDir rejects duplicate names.
// Path validation does not prevent a service from following symlinks.
func (op *Operator) FS(ctx context.Context) fs.FS {
	return &operatorFS{op: op, ctx: ctx}
}

type operatorFS struct {
	op  *Operator
	ctx context.Context
}

func validFSPath(name string) bool {
	return fs.ValidPath(name) && !strings.ContainsAny(name, "\x00\\")
}

func fsError(op, name string, err error) error {
	if err == nil || err == io.EOF {
		return err
	}
	var kind error
	if e, ok := errors.AsType[*Error](err); ok {
		switch e.Code() {
		case CodeNotFound:
			kind = fs.ErrNotExist
		case CodePermissioDenied:
			kind = fs.ErrPermission
		case CodeIsADirectory, CodeNotADirectory:
			kind = fs.ErrInvalid
		case CodeAlreadyExists:
			kind = fs.ErrExist
		case CodeUnsupported:
			kind = errors.ErrUnsupported
		}
	} else if errors.Is(err, ErrOperatorClosed) || errors.Is(err, ErrReaderClosed) {
		kind = fs.ErrClosed
	}
	if kind != nil {
		err = fmt.Errorf("%w: %w", kind, err)
	}
	return &fs.PathError{Op: op, Path: name, Err: err}
}

func (f *operatorFS) lookup(name string) (*fsInfo, error) {
	if !validFSPath(name) {
		return nil, fs.ErrInvalid
	}
	key := name
	if name == "." {
		key = "/"
	}
	meta, err := f.op.Stat(f.ctx, key)
	// Object stores can require a trailing slash to resolve a directory.
	if e, ok := errors.AsType[*Error](err); ok && name != "." && (e.Code() == CodeNotFound || e.Code() == CodeIsADirectory) {
		meta, err = f.op.Stat(f.ctx, name+"/")
	}
	if err != nil {
		return nil, err
	}
	return &fsInfo{name: name, meta: meta}, nil
}

func (f *operatorFS) Stat(name string) (fs.FileInfo, error) {
	info, err := f.lookup(name)
	if err != nil {
		return nil, fsError("stat", name, err)
	}
	return info, nil
}

func (f *operatorFS) Open(name string) (fs.File, error) {
	info, err := f.lookup(name)
	if err != nil {
		return nil, fsError("open", name, err)
	}
	file := &fsFile{fsys: f, info: info}
	if !info.IsDir() {
		file.reader, err = f.op.Reader(f.ctx, name)
		if err != nil {
			return nil, fsError("open", name, err)
		}
	}
	return file, nil
}

func (f *operatorFS) ReadDir(name string) ([]fs.DirEntry, error) {
	info, err := f.lookup(name)
	if err != nil {
		return nil, fsError("readdir", name, err)
	}
	if !info.IsDir() {
		return nil, fsError("readdir", name, fs.ErrInvalid)
	}
	return f.list(name)
}

func (f *operatorFS) list(name string) ([]fs.DirEntry, error) {
	prefix := name + "/"
	if name == "." {
		prefix = "/"
	}
	l, err := f.op.List(f.ctx, prefix)
	if err != nil {
		return nil, fsError("readdir", name, err)
	}
	defer func() { _ = l.Close() }()
	entries := make([]fs.DirEntry, 0)
	for l.Next(f.ctx) {
		key := l.Entry().Path()
		if key == prefix {
			continue
		}
		child := strings.TrimSuffix(key, "/")
		if !validFSPath(child) || child == "." || path.Dir(child) != name {
			err = fmt.Errorf("%w: invalid child %q", fs.ErrInvalid, key)
			break
		}
		entries = append(entries, fsEntry{fsys: f, name: child, dir: strings.HasSuffix(key, "/")})
	}
	if err == nil {
		err = l.Error()
	}
	slices.SortFunc(entries, func(a, b fs.DirEntry) int { return strings.Compare(a.Name(), b.Name()) })
	for i := 1; i < len(entries); i++ {
		if entries[i-1].Name() == entries[i].Name() {
			err = errors.Join(err, fmt.Errorf("%w: duplicate name %q", fs.ErrInvalid, entries[i].Name()))
			entries = entries[:i-1]
			break
		}
	}
	return entries, fsError("readdir", name, err)
}

type fsEntry struct {
	fsys *operatorFS
	name string
	dir  bool
}

func (e fsEntry) Name() string { return path.Base(e.name) }
func (e fsEntry) IsDir() bool  { return e.dir }
func (e fsEntry) Type() fs.FileMode {
	if e.dir {
		return fs.ModeDir
	}
	return 0
}

// Listings can omit size and modification time. Fetch them only on demand.
func (e fsEntry) Info() (fs.FileInfo, error) { return e.fsys.Stat(e.name) }

type fsInfo struct {
	name string
	meta *Metadata
}

func (i *fsInfo) Name() string { return path.Base(i.name) }
func (i *fsInfo) IsDir() bool  { return i.meta.IsDir() }
func (i *fsInfo) Size() int64  { return int64(i.meta.ContentLength()) }
func (i *fsInfo) Mode() fs.FileMode {
	if i.IsDir() {
		return fs.ModeDir | 0555
	}
	return 0444
}
func (i *fsInfo) ModTime() time.Time { return i.meta.LastModified() }
func (i *fsInfo) Sys() any           { return nil }

type fsFile struct {
	fsys    *operatorFS
	info    *fsInfo
	reader  *Reader
	entries []fs.DirEntry
	listErr error
	closed  bool
}

func (f *fsFile) Stat() (fs.FileInfo, error) {
	if f.closed {
		return nil, fsError("stat", f.info.name, fs.ErrClosed)
	}
	return f.info, nil
}

func (f *fsFile) Read(p []byte) (int, error) {
	if f.closed {
		return 0, fsError("read", f.info.name, fs.ErrClosed)
	}
	if f.info.IsDir() {
		return 0, fsError("read", f.info.name, fs.ErrInvalid)
	}
	n, err := f.reader.ReadContext(f.fsys.ctx, p)
	return n, fsError("read", f.info.name, err)
}

func (f *fsFile) Seek(offset int64, whence int) (int64, error) {
	if f.closed {
		return 0, fsError("seek", f.info.name, fs.ErrClosed)
	}
	if f.info.IsDir() {
		return 0, fsError("seek", f.info.name, fs.ErrInvalid)
	}
	pos, err := f.reader.SeekContext(f.fsys.ctx, offset, whence)
	return pos, fsError("seek", f.info.name, err)
}

func (f *fsFile) ReadDir(n int) ([]fs.DirEntry, error) {
	if f.closed {
		return nil, fsError("readdir", f.info.name, fs.ErrClosed)
	}
	if !f.info.IsDir() {
		return nil, fsError("readdir", f.info.name, fs.ErrInvalid)
	}
	if f.entries == nil && f.listErr == nil {
		f.entries, f.listErr = f.fsys.list(f.info.name)
	}
	if n > 0 && len(f.entries) == 0 && f.listErr == nil {
		return nil, io.EOF
	}
	if n <= 0 || n > len(f.entries) {
		n = len(f.entries)
	}
	batch := f.entries[:n:n]
	f.entries = f.entries[n:]
	if len(f.entries) == 0 {
		return batch, f.listErr
	}
	return batch, nil
}

func (f *fsFile) Close() error {
	f.closed = true
	f.entries = nil
	if f.reader != nil {
		return f.reader.Close()
	}
	return nil
}
