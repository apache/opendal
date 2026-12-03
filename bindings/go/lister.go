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
	"runtime"
	"sync"
)

// ErrListerClosed reports that a Lister is used after Close released it.
var ErrListerClosed = errors.New("opendal: lister is closed")

// List returns a Lister to iterate over entries that start with the given path.
//
// # Parameters
//
//   - ctx: The context controlling cancellation and deadlines.
//   - path: The starting path for listing entries.
//   - opts: Optional functional options to configure the list operation.
//
// # Returns
//
//   - *Lister: A new Lister instance for iterating over entries.
//   - error: An error if the listing operation fails, or nil if successful.
//
// # Example
//
//	func exampleList(ctx context.Context, op *opendal.Operator) {
//		// List without options
//		lister, err := op.List(ctx, "test/")
//		if err != nil {
//			log.Fatal(err)
//		}
//		defer lister.Close()
//
//		// List with recursive option
//		lister, err = op.List(ctx, "test/", opendal.ListWithRecursive(true))
//		if err != nil {
//			log.Fatal(err)
//		}
//		defer lister.Close()
//
//		for lister.Next(ctx) {
//			entry := lister.Entry()
//			fmt.Printf("Path: %s\n", entry.Path())
//		}
//		if err := lister.Error(); err != nil {
//			log.Printf("Error during listing: %v", err)
//		}
//	}
//
// Note: Always check lister.Error() after the loop to catch any errors that
// occurred during iteration.
func (op *Operator) List(ctx context.Context, path string, opts ...WithListFn) (*Lister, error) {
	opInner, release, err := op.acquire()
	if err != nil {
		return nil, err
	}
	defer release()
	if err := checkContext(ctx); err != nil {
		return nil, err
	}

	var cOpts *opendalListOptions
	if len(opts) > 0 {
		cOpts, err = newOpendalListOptions(op.ffi, parseListOptions(opts...))
		if err != nil {
			return nil, err
		}
		defer op.ffi.cListOptionsFree(cOpts)
	}
	listerInner, err := withCancelTokenValue(op.ffi, ctx, func(token *opendalCancelToken) (*opendalLister, error) {
		return op.ffi.operatorListWith(opInner, path, cOpts, token)
	})
	if err != nil {
		return nil, err
	}
	return &Lister{
		inner: listerInner,
		ffi:   op.ffi,
	}, nil
}

// Lister provides a mechanism for listing entries at a specified path.
//
// Lister is a wrapper around the C-binding function `opendal_operator_list_with_cancel`. It allows
// for efficient iteration over entries in a storage system.
//
// # Usage
//
// Lister should be used in conjunction with its Next() and Entry() methods to
// iterate through entries. The iteration ends when there are no more entries
// or when an error occurs.
//
// # Behavior
//
//   - Next() returns false when there are no more entries or if an error has occurred.
//   - Entry() returns nil if there are no more entries or if an error has been encountered.
//
// # Example
//
//	lister, err := op.List(ctx, "path/to/list")
//	if err != nil {
//		log.Fatal(err)
//	}
//
//	for lister.Next(ctx) {
//		entry := lister.Entry()
//		// Process the entry
//		fmt.Println(entry.Name())
//	}
type Lister struct {
	// mu serializes access to inner. The C lister hands out a &mut to the
	// underlying Rust lister, so two goroutines calling in at once would alias
	// it, which is undefined behavior rather than merely a data race.
	mu    sync.Mutex
	inner *opendalLister
	ffi   *bindings
	entry *Entry
	err   error
}

// This method implements the io.Closer interface. It should be called when
// the Lister is no longer needed to ensure proper resource cleanup.
//
// Close is safe to call more than once; further calls are no-ops returning
// nil. Next on a closed Lister returns false and Error reports
// ErrListerClosed.
func (l *Lister) Close() error {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.inner == nil {
		return nil
	}
	l.ffi.cListerFree(l.inner)
	l.inner = nil
	return nil
}

// Error returns the error, if any, that stopped the last Next call.
func (l *Lister) Error() error {
	if l == nil {
		return ErrListerClosed
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.err
}

// Next advances the Lister to the next entry in the list.
//
// This method must be called before accessing the current entry. It prepares
// the next entry for reading and indicates whether there are more entries
// to process.
//
// # Returns
//
//   - bool: true if there is another entry to process, false if the end of the list
//     has been reached or an error occurred.
//
// # Usage
//
// Next should be used in a loop condition to iterate through all entries:
//
//	for lister.Next(ctx) {
//		entry := lister.Entry()
//		// Process the entry
//	}
//
// # Error Handling
//
// If an error occurs during iteration, Next will return false. The error
// can then be retrieved by calling the Error method on the Lister.
//
// # Example
//
//	lister, err := op.List(ctx, "path/to/list")
//	if err != nil {
//		log.Fatal(err)
//	}
//
//	for lister.Next(ctx) {
//		entry := lister.Entry()
//		fmt.Println(entry.Name())
//	}
//
// Next on a closed Lister returns false and reports ErrListerClosed through
// Error.
func (l *Lister) Next(ctx context.Context) bool {
	if l == nil {
		return false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.inner == nil {
		l.err = ErrListerClosed
		l.entry = nil
		return false
	}
	inner, err := withCancelTokenValue(l.ffi, ctx, func(token *opendalCancelToken) (*opendalEntry, error) {
		return l.ffi.listerNext(l.inner, token)
	})
	if inner == nil || err != nil {
		l.err = err
		l.entry = nil
		return false
	}

	entry := newEntry(l.ffi, inner)

	l.err = nil
	l.entry = entry
	return true
}

// Entry returns the current Entry in the list.
// Returns nil if there are no more entries
func (l *Lister) Entry() *Entry {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.entry
}

// Entry represents a path and its associated metadata as returned by Lister.
//
// An Entry provides basic information about a file or directory encountered
// during a list operation. It contains the path of the item and minimal metadata.
//
// # Usage
//
// Entries are typically obtained through iteration of a Lister:
//
//	for lister.Next(ctx) {
//		entry := lister.Entry()
//		// Process the entry
//		fmt.Println(entry.Name())
//		if m := entry.Metadata(); m != nil {
//			fmt.Printf("Size: %d\n", m.ContentLength())
//		}
//	}
//
// # Metadata
//
// Use Metadata() to retrieve metadata populated during the list operation.
//
// # Methods
//
// Entry provides the following methods:
//   - Name(): Returns the name of the entry (last component of the path).
//   - Path(): Returns the full path of the entry.
//   - Metadata(): Returns metadata collected during listing, if available.
type Entry struct {
	name string
	path string
	meta *Metadata
}

func newEntry(ffi *bindings, inner *opendalEntry) *Entry {
	name := ffi.entryName(inner)
	path := ffi.entryPath(inner)

	var meta *Metadata
	if m := ffi.cEntryMetadata(inner); m != nil {
		meta = newMetadata(ffi, m)
	}

	ffi.cEntryFree(inner)

	return &Entry{
		name: name,
		path: path,
		meta: meta,
	}
}

// Name returns the last component of the entry's path.
func (e *Entry) Name() string {
	return e.name
}

// Path returns the full path of the entry.
func (e *Entry) Path() string {
	return e.path
}

// Metadata returns the metadata associated with this entry, as reported by the
// underlying storage service during the list operation.
func (e *Entry) Metadata() *Metadata {
	return e.meta
}

func (ffi *bindings) operatorListWith(op *opendalOperator, path string, opts *opendalListOptions, cancel *opendalCancelToken) (*opendalLister, error) {
	bytePath, err := BytePtrFromString(path)
	if err != nil {
		return nil, err
	}
	var lister *opendalLister
	e := ffi.cOperatorListWith(op, bytePath, opts, cancel, &lister)
	runtime.KeepAlive(bytePath)
	if e != nil {
		return nil, parseError(ffi, e)
	}
	return lister, nil
}

func (ffi *bindings) listerNext(l *opendalLister, cancel *opendalCancelToken) (*opendalEntry, error) {
	var entry *opendalEntry
	e := ffi.cListerNext(l, cancel, &entry)
	if e != nil {
		return nil, parseError(ffi, e)
	}
	return entry, nil
}

func (ffi *bindings) entryName(e *opendalEntry) string {
	return copyCStringAndFree(ffi.cEntryName(e), ffi.cStringFree)
}

func (ffi *bindings) entryPath(e *opendalEntry) string {
	return copyCStringAndFree(ffi.cEntryPath(e), ffi.cStringFree)
}
