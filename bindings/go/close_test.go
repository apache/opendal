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
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"
)

// The opendal* handle types are zero-sized, so every &opendalX{} shares
// runtime.zerobase and pointer-identity assertions on them hold no matter which
// handle the code passed. Backing each handle with a byte gives it its own
// address, like newTestDeleterHandle does for the deleter.
func newTestOperatorHandle() *opendalOperator {
	return (*opendalOperator)(unsafe.Pointer(new(byte)))
}

func newTestReaderHandle() *opendalReader {
	return (*opendalReader)(unsafe.Pointer(new(byte)))
}

func newTestWriterHandle() *opendalWriter {
	return (*opendalWriter)(unsafe.Pointer(new(byte)))
}

func newTestListerHandle() *opendalLister {
	return (*opendalLister)(unsafe.Pointer(new(byte)))
}

func newTestCopierHandle() *opendalCopier {
	return (*opendalCopier)(unsafe.Pointer(new(byte)))
}

func newTestMetadataHandle() *opendalMetadata {
	return (*opendalMetadata)(unsafe.Pointer(new(byte)))
}

func TestOperatorCloseFreesOnceAndBlocksLaterOperations(t *testing.T) {
	opInner := newTestOperatorHandle()
	freed := 0
	checks := 0

	ffi := &bindings{}
	ffi.cOperatorFree = func(op *opendalOperator) {
		if op != opInner {
			t.Fatalf("freed operator = %p, want %p", op, opInner)
		}
		freed++
	}
	ffi.cOperatorCheck = func(op *opendalOperator, _ *opendalCancelToken) *opendalError {
		if op != opInner {
			t.Fatalf("checked operator = %p, want %p", op, opInner)
		}
		checks++
		return nil
	}

	op := &Operator{ffi: ffi, inner: opInner}
	op.Close()
	// The second Close is the deferred-call pattern: it must not touch the
	// native library again.
	op.Close()
	if freed != 1 {
		t.Fatalf("operator freed %d times, want 1", freed)
	}
	if err := op.Check(context.Background()); !errors.Is(err, ErrOperatorClosed) {
		t.Fatalf("Check after Close = %v, want ErrOperatorClosed", err)
	}
	if _, err := op.Read(context.Background(), "file.txt"); !errors.Is(err, ErrOperatorClosed) {
		t.Fatalf("Read after Close = %v, want ErrOperatorClosed", err)
	}
	if info := op.Info(); info != nil {
		t.Fatalf("Info after Close = %v, want nil", info)
	}
	if checks != 0 {
		t.Fatalf("Check crossed into FFI %d times after Close, want 0", checks)
	}
}

// TestOperatorMethodsFailCleanlyAfterClose covers every Operator method that
// uses the native handle: on a closed, zero-value, or nil Operator each must
// return ErrOperatorClosed (or nil for Info) without resolving a single FFI
// symbol. The fixture binds no operation symbols, so any method that regresses and
// touches the native library panics instead of passing silently.
func TestOperatorMethodsFailCleanlyAfterClose(t *testing.T) {
	ffi := &bindings{}
	ffi.cOperatorFree = func(*opendalOperator) {}
	closed := &Operator{ffi: ffi, inner: newTestOperatorHandle()}
	closed.Close()

	operators := map[string]*Operator{
		"closed":     closed,
		"zero-value": {},
		"nil":        nil,
	}
	bg := context.Background()
	for state, op := range operators {
		t.Run(state, func(t *testing.T) {
			checks := map[string]func(*Operator) error{
				"Check":            func(op *Operator) error { return op.Check(bg) },
				"CreateDir":        func(op *Operator) error { return op.CreateDir(bg, "dir/") },
				"IsExist":          func(op *Operator) error { _, err := op.IsExist(bg, "file.txt"); return err },
				"Rename":           func(op *Operator) error { return op.Rename(bg, "a.txt", "b.txt") },
				"Remove":           func(op *Operator) error { return op.Remove(bg, []string{"a.txt"}) },
				"RemoveEmpty":      func(op *Operator) error { return op.Remove(bg, nil) },
				"RemoveEmptySlice": func(op *Operator) error { return op.Remove(bg, []string{}) },
				"Read":             func(op *Operator) error { _, err := op.Read(bg, "file.txt"); return err },
				"ReadWithOpts": func(op *Operator) error {
					_, err := op.Read(bg, "file.txt", ReadWithRange(0, 1))
					return err
				},
				"Write": func(op *Operator) error { _, err := op.Write(bg, "file.txt", []byte("x")); return err },
				"WriteWithOpts": func(op *Operator) error {
					_, err := op.WriteWith(bg, "file.txt", []byte("x"), &WriteOptions{ContentType: new("text/plain")})
					return err
				},
				"Stat":         func(op *Operator) error { _, err := op.Stat(bg, "file.txt"); return err },
				"StatWithOpts": func(op *Operator) error { _, err := op.Stat(bg, "file.txt", StatWithVersion("v")); return err },
				"Delete":       func(op *Operator) error { return op.Delete(bg, "file.txt") },
				"DeleteWithOpts": func(op *Operator) error {
					return op.Delete(bg, "file.txt", DeleteWithVersion("v"))
				},
				"Copy":         func(op *Operator) error { return op.Copy(bg, "a.txt", "b.txt") },
				"CopyWith":     func(op *Operator) error { return op.CopyWith(bg, "a.txt", "b.txt", &CopyOptions{IfNotExists: true}) },
				"List":         func(op *Operator) error { _, err := op.List(bg, "dir/"); return err },
				"ListWithOpts": func(op *Operator) error { _, err := op.List(bg, "dir/", ListWithRecursive(true)); return err },
				"Reader":       func(op *Operator) error { _, err := op.Reader(bg, "file.txt"); return err },
				"ReaderWithOpts": func(op *Operator) error {
					_, err := op.Reader(bg, "file.txt", ReaderWithVersion("v"))
					return err
				},
				"Writer": func(op *Operator) error { _, err := op.Writer(bg, "file.txt"); return err },
				"WriterWithOpts": func(op *Operator) error {
					_, err := op.WriterWith(bg, "file.txt", &WriteOptions{ContentType: new("text/plain")})
					return err
				},
				"Copier": func(op *Operator) error { _, err := op.Copier(bg, "a.txt", "b.txt"); return err },
				"CopierWith": func(op *Operator) error {
					_, err := op.CopierWith(bg, "a.txt", "b.txt", &CopyOptions{Chunk: 1})
					return err
				},
				"Deleter": func(op *Operator) error { _, err := op.Deleter(bg); return err },
				"WithDeleter": func(op *Operator) error {
					return op.WithDeleter(bg, func(*Deleter) error { return nil })
				},
				"PresignRead": func(op *Operator) error { _, err := op.PresignRead(bg, "file.txt", time.Minute); return err },
				"PresignReadWithOpts": func(op *Operator) error {
					_, err := op.PresignRead(bg, "file.txt", time.Minute, ReadWithVersion("v"))
					return err
				},
				"PresignWrite": func(op *Operator) error { _, err := op.PresignWrite(bg, "file.txt", time.Minute); return err },
				"PresignWriteWithOpts": func(op *Operator) error {
					_, err := op.PresignWriteWith(bg, "file.txt", time.Minute, &WriteOptions{ContentType: new("text/plain")})
					return err
				},
				"PresignDelete": func(op *Operator) error { _, err := op.PresignDelete(bg, "file.txt", time.Minute); return err },
				"PresignDeleteWithOpts": func(op *Operator) error {
					_, err := op.PresignDelete(bg, "file.txt", time.Minute, DeleteWithVersion("v"))
					return err
				},
				"PresignStat": func(op *Operator) error { _, err := op.PresignStat(bg, "file.txt", time.Minute); return err },
				"PresignStatWithOpts": func(op *Operator) error {
					_, err := op.PresignStat(bg, "file.txt", time.Minute, StatWithVersion("v"))
					return err
				},
			}
			for name, check := range checks {
				if err := check(op); !errors.Is(err, ErrOperatorClosed) {
					t.Errorf("%s = %v, want ErrOperatorClosed", name, err)
				}
			}
			if info := op.Info(); info != nil {
				t.Errorf("Info = %v, want nil", info)
			}
		})
	}
}

func TestNilHandleReceivers(t *testing.T) {
	bg := context.Background()
	var op *Operator
	op.Close()
	var r *Reader
	if err := r.Close(); err != nil {
		t.Fatalf("nil Reader Close = %v, want nil", err)
	}
	if _, err := r.Read(make([]byte, 4)); !errors.Is(err, ErrReaderClosed) {
		t.Fatalf("nil Reader Read = %v, want ErrReaderClosed", err)
	}
	if _, err := r.ReadContext(bg, make([]byte, 4)); !errors.Is(err, ErrReaderClosed) {
		t.Fatalf("nil Reader ReadContext = %v, want ErrReaderClosed", err)
	}
	if _, err := r.Seek(0, io.SeekStart); !errors.Is(err, ErrReaderClosed) {
		t.Fatalf("nil Reader Seek = %v, want ErrReaderClosed", err)
	}
	if _, err := r.SeekContext(bg, 0, io.SeekStart); !errors.Is(err, ErrReaderClosed) {
		t.Fatalf("nil Reader SeekContext = %v, want ErrReaderClosed", err)
	}
	var l *Lister
	if err := l.Close(); err != nil {
		t.Fatalf("nil Lister Close = %v, want nil", err)
	}
	if l.Next(bg) {
		t.Fatal("nil Lister Next = true, want false")
	}
	if err := l.Error(); !errors.Is(err, ErrListerClosed) {
		t.Fatalf("nil Lister Error = %v, want ErrListerClosed", err)
	}
	if entry := l.Entry(); entry != nil {
		t.Fatalf("nil Lister Entry = %v, want nil", entry)
	}
	var w *Writer
	if _, err := w.Close(bg); !errors.Is(err, ErrWriterClosed) {
		t.Fatalf("nil Writer Close = %v, want ErrWriterClosed", err)
	}
	if _, err := w.Write([]byte("x")); !errors.Is(err, ErrWriterClosed) {
		t.Fatalf("nil Writer Write = %v, want ErrWriterClosed", err)
	}
	if _, err := w.WriteContext(bg, []byte("x")); !errors.Is(err, ErrWriterClosed) {
		t.Fatalf("nil Writer WriteContext = %v, want ErrWriterClosed", err)
	}
	if _, err := w.ReadFrom(strings.NewReader("x")); !errors.Is(err, ErrWriterClosed) {
		t.Fatalf("nil Writer ReadFrom = %v, want ErrWriterClosed", err)
	}
	var d *Deleter
	if err := d.Close(bg); err != nil {
		t.Fatalf("nil Deleter Close = %v, want nil", err)
	}
	d.Discard()
	if err := d.Delete(bg, "a.txt"); !errors.Is(err, ErrDeleterClosed) {
		t.Fatalf("nil Deleter Delete = %v, want ErrDeleterClosed", err)
	}
	if err := d.Flush(bg); !errors.Is(err, ErrDeleterClosed) {
		t.Fatalf("nil Deleter Flush = %v, want ErrDeleterClosed", err)
	}
	var c *Copier
	if err := c.Close(); err != nil {
		t.Fatalf("nil Copier Close = %v, want nil", err)
	}
	if _, ok, err := c.Next(bg); ok || err != nil {
		t.Fatalf("nil Copier Next = (_, %v, %v), want (_, false, nil)", ok, err)
	}
	if err := c.Abort(bg); err != nil {
		t.Fatalf("nil Copier Abort = %v, want nil", err)
	}
}

func TestReaderReadAfterCloseRejectsEmptyBuffer(t *testing.T) {
	ffi := &bindings{}
	ffi.cReaderFree = func(*opendalReader) {}

	r := &Reader{inner: newTestReaderHandle(), ffi: ffi}
	if err := r.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	// A zero-length read must report the closed state too, so it behaves like
	// Writer.Write on a closed Writer.
	if n, err := r.Read(nil); n != 0 || !errors.Is(err, ErrReaderClosed) {
		t.Fatalf("Read(nil) after Close = (%d, %v), want (0, ErrReaderClosed)", n, err)
	}
}

func TestWriterReadFromAfterCloseReadsNothing(t *testing.T) {
	wInner := newTestWriterHandle()
	freed := 0

	ffi := &bindings{}
	ffi.cWriterFree = func(*opendalWriter) { freed++ }
	ffi.cErrorFree = func(err *opendalError) {}
	ffi.cWriterCloseWithMetadata = func(w *opendalWriter, _ *opendalCancelToken, out **opendalMetadata) *opendalError {
		return &opendalError{code: int32(CodeUnexpected)}
	}
	ffi.cWriterWrite = func(w *opendalWriter, buf *opendalBytes, _ *opendalCancelToken, size *uint) *opendalError {
		t.Fatal("Write crossed into FFI on a closed writer")
		return nil
	}

	w := &Writer{inner: wInner, ffi: ffi}
	if _, err := w.Close(context.Background()); err == nil {
		t.Fatal("Close succeeded, want the stubbed failure")
	}
	if freed != 1 {
		t.Fatalf("writer freed %d times, want 1", freed)
	}
	if n, err := w.ReadFrom(strings.NewReader("data")); n != 0 || !errors.Is(err, ErrWriterClosed) {
		t.Fatalf("ReadFrom after Close = (%d, %v), want (0, ErrWriterClosed)", n, err)
	}
}

func TestCopierStaysQuietAfterClose(t *testing.T) {
	cInner := newTestCopierHandle()
	calls := 0

	ffi := &bindings{}
	ffi.cCopierFree = func(c *opendalCopier) {
		calls++
	}
	ffi.cCopierNext = func(c *opendalCopier, _ *opendalCancelToken, size *uint, hasNext *bool) *opendalError {
		t.Fatal("Next crossed into FFI on a closed copier")
		return nil
	}
	ffi.cCopierAbort = func(c *opendalCopier, _ *opendalCancelToken) *opendalError {
		t.Fatal("Abort crossed into FFI on a closed copier")
		return nil
	}

	c := &Copier{inner: cInner, ffi: ffi}
	if err := c.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("second Close = %v, want nil", err)
	}
	if calls != 1 {
		t.Fatalf("copier freed %d times, want 1", calls)
	}
	if size, ok, err := c.Next(context.Background()); size != 0 || ok || err != nil {
		t.Fatalf("Next after Close = (%d, %v, %v), want (0, false, nil)", size, ok, err)
	}
	if err := c.Abort(context.Background()); err != nil {
		t.Fatalf("Abort after Close = %v, want nil", err)
	}
}

func TestOperatorCloseSerializesWithInFlightCall(t *testing.T) {
	inFlight := make(chan struct{})
	release := make(chan struct{})
	returned := make(chan struct{})
	freed := 0

	ffi := &bindings{}
	ffi.cOperatorCheck = func(*opendalOperator, *opendalCancelToken) *opendalError {
		defer close(returned)
		close(inFlight)
		<-release
		return nil
	}
	ffi.cOperatorFree = func(*opendalOperator) {
		select {
		case <-returned:
		default:
			t.Error("operator freed during native Check")
		}
		freed++
	}

	op := &Operator{ffi: ffi, inner: newTestOperatorHandle()}
	checkDone := make(chan error, 1)
	go func() { checkDone <- op.Check(context.Background()) }()
	<-inFlight
	if op.mu.TryLock() {
		op.mu.Unlock()
		t.Error("Check released the operator lock before the native call returned")
	}

	closeDone := make(chan struct{})
	go func() {
		op.Close()
		close(closeDone)
	}()
	// A pending writer blocks new readers. Wait until Close is queued or
	// has incorrectly returned without waiting for Check.
waitForClose:
	for op.mu.TryRLock() {
		op.mu.RUnlock()
		select {
		case <-closeDone:
			t.Error("Close returned during native Check")
			break waitForClose
		default:
			runtime.Gosched()
		}
	}

	close(release)
	<-closeDone
	if err := <-checkDone; err != nil {
		t.Fatalf("Check failed: %v", err)
	}
	if freed != 1 {
		t.Fatalf("concurrent Close freed operator %d times, want 1", freed)
	}
	// The second, deferred-style Close is a no-op.
	op.Close()
	if freed != 1 {
		t.Fatalf("operator freed %d times, want 1", freed)
	}
}

func TestReaderCloseFreesOnceAndBlocksReuse(t *testing.T) {
	rInner := newTestReaderHandle()
	freed := 0
	reads := 0

	ffi := &bindings{}
	ffi.cReaderFree = func(r *opendalReader) {
		if r != rInner {
			t.Fatalf("freed reader = %p, want %p", r, rInner)
		}
		freed++
	}
	ffi.cReaderRead = func(r *opendalReader, buf *byte, length uint, _ *opendalCancelToken, size *uint) *opendalError {
		reads++
		return nil
	}
	ffi.cReaderSeek = func(r *opendalReader, offset int64, whence int32, _ *opendalCancelToken, pos *uint64) *opendalError {
		reads++
		return nil
	}

	r := &Reader{inner: rInner, ffi: ffi}
	if err := r.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if err := r.Close(); err != nil {
		t.Fatalf("second Close = %v, want nil", err)
	}
	if freed != 1 {
		t.Fatalf("reader freed %d times, want 1", freed)
	}
	if _, err := r.Read(make([]byte, 8)); !errors.Is(err, ErrReaderClosed) {
		t.Fatalf("Read after Close = %v, want ErrReaderClosed", err)
	}
	if _, err := r.Seek(0, io.SeekStart); !errors.Is(err, ErrReaderClosed) {
		t.Fatalf("Seek after Close = %v, want ErrReaderClosed", err)
	}
	if reads != 0 {
		t.Fatalf("read or seek crossed into FFI %d times after Close, want 0", reads)
	}
}

func TestListerCloseFreesOnceAndStopsIteration(t *testing.T) {
	lInner := newTestListerHandle()
	freed := 0
	nexts := 0

	ffi := &bindings{}
	ffi.cListerFree = func(l *opendalLister) {
		if l != lInner {
			t.Fatalf("freed lister = %p, want %p", l, lInner)
		}
		freed++
	}
	ffi.cListerNext = func(l *opendalLister, _ *opendalCancelToken, entry **opendalEntry) *opendalError {
		nexts++
		return nil
	}

	l := &Lister{inner: lInner, ffi: ffi}
	if err := l.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if err := l.Close(); err != nil {
		t.Fatalf("second Close = %v, want nil", err)
	}
	if freed != 1 {
		t.Fatalf("lister freed %d times, want 1", freed)
	}
	if l.Next(context.Background()) {
		t.Fatal("Next after Close = true, want false")
	}
	if err := l.Error(); !errors.Is(err, ErrListerClosed) {
		t.Fatalf("Error after Close = %v, want ErrListerClosed", err)
	}
	if nexts != 0 {
		t.Fatalf("Next crossed into FFI %d times after Close, want 0", nexts)
	}
}

func TestWriterCloseClosesAndFreesOnce(t *testing.T) {
	wInner := newTestWriterHandle()
	meta := newTestMetadataHandle()
	closed := 0
	freed := 0
	writes := 0

	ffi := &bindings{}
	ffi.cWriterCloseWithMetadata = func(w *opendalWriter, _ *opendalCancelToken, out **opendalMetadata) *opendalError {
		if w != wInner {
			t.Fatalf("closed writer = %p, want %p", w, wInner)
		}
		closed++
		*out = meta
		return nil
	}
	ffi.cWriterFree = func(w *opendalWriter) {
		if w != wInner {
			t.Fatalf("freed writer = %p, want %p", w, wInner)
		}
		freed++
	}
	ffi.cWriterWrite = func(w *opendalWriter, buf *opendalBytes, _ *opendalCancelToken, size *uint) *opendalError {
		writes++
		*size = uint(buf.len)
		return nil
	}
	setMinimalMetadataBindings(ffi, t, meta)

	w := &Writer{inner: wInner, ffi: ffi}
	got, err := w.Close(context.Background())
	if err != nil || got == nil {
		t.Fatalf("Close = (%v, %v), want metadata and nil error", got, err)
	}
	if _, err := w.Close(context.Background()); !errors.Is(err, ErrWriterClosed) {
		t.Fatalf("second Close = %v, want ErrWriterClosed", err)
	}
	if closed != 1 {
		t.Fatalf("writer closed natively %d times, want 1", closed)
	}
	if freed != 1 {
		t.Fatalf("writer freed %d times, want 1", freed)
	}
	if _, err := w.Write([]byte("x")); !errors.Is(err, ErrWriterClosed) {
		t.Fatalf("Write after Close = %v, want ErrWriterClosed", err)
	}
	if writes != 0 {
		t.Fatalf("Write crossed into FFI %d times after Close, want 0", writes)
	}
}

func TestWriterCloseReleasesAndReportsFailedNativeClose(t *testing.T) {
	wInner := newTestWriterHandle()
	closed := 0
	freed := 0

	ffi := &bindings{}
	ffi.cErrorFree = func(err *opendalError) {}
	ffi.cWriterCloseWithMetadata = func(w *opendalWriter, _ *opendalCancelToken, out **opendalMetadata) *opendalError {
		closed++
		return &opendalError{code: int32(CodeUnexpected)}
	}
	ffi.cWriterFree = func(w *opendalWriter) { freed++ }

	w := &Writer{inner: wInner, ffi: ffi}
	got, err := w.Close(context.Background())
	var opErr *Error
	if got != nil || !errors.As(err, &opErr) || opErr.Code() != CodeUnexpected {
		t.Fatalf("Close = (%v, %v), want nil and CodeUnexpected", got, err)
	}
	if closed != 1 || freed != 1 {
		t.Fatalf("native close ran %d times and free ran %d times, want 1 and 1", closed, freed)
	}
	if _, err := w.Close(context.Background()); !errors.Is(err, ErrWriterClosed) {
		t.Fatalf("second Close after failed native close = %v, want ErrWriterClosed", err)
	}
	if closed != 1 || freed != 1 {
		t.Fatalf("after second Close: native close ran %d times and free ran %d times, want 1 and 1", closed, freed)
	}
}

func TestClosesRaceWithEachOther(t *testing.T) {
	// Close from a defer plus an explicit call, or two deferred closes through
	// helper wrappers, can run on different goroutines. Each native handle must
	// still be freed exactly once.
	freed := 0
	var freeMu sync.Mutex
	count := func() { freeMu.Lock(); freed++; freeMu.Unlock() }

	ffi := &bindings{}
	ffi.cReaderFree = func(*opendalReader) { count() }
	ffi.cListerFree = func(*opendalLister) { count() }
	ffi.cCopierFree = func(*opendalCopier) { count() }
	ffi.cWriterFree = func(*opendalWriter) { count() }
	ffi.cErrorFree = func(err *opendalError) {}
	ffi.cWriterCloseWithMetadata = func(w *opendalWriter, _ *opendalCancelToken, out **opendalMetadata) *opendalError {
		return &opendalError{code: int32(CodeUnexpected)}
	}
	ffi.cDeleterFree = func(*opendalDeleter) { count() }
	ffi.cDeleterFlush = func(*opendalDeleter, *opendalCancelToken) *opendalError { return nil }
	ffi.cOperatorFree = func(*opendalOperator) { count() }

	reader := &Reader{inner: newTestReaderHandle(), ffi: ffi}
	lister := &Lister{inner: newTestListerHandle(), ffi: ffi}
	copier := &Copier{inner: newTestCopierHandle(), ffi: ffi}
	deleter := &Deleter{inner: newTestDeleterHandle(), ffi: ffi}
	writer := &Writer{inner: newTestWriterHandle(), ffi: ffi}
	operator := &Operator{inner: newTestOperatorHandle(), ffi: ffi}
	closers := []func(){
		func() { _ = reader.Close() },
		func() { _ = lister.Close() },
		func() { _ = copier.Close() },
		func() { _ = deleter.Close(context.Background()) },
		func() { _, _ = writer.Close(context.Background()) },
		operator.Close,
	}

	var wg sync.WaitGroup
	for _, close := range closers {
		for i := 0; i < 4; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				close()
			}()
		}
	}
	wg.Wait()
	if freed != len(closers) {
		t.Fatalf("native handles freed %d times under concurrent Close, want %d", freed, len(closers))
	}
}

// setMinimalMetadataBindings injects the symbols newMetadata needs with empty
// values so tests can exercise the Writer.Close success path without a native
// library.
func setMinimalMetadataBindings(ffi *bindings, t *testing.T, want *opendalMetadata) {
	t.Helper()

	check := func(m *opendalMetadata) {
		t.Helper()
		if m != want {
			t.Fatalf("metadata = %p, want %p", m, want)
		}
	}

	ffi.cMetadataFree = func(m *opendalMetadata) {
		check(m)
	}
	ffi.cMetaLastModified = func(m *opendalMetadata) int64 {
		check(m)
		return -1
	}
	ffi.cMetaIsCurrent = func(m *opendalMetadata) uint8 {
		check(m)
		return 0
	}
	ffi.cMetaCacheControl = func(m *opendalMetadata) *byte {
		check(m)
		return nil
	}
	ffi.cMetaContentDisposition = func(m *opendalMetadata) *byte {
		check(m)
		return nil
	}
	ffi.cMetaContentEncoding = func(m *opendalMetadata) *byte {
		check(m)
		return nil
	}
	ffi.cMetaContentLanguage = func(m *opendalMetadata) *byte {
		check(m)
		return nil
	}
	ffi.cMetaContentLength = func(m *opendalMetadata) uint64 {
		check(m)
		return 0
	}
	ffi.cMetaContentMD5 = func(m *opendalMetadata) *byte {
		check(m)
		return nil
	}
	ffi.cMetaContentType = func(m *opendalMetadata) *byte {
		check(m)
		return nil
	}
	ffi.cMetaETag = func(m *opendalMetadata) *byte {
		check(m)
		return nil
	}
	ffi.cMetaIsDeleted = func(m *opendalMetadata) bool {
		check(m)
		return false
	}
	ffi.cMetaIsFile = func(m *opendalMetadata) bool {
		check(m)
		return false
	}
	ffi.cMetaIsDir = func(m *opendalMetadata) bool {
		check(m)
		return false
	}
	ffi.cMetaMode = func(m *opendalMetadata) uint8 {
		check(m)
		return uint8(EntryModeUnknown)
	}
	ffi.cMetaVersion = func(m *opendalMetadata) *byte {
		check(m)
		return nil
	}
	ffi.cMetaChecksum = func(*opendalMetadata, *opendalBytes) *byte { return nil }
	ffi.cMetaUserMetadata = func(m *opendalMetadata) *opendalMetadataUserMetadata {
		check(m)
		return nil
	}
}
