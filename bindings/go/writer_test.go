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
	"bytes"
	"errors"
	"io"
	"testing"
)

type writeToSentinelReader struct {
	data         []byte
	offset       int
	err          error
	readCalls    int
	writeToCalls int
}

func (r *writeToSentinelReader) Read(p []byte) (int, error) {
	r.readCalls++
	if r.offset >= len(r.data) {
		if r.err != nil {
			return 0, r.err
		}
		return 0, io.EOF
	}
	n := copy(p, r.data[r.offset:])
	r.offset += n
	return n, nil
}

func (r *writeToSentinelReader) WriteTo(io.Writer) (int64, error) {
	r.writeToCalls++
	return 0, errors.New("WriteTo must not be called")
}

func TestWriterReadFromCopiesAndIgnoresWriteTo(t *testing.T) {
	payload := bytes.Repeat([]byte("opendal-"), copyBufferSize/8+123)
	var written []byte
	ffi := &bindings{
		cWriterWrite: func(_ *opendalWriter, b *opendalBytes, _ *opendalCancelToken, size *uint) *opendalError {
			chunk := parseBytes(*b)
			written = append(written, chunk...)
			*size = uint(len(chunk))
			return nil
		},
	}

	w := &Writer{inner: newTestWriterHandle(), ffi: ffi}
	src := &writeToSentinelReader{data: payload}
	n, err := w.ReadFrom(src)
	if err != nil {
		t.Fatalf("ReadFrom failed: %v", err)
	}
	if n != int64(len(payload)) {
		t.Fatalf("ReadFrom wrote %d bytes, want %d", n, len(payload))
	}
	if !bytes.Equal(written, payload) {
		t.Fatalf("written payload mismatch (len %d vs %d)", len(written), len(payload))
	}
	if src.writeToCalls != 0 {
		t.Fatalf("WriteTo called %d times, want 0", src.writeToCalls)
	}
}

func TestWriterReadFromEmptyAndErrors(t *testing.T) {
	writeCalls := 0
	ffi := &bindings{
		cWriterWrite: func(_ *opendalWriter, _ *opendalBytes, _ *opendalCancelToken, _ *uint) *opendalError {
			writeCalls++
			return nil
		},
	}
	w := &Writer{inner: newTestWriterHandle(), ffi: ffi}

	n, err := w.ReadFrom(bytes.NewReader(nil))
	if err != nil || n != 0 || writeCalls != 0 {
		t.Fatalf("empty ReadFrom = (%d, %v) with %d writes, want (0, nil) with 0 writes", n, err, writeCalls)
	}

	readErr := errors.New("source read error")
	src := &writeToSentinelReader{data: []byte("abc"), err: readErr}
	ffi.cWriterWrite = func(_ *opendalWriter, b *opendalBytes, _ *opendalCancelToken, size *uint) *opendalError {
		*size = uint(b.len)
		return nil
	}
	n, err = w.ReadFrom(src)
	if !errors.Is(err, readErr) || n != 3 {
		t.Fatalf("ReadFrom with read error = (%d, %v), want (3, %v)", n, err, readErr)
	}
}
