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

package opendal_test

import (
	"context"
	"crypto/rand"
	"fmt"
	"math/big"
	"reflect"
	"runtime"
	"strings"
	"testing"

	opendal "github.com/apache/opendal/bindings/go"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

const defaultContentMaxSize uint = 4 * 1024 * 1024

type behaviorTest = func(ctx context.Context, assert *require.Assertions, op *opendal.Operator, fixture *fixture)

type behaviorCase struct {
	name    string
	enabled bool
	run     behaviorTest
}

type suite struct{ tests []behaviorCase }

// Register unsupported cases too, so -run and capabilities cannot hide invalid setup skips.
func (s *suite) add(enabled bool, tests ...behaviorTest) {
	for _, test := range tests {
		fullName := runtime.FuncForPC(reflect.ValueOf(test).Pointer()).Name()
		name := strings.TrimPrefix(fullName[strings.LastIndexByte(fullName, '.')+1:], "test")
		s.tests = append(s.tests, behaviorCase{name, enabled, test})
	}
}

func TestBehavior(t *testing.T) {
	for _, test := range cases.tests {
		if *ignored && !skipped[test.name] {
			continue
		}
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			if skipped[test.name] && !*ignored {
				t.Skipf("%s: %s", skipKey, test.name)
			}
			if !test.enabled {
				t.Skipf("required capabilities unavailable for %s", test.name)
			}
			f := &fixture{t: t, op: op}
			t.Cleanup(f.Cleanup)
			test.run(t.Context(), require.New(t), op, f)
		})
	}
}

func assertErrorCode(err error) opendal.ErrorCode {
	return err.(*opendal.Error).Code()
}

func genBytesWithRange(min, max uint) ([]byte, uint) {
	diff := max - min
	n, _ := rand.Int(rand.Reader, big.NewInt(int64(diff+1)))
	size := uint(n.Int64()) + min

	content := make([]byte, size)

	_, _ = rand.Read(content)

	return content, size
}

func genFixedBytes(size uint) []byte {
	content, _ := genBytesWithRange(size, size)
	return content
}

func genOffsetLength(size uint) (int64, int64) {
	if size == 0 {
		return 0, 0
	}
	offset, _ := rand.Int(rand.Reader, big.NewInt(int64(size)))
	length, _ := rand.Int(rand.Reader, big.NewInt(int64(size)-offset.Int64()))
	return offset.Int64(), length.Int64() + 1
}

func TestBehaviorReadRangeGeneration(t *testing.T) {
	offset, length := genOffsetLength(0)
	require.Zero(t, offset)
	require.Zero(t, length)

	for _, size := range []uint{1, 2, defaultContentMaxSize} {
		offset, length := genOffsetLength(size)
		require.GreaterOrEqual(t, offset, int64(0))
		require.Positive(t, length)
		require.LessOrEqual(t, offset+length, int64(size))
	}
}

type fixture struct {
	op *opendal.Operator
	t  *testing.T

	paths []string
}

func (f *fixture) NewDirPath() string {
	path := fmt.Sprintf("%s/", uuid.NewString())
	f.PushPath(path)

	return path
}

func (f *fixture) NewFilePath() string {
	path := uuid.NewString()
	f.PushPath(path)

	return path
}

func (f *fixture) NewFile() (string, []byte, uint) {
	return f.NewFileWithPath(uuid.NewString())
}

func (f *fixture) NewFileWithPath(path string) (string, []byte, uint) {
	maxSize := contentMaxSize(f.op.Info().GetCapability())
	return f.NewFileWithRange(path, 1, maxSize)
}

func (f *fixture) NewFileWithRange(path string, min, max uint) (string, []byte, uint) {
	f.PushPath(path)

	content, size := genBytesWithRange(min, max)
	return path, content, size
}

func contentMaxSize(cap *opendal.Capability) uint {
	maxSize := cap.WriteTotalMaxSize()
	if maxSize == 0 || maxSize > uint64(defaultContentMaxSize) {
		return defaultContentMaxSize
	}
	return uint(maxSize)
}

func (f *fixture) Cleanup() {
	if !f.op.Info().GetCapability().Delete() {
		return
	}

	for i := len(f.paths) - 1; i >= 0; i-- {
		f.op.Delete(context.Background(), f.paths[i])
	}
}

func (f *fixture) PushPath(path string) string {
	f.paths = append(f.paths, path)

	return path
}
