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
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"
	"unsafe"
)

func TestABISymbolsAgainstHeader(t *testing.T) {
	header, err := os.ReadFile("../c/include/opendal.h")
	if errors.Is(err, os.ErrNotExist) {
		t.Skip("the C header is outside this Go module")
	}
	if err != nil {
		t.Fatal(err)
	}
	declaration := regexp.MustCompile("(?m)^[a-zA-Z_][^\n]*\\b(opendal_[a-z0-9_]+)\\(")
	declared := map[string]bool{}
	for _, match := range declaration.FindAllSubmatch(header, -1) {
		declared[string(match[1])] = true
	}

	ffi := new(bindings)
	registered := map[string]bool{}
	for _, symbol := range append(ffi.abiSymbols(), ffi.operationSymbols()...) {
		if !declared[symbol.name] {
			t.Errorf("%s is absent from opendal.h", symbol.name)
		}
		if registered[symbol.name] {
			t.Errorf("%s is registered more than once", symbol.name)
		}
		registered[symbol.name] = true
	}
}

// Each case starts a fresh process because the first load is terminal for that
// process. Changing the path after it starts must not change the selected ABI.
func TestLibraryProcess(t *testing.T) {
	if expectation := os.Getenv("OPENDAL_TEST_LIBRARY_RESULT"); expectation != "" {
		op, err := NewOperator("memory", nil)
		switch expectation {
		case "success":
			if err != nil {
				t.Fatal(err)
			}
			if _, err := op.Write(t.Context(), "held", []byte("native reader")); err != nil {
				t.Fatal(err)
			}
			reader, err := op.Reader(t.Context(), "held")
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = reader.Close() }()
			op.Close()
			if data, err := io.ReadAll(reader); string(data) != "native reader" || err != nil {
				t.Fatalf("Read after Operator.Close = %q, %v", data, err)
			}
			t.Setenv("OPENDAL_C_LIB_PATH", "does-not-exist")
			again, err := NewOperatorFromURI("memory:///second_root/", nil)
			if err != nil {
				t.Fatalf("second operator after changing environment: %v", err)
			}
			defer again.Close()
			if again.ffi != op.ffi || again.Info().GetRoot() != "/second_root/" {
				t.Fatal("second operator did not reuse the process bindings or preserve its URI root")
			}
		default:
			if op != nil || err == nil || !strings.Contains(err.Error(), expectation) {
				t.Fatalf("NewOperator = %v, %v, want an error containing %q", op, err, expectation)
			}
			t.Setenv("OPENDAL_C_LIB_PATH", os.Getenv("OPENDAL_TEST_VALID_LIBRARY"))
			if op, again := NewOperator("memory", nil); op != nil || again != err {
				t.Fatalf("retry after fixing the environment = %v, %v, want saved error %v", op, again, err)
			}
		}
		return
	}

	validPath, err := filepath.Abs(findLocalCLibrary(t))
	if err != nil {
		t.Fatal(err)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cache := filepath.Join(t.TempDir(), "cache")
	run := func(t *testing.T, override, expectation string, extraEnv ...string) {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), exe, "-test.run=^TestLibraryProcess$")
		cmd.Dir = filepath.Dir(validPath)
		cmd.Env = append(os.Environ(),
			"OPENDAL_C_LIB_PATH="+override,
			"OPENDAL_CACHE_DIR="+cache,
			"OPENDAL_TEST_VALID_LIBRARY="+validPath,
			"OPENDAL_TEST_LIBRARY_RESULT="+expectation,
		)
		cmd.Env = append(cmd.Env, extraEnv...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("library test: %v\n%s", err, out)
		}
		if _, err := os.Stat(cache); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("loading %q touched the cache: stat = %v", override, err)
		}
	}

	t.Run("absolute", func(t *testing.T) { run(t, validPath, "success") })
	t.Run("relative", func(t *testing.T) { run(t, filepath.Base(validPath), "success") })
	t.Run("missing_override", func(t *testing.T) { run(t, "missing.so", "missing.so") })
	if runtime.GOOS == "linux" {
		t.Run("system_library", func(t *testing.T) {
			dir := t.TempDir()
			if err := os.Symlink(validPath, filepath.Join(dir, "libopendal_c.so")); err != nil {
				t.Fatal(err)
			}
			run(t, "", "success", "LD_LIBRARY_PATH="+dir)
		})
	}

	t.Run("abi", func(t *testing.T) {
		if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
			t.Skip("the ABI fixtures use a Unix C compiler")
		}
		cc, err := exec.LookPath("cc")
		if err != nil {
			t.Skip("a C compiler is required for ABI mismatch fixtures")
		}
		wantSize := unsafe.Sizeof(opendalCapability{})
		for _, tc := range []struct {
			name    string
			version int
			size    uintptr
			want    string
		}{
			{"abi_1", 1, wantSize, "ABI version 1, want 3"},
			{"abi_2", 2, wantSize, "ABI version 2, want 3"},
			{"future_abi", expectedABIVersion + 1, wantSize, "ABI version 4, want 3"},
			{"small_snapshot", expectedABIVersion, wantSize - 8, "capability size"},
			{"larger_snapshot", expectedABIVersion, wantSize + 8, "resolve opendal_bytes_free"},
			{"missing_symbol", expectedABIVersion, wantSize, "resolve opendal_bytes_free"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "abi.c")
				source := fmt.Sprintf("#include <stdint.h>\nuint32_t opendal_c_abi_version(void) { return %d; }\nuintptr_t opendal_c_capability_size(void) { return %d; }\nconst char *opendal_c_version(void) { return \"test\"; }\n", tc.version, tc.size)
				if err := os.WriteFile(path, []byte(source), 0600); err != nil {
					t.Fatal(err)
				}
				lib := filepath.Join(filepath.Dir(path), "abi.so")
				cmd := exec.CommandContext(t.Context(), cc, "-shared", "-fPIC", "-o", lib, path)
				if out, err := cmd.CombinedOutput(); err != nil {
					t.Fatalf("build ABI fixture: %v\n%s", err, out)
				}
				run(t, lib, tc.want)
			})
		}
	})
}

func TestLiveCOperatorFromURI(t *testing.T) {
	requireLocalCLibrary(t)
	for _, tc := range []struct {
		name string
		uri  string
		opts OperatorOptions
		root string
	}{
		{"path", "memory:///root_with_underscores/", nil, "/root_with_underscores/"},
		{"query", "memory:///?root=query_with_underscores", nil, "/query_with_underscores/"},
		{"options", "memory:///root_with_underscores/", OperatorOptions{"root": "override_with_underscores"}, "/override_with_underscores/"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			op, err := NewOperatorFromURI(tc.uri, tc.opts, WithRetry())
			if err != nil {
				t.Fatal(err)
			}
			defer op.Close()
			if got := op.Info().GetRoot(); got != tc.root {
				t.Fatalf("operator root = %q, want %q", got, tc.root)
			}
			if _, err := op.Write(t.Context(), "file_name", []byte("URI")); err != nil {
				t.Fatal(err)
			}
			if got, err := op.Read(t.Context(), "file_name"); string(got) != "URI" || err != nil {
				t.Fatalf("Read = %q, %v, want URI, nil", got, err)
			}
		})
	}
	_, err := NewOperator("never_registered", nil)
	var native *Error
	if !errors.As(err, &native) || native.Code() != CodeUnsupported || !strings.Contains(native.Message(), "never-registered") {
		t.Fatalf("unknown scheme error = %v, want CodeUnsupported for never-registered", err)
	}
}
