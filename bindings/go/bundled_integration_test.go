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

//go:build !opendal_external_lib && ((linux && !android && (amd64 || arm64)) || (darwin && !ios && arm64) || (windows && (amd64 || arm64)))

package opendal

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/apache/opendal/bindings/go/internal/bundled"
	"github.com/klauspost/compress/zstd"
)

func TestBundledCache(t *testing.T) {
	if fixture := os.Getenv("OPENDAL_TEST_BUNDLED_FIXTURE"); fixture != "" {
		data, err := os.ReadFile(fixture)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(data, &bundled.Current); err != nil {
			t.Fatal(err)
		}
		// Both child processes wait on the same gate before loading.
		if _, err := io.Copy(io.Discard, os.Stdin); err != nil {
			t.Fatal(err)
		}
		op, err := NewOperator("memory", nil)
		if err != nil {
			t.Fatal(err)
		}
		defer op.Close()
		if _, err := op.Write(t.Context(), "test", []byte("bundled")); err != nil {
			t.Fatal(err)
		}
		if data, err := op.Read(t.Context(), "test"); err != nil || string(data) != "bundled" {
			t.Fatalf("Read = %q, %v, want bundled, nil", data, err)
		}
		return
	}

	library := findLocalCLibrary(t)
	raw, err := os.ReadFile(library)
	if err != nil {
		t.Fatal(err)
	}
	encoder, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithEncoderLevel(zstd.SpeedFastest))
	if err != nil {
		t.Fatal(err)
	}
	compressed := encoder.EncodeAll(raw, nil)
	if err := encoder.Close(); err != nil {
		t.Fatal(err)
	}
	want := sha256.Sum256(raw)
	encodedSum := sha256.Sum256(compressed)
	id := bundled.Artifact{
		Data:               compressed,
		CompressedSHA256:   hex.EncodeToString(encodedSum[:]),
		UncompressedSHA256: hex.EncodeToString(want[:]),
		UncompressedSize:   int64(len(raw)),
	}
	fixture := filepath.Join(t.TempDir(), "artifact.json")
	data, err := json.Marshal(id)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(fixture, data, 0600); err != nil {
		t.Fatal(err)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}

	name := "libopendal_c.so"
	switch runtime.GOOS {
	case "darwin":
		name = "libopendal_c.dylib"
	case "windows":
		name = "opendal_c.dll"
	}
	for _, state := range []string{"empty", "valid", "corrupted"} {
		t.Run(state, func(t *testing.T) {
			root := t.TempDir()
			dir := filepath.Join(root, id.UncompressedSHA256)
			path := filepath.Join(dir, name)
			var before os.FileInfo
			if state != "empty" {
				if err := os.Mkdir(dir, 0700); err != nil {
					t.Fatal(err)
				}
				seed := raw
				if state == "corrupted" {
					seed = make([]byte, len(raw))
				}
				if err := os.WriteFile(path, seed, 0600); err != nil {
					t.Fatal(err)
				}
				before, err = os.Stat(path)
				if err != nil {
					t.Fatal(err)
				}
			}

			gate, start, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = gate.Close() }()
			defer func() { _ = start.Close() }()
			var commands []*exec.Cmd
			var outputs [2]bytes.Buffer
			for i := range outputs {
				cmd := exec.CommandContext(t.Context(), exe, "-test.run=^TestBundledCache$")
				cmd.Env = append(os.Environ(),
					"OPENDAL_C_LIB_PATH=",
					"OPENDAL_CACHE_DIR="+root,
					"OPENDAL_TEST_BUNDLED_FIXTURE="+fixture,
				)
				cmd.Stdin = gate
				cmd.Stdout, cmd.Stderr = &outputs[i], &outputs[i]
				if err := cmd.Start(); err != nil {
					for _, child := range commands {
						_ = child.Process.Kill()
						_ = child.Wait()
					}
					t.Fatal(err)
				}
				commands = append(commands, cmd)
			}
			if err := start.Close(); err != nil {
				t.Error(err)
			}
			for i, cmd := range commands {
				if err := cmd.Wait(); err != nil {
					t.Errorf("child %d: %v\n%s", i, err, outputs[i].String())
				}
			}

			cached, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if got := sha256.Sum256(cached); got != want {
				t.Fatalf("cached SHA-256 = %x, want %x", got, want)
			}
			entries, err := os.ReadDir(dir)
			if err != nil {
				t.Fatal(err)
			}
			if len(entries) != 1 || entries[0].Name() != name {
				t.Fatalf("cache contains extra files: %v", entries)
			}
			if state == "valid" {
				after, err := os.Stat(path)
				if err != nil || !os.SameFile(before, after) {
					t.Fatalf("valid cache file was replaced: %v", err)
				}
			}
		})
	}
}
