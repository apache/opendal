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

package loader

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"

	"github.com/apache/opendal/bindings/go/internal/bundled"
	"github.com/klauspost/compress/zstd"
)

func bundledLibrary() (string, error) {
	if bundled.Current.Data == nil {
		return "", nil
	}
	return extract(bundled.Current)
}

func extract(artifact bundled.Artifact) (string, error) {
	compressed := sha256.Sum256(artifact.Data)
	if hex.EncodeToString(compressed[:]) != artifact.CompressedSHA256 {
		return "", fmt.Errorf("compressed SHA-256 mismatch")
	}
	want, err := hex.DecodeString(artifact.UncompressedSHA256)
	if err != nil || len(want) != sha256.Size {
		return "", fmt.Errorf("invalid uncompressed SHA-256")
	}
	if artifact.UncompressedSize <= 0 || artifact.UncompressedSize == math.MaxInt64 {
		return "", fmt.Errorf("invalid uncompressed size %d", artifact.UncompressedSize)
	}

	root := os.Getenv("OPENDAL_CACHE_DIR")
	if root == "" {
		cache, err := os.UserCacheDir()
		if err != nil {
			return "", fmt.Errorf("find user cache directory: %w (set OPENDAL_CACHE_DIR)", err)
		}
		root = filepath.Join(cache, "opendal-go")
	}
	dir, err := filepath.Abs(filepath.Join(root, hex.EncodeToString(want)))
	if err != nil {
		return "", fmt.Errorf("resolve OpenDAL cache directory: %w", err)
	}
	path := filepath.Join(dir, libraryName())
	if validCacheFile(path, want, artifact.UncompressedSize) {
		return path, nil
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return "", err
	}

	file, err := os.CreateTemp(dir, libraryName()+".*.tmp")
	if err != nil {
		return "", err
	}
	tmp := file.Name()
	defer func() { _ = os.Remove(tmp) }()
	defer func() { _ = file.Close() }()

	decoder, err := zstd.NewReader(bytes.NewReader(artifact.Data), zstd.WithDecoderConcurrency(1))
	if err != nil {
		return "", fmt.Errorf("open zstd payload: %w", err)
	}
	defer decoder.Close()

	hash := sha256.New()
	n, err := io.Copy(io.MultiWriter(file, hash), io.LimitReader(decoder, artifact.UncompressedSize+1))
	if err != nil {
		return "", fmt.Errorf("extract to %q: %w", tmp, err)
	}
	if n != artifact.UncompressedSize {
		return "", fmt.Errorf("uncompressed size %d, want %d", n, artifact.UncompressedSize)
	}
	if !bytes.Equal(hash.Sum(nil), want) {
		return "", fmt.Errorf("uncompressed SHA-256 mismatch")
	}
	if err := file.Sync(); err != nil {
		return "", err
	}
	if err := file.Close(); err != nil {
		return "", err
	}
	if err := os.Rename(tmp, path); err != nil {
		// Windows may refuse to replace a DLL another process has loaded.
		if runtime.GOOS != "windows" || !validCacheFile(path, want, artifact.UncompressedSize) {
			return "", err
		}
	}
	return path, nil
}

func validCacheFile(path string, want []byte, size int64) bool {
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() != size {
		return false
	}
	file, err := os.Open(path)
	if err != nil {
		return false
	}
	defer func() { _ = file.Close() }()

	hash := sha256.New()
	n, err := io.Copy(hash, io.LimitReader(file, size+1))
	return err == nil && n == size && bytes.Equal(hash.Sum(nil), want)
}
