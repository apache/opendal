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

// pack-companion builds a Go module proxy entry for one native OpenDAL library.
package main

import (
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"go/format"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"text/template"
	"time"

	"github.com/klauspost/compress/zstd"
	"golang.org/x/mod/module"
	"golang.org/x/mod/semver"
	"golang.org/x/mod/sumdb/dirhash"
	modzip "golang.org/x/mod/zip"
)

//go:embed artifact.go.tmpl
var artifactTemplate string

type config struct {
	target, version, timestamp  string
	library, licenses, proxyDir string
}

type identity struct {
	Path               string
	Version            string
	Target             string
	Sum                string
	GoModSum           string
	ZipSHA256          string
	CompressedSHA256   string
	UncompressedSHA256 string
	UncompressedSize   int64
}

func main() {
	var cfg config
	flag.StringVar(&cfg.target, "target", "", "target (linux-amd64, linux-arm64, darwin-arm64, windows-amd64, or windows-arm64)")
	flag.StringVar(&cfg.version, "version", "", "companion module version (e.g. v0.59.5)")
	flag.StringVar(&cfg.timestamp, "time", "", "release timestamp in RFC3339 format")
	flag.StringVar(&cfg.library, "library", "", "path to the zstd-compressed native library")
	flag.StringVar(&cfg.licenses, "licenses", "", "directory with this target's four license and notice files")
	flag.StringVar(&cfg.proxyDir, "proxy-dir", "", "output directory for the Go file proxy")
	flag.Parse()
	if flag.NArg() != 0 {
		flag.Usage()
		os.Exit(2)
	}
	if err := pack(cfg); err != nil {
		fmt.Fprintln(os.Stderr, "pack-companion:", err)
		os.Exit(1)
	}
}

func pack(cfg config) error {
	switch cfg.target {
	case "linux-amd64", "linux-arm64", "darwin-arm64", "windows-amd64", "windows-arm64":
	default:
		return fmt.Errorf("unsupported target %q", cfg.target)
	}
	mod := module.Version{Path: "opendal.apache.org/go/artifacts/" + cfg.target, Version: cfg.version}
	if err := checkVersion(mod); err != nil {
		return err
	}
	stamp, err := time.Parse(time.RFC3339, cfg.timestamp)
	if err != nil {
		return fmt.Errorf("parse -time: %w", err)
	}
	if cfg.library == "" || cfg.licenses == "" || cfg.proxyDir == "" {
		return errors.New("-library, -licenses, and -proxy-dir are required")
	}

	// Validate inputs and write every output before adding the version to list.
	if err := os.MkdirAll(cfg.proxyDir, 0755); err != nil {
		return err
	}
	staging, err := os.MkdirTemp(cfg.proxyDir, ".companion-*")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(staging) }()
	moduleDir := filepath.Join(staging, "module")
	if err := os.Mkdir(moduleDir, 0755); err != nil {
		return err
	}
	for _, name := range []string{"LICENSE", "LICENSE-MPL-2.0.txt", "NOTICE", "THIRD_PARTY_LICENSES"} {
		data, err := os.ReadFile(filepath.Join(cfg.licenses, name))
		if err != nil {
			return err
		}
		if len(data) == 0 {
			return fmt.Errorf("license input %s is empty", name)
		}
		if err := os.WriteFile(filepath.Join(moduleDir, name), data, 0644); err != nil {
			return err
		}
	}

	id := identity{Path: mod.Path, Version: mod.Version, Target: cfg.target}
	payload := filepath.Join(moduleDir, "library.zst")
	if err := addPayload(cfg.library, payload, &id); err != nil {
		return err
	}
	var src strings.Builder
	if err := template.Must(template.New("artifact.go").Parse(artifactTemplate)).Execute(&src, id); err != nil {
		return err
	}
	code, err := format.Source([]byte(src.String()))
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(moduleDir, "artifact.go"), code, 0644); err != nil {
		return err
	}

	goMod := []byte("module " + mod.Path + "\n\ngo 1.26.0\n")
	if err := os.WriteFile(filepath.Join(moduleDir, "go.mod"), goMod, 0644); err != nil {
		return err
	}
	prefix := filepath.Join(staging, mod.Version)
	if err := os.WriteFile(prefix+".mod", goMod, 0644); err != nil {
		return err
	}
	info := struct {
		Version string
		Time    time.Time
	}{mod.Version, stamp.UTC()}
	if err := writeJSON(prefix+".info", info); err != nil {
		return err
	}
	if err := writeZip(prefix+".zip", mod, moduleDir, &id); err != nil {
		return err
	}
	if err := writeJSON(filepath.Join(staging, "identity.json"), id); err != nil {
		return err
	}

	versionDir := filepath.Join(cfg.proxyDir, filepath.FromSlash(mod.Path), "@v")
	if err := os.MkdirAll(versionDir, 0755); err != nil {
		return err
	}
	versions, err := versionList(filepath.Join(versionDir, "list"), mod)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(staging, "list"), versions, 0644); err != nil {
		return err
	}
	for _, name := range []string{mod.Version + ".zip", mod.Version + ".mod", mod.Version + ".info", "identity.json", "list"} {
		if err := os.Rename(filepath.Join(staging, name), filepath.Join(versionDir, name)); err != nil {
			return err
		}
	}
	return nil
}

func checkVersion(mod module.Version) error {
	if module.CanonicalVersion(mod.Version) != mod.Version || !semver.IsValid(mod.Version) {
		return fmt.Errorf("invalid canonical Go module version %q", mod.Version)
	}
	return module.Check(mod.Path, mod.Version)
}

func addPayload(source, destination string, id *identity) error {
	input, err := os.Open(source)
	if err != nil {
		return err
	}
	defer func() { _ = input.Close() }()
	output, err := os.OpenFile(destination, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0644)
	if err != nil {
		return err
	}
	defer func() { _ = output.Close() }()

	compressed := sha256.New()
	if _, err := io.Copy(io.MultiWriter(output, compressed), input); err != nil {
		return err
	}
	id.CompressedSHA256 = hex.EncodeToString(compressed.Sum(nil))
	if _, err := output.Seek(0, io.SeekStart); err != nil {
		return err
	}
	decoder, err := zstd.NewReader(output, zstd.WithDecoderConcurrency(1))
	if err != nil {
		return err
	}
	defer decoder.Close()
	uncompressed := sha256.New()
	id.UncompressedSize, err = io.Copy(uncompressed, decoder)
	if err != nil {
		return fmt.Errorf("decode %q: %w", source, err)
	}
	if id.UncompressedSize == 0 {
		return fmt.Errorf("library payload %q is empty", source)
	}
	id.UncompressedSHA256 = hex.EncodeToString(uncompressed.Sum(nil))
	return output.Close()
}

func writeZip(path string, mod module.Version, dir string, id *identity) error {
	file, err := os.Create(path)
	if err != nil {
		return err
	}
	digest := sha256.New()
	zipErr := modzip.CreateFromDir(io.MultiWriter(file, digest), mod, dir)
	if err := errors.Join(zipErr, file.Close()); err != nil {
		return err
	}
	id.ZipSHA256 = hex.EncodeToString(digest.Sum(nil))
	id.Sum, err = dirhash.HashZip(path, dirhash.Hash1)
	if err != nil {
		return err
	}
	id.GoModSum, err = dirhash.Hash1([]string{"go.mod"}, func(name string) (io.ReadCloser, error) {
		return os.Open(filepath.Join(dir, name))
	})
	return err
}

func writeJSON(path string, value any) error {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(data, '\n'), 0644)
}

func versionList(path string, mod module.Version) ([]byte, error) {
	data, err := os.ReadFile(path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	versions := append(strings.Fields(string(data)), mod.Version)
	for _, version := range versions {
		if err := checkVersion(module.Version{Path: mod.Path, Version: version}); err != nil {
			return nil, fmt.Errorf("read %q: %w", path, err)
		}
	}
	semver.Sort(versions)
	return []byte(strings.Join(slices.Compact(versions), "\n") + "\n"), nil
}
