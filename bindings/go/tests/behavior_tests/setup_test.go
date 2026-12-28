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
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	opendal "github.com/apache/opendal/bindings/go"
	"github.com/stretchr/testify/require"
)

const skipKey = "OPENDAL_TEST_SKIP"
const unset = "__OPENDAL_TEST_UNSET__"

func setupValue(key string) string {
	v := os.Getenv(key)
	if v == unset {
		return ""
	}
	return v
}

var ignored = flag.Bool("ignored", false, "run only cases named by OPENDAL_TEST_SKIP")
var op *opendal.Operator
var newOperator func() (*opendal.Operator, error)
var newBenchmarkPeer func() ReadWriter
var cases suite
var skipped map[string]bool

// The C ABI reports milliseconds. Align native file times before testing equality.
var prepareReadTimestamp = func(*require.Assertions, *opendal.Operator, string) {}

func TestMain(m *testing.M) {
	flag.Parse()
	var err error
	scheme := setupValue("OPENDAL_TEST")
	if scheme == "" {
		panic("OPENDAL_TEST must select a service")
	}
	opts := serviceOptions(scheme, os.Environ())
	if scheme == "s3" {
		newBenchmarkPeer = func() ReadWriter { return NewS3ReadWriter(opts) }
	}
	newOperator = operatorFactory(scheme, opts)
	op, err = newOperator()
	if err != nil {
		panic(err)
	}
	defer op.Close()
	parsedOverrides = parseOverrides(setupValue("OPENDAL_TEST_CAPABILITY_OVERRIDES"))
	if scheme == "fs" {
		prepareReadTimestamp = func(assert *require.Assertions, op *opendal.Operator, path string) {
			mtime := time.Now().Truncate(time.Second)
			assert.NoError(os.Chtimes(filepath.Join(op.Info().GetRoot(), path), mtime, mtime))
		}
	}
	cap := op.Info().GetCapability()
	cases.testsCopy(cap)
	cases.testsCreateDir(cap)
	cases.testsDelete(cap)
	cases.testsRestore(cap)
	cases.testsList(cap)
	cases.testsRead(cap)
	cases.testsPresign(cap)
	cases.testsRename(cap)
	cases.testsStat(cap)
	cases.testsWrite(cap)
	cases.serviceTests(scheme, cap)
	raw, present := os.LookupEnv(skipKey)
	skipped, err = cases.selection(raw, present && raw != unset)
	if err != nil {
		panic(err)
	}
	if *ignored && len(skipped) == 0 {
		panic("-ignored requires OPENDAL_TEST_SKIP")
	}
	m.Run()
}

// The binding has no capability for response overrides or generation tombstones.
func (s *suite) serviceTests(scheme string, cap *opendal.Capability) {
	supportsOverride := scheme == "s3" || scheme == "b2"
	s.add(supportsOverride && cap.Presign() && cap.PresignStat() && cap.Write(), testPresignStatWithOverrideContentType)
	listDeleted := testListWithDeleted
	if scheme == "gcs" {
		listDeleted = testGCSListWithDeleted
	}
	enabled := cap.Read() && cap.Write() && cap.List() && cap.CreateDir() && isCapEnabled(cap.ListWithDeleted, "list_with_deleted")
	s.tests = append(s.tests, behaviorCase{"ListWithDeleted", enabled, listDeleted})
}

func (s *suite) selection(raw string, present bool) (map[string]bool, error) {
	names := make(map[string]bool)
	for _, c := range s.tests {
		if names[c.name] {
			return nil, fmt.Errorf("ambiguous OPENDAL_TEST_SKIP case %q", c.name)
		}
		names[c.name] = true
	}
	selected := make(map[string]bool)
	if present {
		for _, entry := range strings.Split(raw, ",") {
			name := strings.TrimPrefix(entry, "behavior::")
			if !names[name] || selected[name] {
				return nil, fmt.Errorf("unknown or duplicate OPENDAL_TEST_SKIP case %q", entry)
			}
			selected[name] = true
		}
	}
	return selected, nil
}

func TestBehaviorSelection(t *testing.T) {
	s := suite{tests: []behaviorCase{{name: "ReadFull", enabled: true}, {name: "ReadWithVersion"}}}
	selected, err := s.selection("ReadFull,ReadWithVersion", true)
	require.NoError(t, err)
	require.Equal(t, map[string]bool{"ReadFull": true, "ReadWithVersion": true}, selected)
	prefixed, err := s.selection("behavior::ReadFull,ReadWithVersion", true)
	require.NoError(t, err)
	require.Equal(t, selected, prefixed)
	for _, raw := range []string{
		"", ",ReadFull", "ReadFull,", "Read*", "Read", "ReadFull,ReadFull", "ReadFull, ReadWithVersion",
		"behavior::", "behavior::Read*", "behavior::behavior::ReadFull",
		"behavior::ReadFull,ReadFull", "ReadFull,behavior::ReadFull",
	} {
		_, err = s.selection(raw, true)
		require.ErrorContains(t, err, "OPENDAL_TEST_SKIP", raw)
	}
	selected, err = s.selection("", false)
	require.NoError(t, err)
	require.Empty(t, selected)
	s.tests = append(s.tests, s.tests[0])
	_, err = s.selection("ReadFull", true)
	require.ErrorContains(t, err, "ambiguous")
}

func serviceOptions(scheme string, env []string) opendal.OperatorOptions {
	prefix := fmt.Sprintf("OPENDAL_%s_", strings.ToUpper(strings.ReplaceAll(scheme, "-", "_")))

	opts := opendal.OperatorOptions{}
	for _, pair := range env {
		key, value, ok := strings.Cut(pair, "=")
		if ok && value != unset && strings.HasPrefix(key, prefix) {
			opts[strings.ToLower(strings.TrimPrefix(key, prefix))] = value
		}
	}
	return opts
}

func TestBehaviorServiceOptions(t *testing.T) {
	opts := serviceOptions("test-store", []string{"OPENDAL_TEST_STORE_ROOT=a=b", "OPENDAL_TEST_STORE_OLD=" + unset, "OPENDAL_OTHER_ROOT=b"})
	require.Equal(t, opendal.OperatorOptions{"root": "a=b"}, opts)
}

func operatorFactory(scheme string, opts opendal.OperatorOptions) func() (*opendal.Operator, error) {
	var retryOptions []opendal.RetryOption
	if scheme == "b2" {
		retryOptions = []opendal.RetryOption{
			opendal.RetryMaxTimes(4),
			opendal.RetryMinDelay(2 * time.Second),
			opendal.RetryMaxDelay(8 * time.Second),
		}
	}
	return func() (*opendal.Operator, error) {
		return opendal.NewOperator(scheme, opts,
			opendal.WithTimeout(time.Minute, 10*time.Second),
			opendal.WithRetry(retryOptions...),
		)
	}
}

var parsedOverrides map[string]bool

func parseOverrides(raw string) map[string]bool {
	parsedOverrides := make(map[string]bool)
	if raw == "" {
		return parsedOverrides
	}
	for _, pair := range strings.Split(raw, ",") {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}
		kv := strings.SplitN(pair, "=", 2)
		if len(kv) != 2 {
			continue
		}
		v, err := strconv.ParseBool(strings.TrimSpace(kv[1]))
		if err != nil {
			continue
		}
		parsedOverrides[strings.TrimSpace(kv[0])] = v
	}
	return parsedOverrides
}

// isCapEnabled checks both the capability reported by the operator and any
// test-level overrides set via OPENDAL_TEST_CAPABILITY_OVERRIDES.
func isCapEnabled(check func() bool, name string) bool {
	if !check() {
		return false
	}
	if v, ok := parsedOverrides[name]; ok {
		return v
	}
	return true
}
