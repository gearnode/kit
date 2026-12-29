// Copyright (c) 2026 Bryan Frimin <bryan@frimin.fr>.
//
// Permission to use, copy, modify, and/or distribute this software
// for any purpose with or without fee is hereby granted, provided
// that the above copyright notice and this permission notice appear
// in all copies.
//
// THE SOFTWARE IS PROVIDED "AS IS" AND THE AUTHOR DISCLAIMS ALL
// WARRANTIES WITH REGARD TO THIS SOFTWARE INCLUDING ALL IMPLIED
// WARRANTIES OF MERCHANTABILITY AND FITNESS. IN NO EVENT SHALL THE
// AUTHOR BE LIABLE FOR ANY SPECIAL, DIRECT, INDIRECT, OR
// CONSEQUENTIAL DAMAGES OR ANY DAMAGES WHATSOEVER RESULTING FROM LOSS
// OF USE, DATA OR PROFITS, WHETHER IN AN ACTION OF CONTRACT,
// NEGLIGENCE OR OTHER TORTIOUS ACTION, ARISING OUT OF OR IN
// CONNECTION WITH THE USE OR PERFORMANCE OF THIS SOFTWARE.

package unit

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.gearno.de/kit/log"
	"go.opentelemetry.io/otel/trace"
)

type (
	stubConfig struct {
		Message string `json:"message"`
	}

	stubService struct {
		cfg stubConfig
	}
)

func (s *stubService) Run(context.Context, *log.Logger, prometheus.Registerer, trace.TracerProvider) error {
	return nil
}

func (s *stubService) GetConfiguration() any {
	return &s.cfg
}

func TestLoadConfigurationFromReader_YAMLAndJSON(t *testing.T) {
	t.Parallel()

	docs := []string{
		"unit:\n  metrics:\n    addr: localhost:9091\nsvc:\n  message: hello\n",
		`{"unit":{"metrics":{"addr":"localhost:9091"}},"svc":{"message":"hello"}}`,
	}

	for _, doc := range docs {
		svc := &stubService{}
		u := NewUnit(svc, "svc", "test", "test")
		require.NoError(t, u.loadConfigurationFromReader(strings.NewReader(doc)))
		assert.Equal(t, "localhost:9091", u.config.Metrics.Addr)
		assert.Equal(t, "hello", svc.cfg.Message)
	}
}

func TestLoadConfiguration_FileAndStdinTogether(t *testing.T) {
	t.Parallel()

	u := NewUnit(&stubService{}, "svc", "test", "test")
	err := u.loadConfiguration("config.yml", true)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "cannot use -cfg-file and -cfg-stdin together")
}

func TestLoadConfigurationFromFileAndStdinMatch(t *testing.T) {
	doc := "unit:\n  metrics:\n    addr: localhost:9091\nsvc:\n  message: from-config\n"

	dir := t.TempDir()
	path := filepath.Join(dir, "config.yml")
	require.NoError(t, os.WriteFile(path, []byte(doc), 0o600))

	fromFile, err := runHelper(t, "", "-cfg-file", path, "-print-cfg")
	require.NoError(t, err)

	fromStdin, err := runHelper(t, doc, "-cfg-stdin", "-print-cfg")
	require.NoError(t, err)

	assert.JSONEq(t, fromFile, fromStdin)

	var printed map[string]any
	require.NoError(t, json.Unmarshal([]byte(fromStdin), &printed))
	svc, ok := printed["svc"].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, "from-config", svc["message"])
}

func TestLoadConfiguration_CLIFileAndStdinTogether(t *testing.T) {
	_, err := runHelper(t, "unit: {}\n", "-cfg-file", "config.yml", "-cfg-stdin", "-print-cfg")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "cannot use -cfg-file and -cfg-stdin together")
}

func TestLoadConfiguration_EmptyStdin(t *testing.T) {
	_, err := runHelper(t, "", "-cfg-stdin", "-print-cfg")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "stdin is empty")
}

var (
	helperOnce sync.Once
	helperPath string
	helperErr  error
)

func helperBinary(t *testing.T) string {
	t.Helper()

	helperOnce.Do(
		func() {
			dir, err := os.MkdirTemp("", "kit-unit-cfghelper-")
			if err != nil {
				helperErr = err
				return
			}

			helperPath = filepath.Join(dir, "cfghelper")
			cmd := exec.Command("go", "build", "-o", helperPath, "./testdata/cfghelper")
			cmd.Dir = "."
			out, err := cmd.CombinedOutput()
			if err != nil {
				helperErr = fmt.Errorf("build cfghelper: %w: %s", err, out)
			}
		},
	)
	require.NoError(t, helperErr)

	return helperPath
}

func runHelper(t *testing.T, stdin string, args ...string) (string, error) {
	t.Helper()

	cmd := exec.Command(helperBinary(t), args...)
	cmd.Stdin = strings.NewReader(stdin)

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		return stdout.String(), fmt.Errorf("%w: %s", err, strings.TrimSpace(stderr.String()))
	}

	return stdout.String(), nil
}
