/*
 * Copyright 2026 InfAI (CC SES)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package health

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const (
	WriteInterval = time.Minute
	MaxFileAge    = 5 * time.Minute
)

// Status file format: first line "ok" or "unhealthy", for unhealthy a second line with the reason.
func render(t *Tracker) string {
	healthy, reason := t.Status()
	if healthy {
		return "ok\n"
	}
	return "unhealthy\n" + reason + "\n"
}

// WriteFile replaces the file atomically so that a reader never sees a partial status.
func WriteFile(path string, t *Tracker) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".tmp*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err = tmp.WriteString(render(t)); err != nil {
		tmp.Close()
		return err
	}
	if err = tmp.Close(); err != nil {
		return err
	}
	if err = os.Chmod(tmp.Name(), 0644); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}

// Run writes the status file at start, every WriteInterval and immediately on a change, until ctx ends.
func Run(ctx context.Context, path string, t *Tracker, logger *slog.Logger) {
	write := func() {
		if err := WriteFile(path, t); err != nil {
			logger.Error("unable to write health file", "error", err, "path", path)
		}
	}
	write()
	ticker := time.NewTicker(WriteInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			write()
		case <-t.Changed():
			write()
		}
	}
}

// Check implements the container healthcheck: exit code 0 only for a fresh file starting with "ok".
func Check(path string, now time.Time, out io.Writer) int {
	info, err := os.Stat(path)
	if err != nil {
		fmt.Fprintln(out, "status file missing/stale")
		return 1
	}
	if now.Sub(info.ModTime()) > MaxFileAge {
		fmt.Fprintln(out, "status file missing/stale")
		return 1
	}
	content, err := os.ReadFile(path)
	if err != nil {
		fmt.Fprintln(out, "status file missing/stale")
		return 1
	}
	first, _, _ := strings.Cut(string(content), "\n")
	if strings.TrimSpace(first) == "ok" {
		return 0
	}
	fmt.Fprint(out, strings.TrimSpace(string(content))+"\n")
	return 1
}
