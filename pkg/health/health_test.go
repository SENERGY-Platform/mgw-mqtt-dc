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
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type fakeClock struct{ t time.Time }

func (this *fakeClock) now() time.Time { return this.t }

func newTestTracker() (*Tracker, *fakeClock) {
	c := &fakeClock{t: time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)}
	return newTracker(15*time.Minute, 3, c.now), c
}

func TestTrackerThreeFailuresWithoutSuccessIsUnhealthy(t *testing.T) {
	tr, _ := newTestTracker()
	for i := 0; i < 3; i++ {
		tr.RecordFailure(errors.New("boom"))
	}
	healthy, reason := tr.Status()
	if healthy {
		t.Fatal("expected unhealthy")
	}
	if reason != "online check failed 3 times in 15m, none succeeded, last error: boom" {
		t.Errorf("unexpected reason %q", reason)
	}
}

func TestTrackerNoEvaluationsIsHealthy(t *testing.T) {
	tr, _ := newTestTracker()
	if healthy, _ := tr.Status(); !healthy {
		t.Fatal("expected healthy")
	}
}

func TestTrackerTwoFailuresIsHealthy(t *testing.T) {
	tr, _ := newTestTracker()
	tr.RecordFailure(errors.New("a"))
	tr.RecordFailure(errors.New("b"))
	if healthy, _ := tr.Status(); !healthy {
		t.Fatal("expected healthy")
	}
}

func TestTrackerSuccessInWindowIsHealthy(t *testing.T) {
	tr, c := newTestTracker()
	for i := 0; i < 3; i++ {
		tr.RecordFailure(errors.New("boom"))
	}
	c.t = c.t.Add(time.Minute)
	tr.RecordSuccess()
	if healthy, _ := tr.Status(); !healthy {
		t.Fatal("expected healthy after success")
	}
	// the success leaves the window, the failures are older still
	c.t = c.t.Add(16 * time.Minute)
	if healthy, _ := tr.Status(); !healthy {
		t.Fatal("expected healthy, failures left the window")
	}
}

func TestTrackerOldFailuresAreHealthyAndPruned(t *testing.T) {
	tr, c := newTestTracker()
	for i := 0; i < 5; i++ {
		tr.RecordFailure(errors.New("boom"))
	}
	c.t = c.t.Add(16 * time.Minute)
	if healthy, _ := tr.Status(); !healthy {
		t.Fatal("expected healthy")
	}
	if len(tr.failures) != 0 {
		t.Errorf("expected pruned failures, got %d", len(tr.failures))
	}
}

func TestTrackerLastErrorIsShortAndSingleLine(t *testing.T) {
	tr, _ := newTestTracker()
	tr.RecordFailure(errors.New("first"))
	tr.RecordFailure(errors.New("second"))
	tr.RecordFailure(errors.New("line1\nline2 " + strings.Repeat("x", 2000)))
	_, reason := tr.Status()
	if !strings.Contains(reason, "last error: line1 line2 xxx") || len(reason) > 1024 || strings.Contains(reason, "\n") {
		t.Errorf("unexpected reason %q", reason)
	}
}

func TestTrackerSignalsChange(t *testing.T) {
	tr, _ := newTestTracker()
	tr.RecordFailure(errors.New("a"))
	tr.RecordFailure(errors.New("b"))
	select {
	case <-tr.Changed():
		t.Fatal("unexpected change signal")
	default:
	}
	tr.RecordFailure(errors.New("c"))
	select {
	case <-tr.Changed():
	default:
		t.Fatal("expected change signal on switch to unhealthy")
	}
	tr.RecordSuccess()
	select {
	case <-tr.Changed():
	default:
		t.Fatal("expected change signal on switch to healthy")
	}
}

func TestWriteFileAndCheck(t *testing.T) {
	tr, _ := newTestTracker()
	path := filepath.Join(t.TempDir(), "health")
	if err := WriteFile(path, tr); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if code := Check(path, time.Now(), &out); code != 0 {
		t.Fatalf("expected 0 got %d: %s", code, out.String())
	}
	for i := 0; i < 3; i++ {
		tr.RecordFailure(errors.New("boom"))
	}
	if err := WriteFile(path, tr); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	if code := Check(path, time.Now(), &out); code != 1 {
		t.Fatalf("expected 1 got %d", code)
	}
	if !strings.Contains(out.String(), "unhealthy") || !strings.Contains(out.String(), "last error: boom") {
		t.Errorf("reason not printed: %q", out.String())
	}
}

func TestCheckStaleAndMissingFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "health")
	var out bytes.Buffer
	if code := Check(path, time.Now(), &out); code != 1 || !strings.Contains(out.String(), "missing/stale") {
		t.Errorf("missing file: code %d out %q", code, out.String())
	}
	if err := os.WriteFile(path, []byte("ok\n"), 0644); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	if code := Check(path, time.Now().Add(MaxFileAge+time.Minute), &out); code != 1 || !strings.Contains(out.String(), "missing/stale") {
		t.Errorf("stale file: code %d out %q", code, out.String())
	}
}
