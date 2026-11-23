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
	"fmt"
	"strings"
	"sync"
	"time"
)

const (
	DefaultFile        = "/tmp/mgw-mqtt-dc-health"
	DefaultWindow      = 15 * time.Minute
	DefaultMinFailures = 3
	maxErrorLength     = 300
)

// Tracker is unhealthy when, within the window, at least minFailures evaluations failed and none succeeded.
// No evaluations in the window means healthy, because there is no information.
type Tracker struct {
	window      time.Duration
	minFailures int
	now         func() time.Time

	mux         sync.Mutex
	failures    []time.Time // only entries inside the window are kept
	lastSuccess time.Time
	lastError   string
	reported    bool // last health state seen by a record call, true if unhealthy
	changed     chan struct{}
}

func NewTracker(window time.Duration, minFailures int) *Tracker {
	return newTracker(window, minFailures, time.Now)
}

func newTracker(window time.Duration, minFailures int, now func() time.Time) *Tracker {
	if window <= 0 {
		window = DefaultWindow
	}
	if minFailures <= 0 {
		minFailures = DefaultMinFailures
	}
	return &Tracker{window: window, minFailures: minFailures, now: now, changed: make(chan struct{}, 1)}
}

// Changed signals a switch between healthy and unhealthy caused by a recorded evaluation.
func (this *Tracker) Changed() <-chan struct{} {
	return this.changed
}

func (this *Tracker) RecordFailure(err error) {
	this.mux.Lock()
	defer this.mux.Unlock()
	now := this.now()
	this.prune(now)
	this.failures = append(this.failures, now)
	msg := strings.Join(strings.Fields(err.Error()), " ")
	if len(msg) > maxErrorLength {
		msg = msg[:maxErrorLength] + "..."
	}
	this.lastError = msg
	this.signalChange(now)
}

func (this *Tracker) RecordSuccess() {
	this.mux.Lock()
	defer this.mux.Unlock()
	now := this.now()
	this.lastSuccess = now
	this.prune(now)
	this.signalChange(now)
}

// Status returns whether the connector is healthy and, if not, the reason.
func (this *Tracker) Status() (healthy bool, reason string) {
	this.mux.Lock()
	defer this.mux.Unlock()
	now := this.now()
	this.prune(now)
	return this.evaluate(now)
}

func (this *Tracker) evaluate(now time.Time) (healthy bool, reason string) {
	successInWindow := !this.lastSuccess.IsZero() && now.Sub(this.lastSuccess) <= this.window
	if len(this.failures) < this.minFailures || successInWindow {
		return true, ""
	}
	return false, fmt.Sprintf("online check failed %d times in %s, none succeeded, last error: %s",
		len(this.failures), formatDuration(this.window), this.lastError)
}

func (this *Tracker) signalChange(now time.Time) {
	healthy, _ := this.evaluate(now)
	if healthy == this.reported { // reported is true for unhealthy
		this.reported = !healthy
		select {
		case this.changed <- struct{}{}:
		default:
		}
	}
}

func (this *Tracker) prune(now time.Time) {
	cutoff := now.Add(-this.window)
	i := 0
	for i < len(this.failures) && this.failures[i].Before(cutoff) {
		i++
	}
	this.failures = this.failures[i:]
}

func formatDuration(d time.Duration) string {
	s := d.String()
	if strings.HasSuffix(s, "m0s") {
		s = strings.TrimSuffix(s, "0s")
	}
	if strings.HasSuffix(s, "h0m") {
		s = strings.TrimSuffix(s, "0m")
	}
	return s
}
