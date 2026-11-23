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

package connector

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SENERGY-Platform/mgw-mqtt-dc/pkg/configuration"
	"github.com/SENERGY-Platform/mgw-mqtt-dc/pkg/devicerepo"
	"github.com/SENERGY-Platform/mgw-mqtt-dc/pkg/topicdescription"
	"github.com/SENERGY-Platform/mgw-mqtt-dc/pkg/topicdescription/model"
)

func TestFailedGenerationIsRetriedBeforeUpdatePeriod(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	topics := []model.TopicDescription{
		{EventTopic: "tele/dev/SENSOR", DeviceTypeId: "dt", DeviceLocalId: "dev", ServiceLocalId: "SENSOR", DeviceName: "dev"},
	}
	var calls atomic.Int32
	mgwMock := &recordingMgwMock{deviceErrors: map[string]string{}}
	conn, err := NewWithFactories(ctx, configuration.Config{UpdatePeriod: "1h"}, NewTopicDescriptionProvider(func(config configuration.Config, repo *devicerepo.DeviceRepo) ([]model.TopicDescription, error) {
		if calls.Add(1) <= 2 {
			return topics, fmt.Errorf("%w: device repository not reachable", topicdescription.ErrGeneration)
		}
		return topics, nil
	}), func(ctx context.Context, config configuration.Config, refreshNotifier func()) (MgwClient, error) {
		return mgwMock, nil
	}, NewMqttFactory(newMqttMock))
	if err != nil {
		t.Fatal(err)
	}
	conn.retryDelay = 10 * time.Millisecond

	// the first update runs from the on-connect handler of the mgw client
	conn.RefreshDeviceInfo()
	if calls.Load() != 1 {
		t.Fatalf("expected one update, got %d", calls.Load())
	}
	if _, ok := conn.eventTopicRegister.Get("tele/dev/SENSOR"); !ok {
		t.Error("expected the topics returned with the generation error to be applied")
	}

	deadline := time.Now().Add(5 * time.Second)
	for calls.Load() < 3 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if calls.Load() != 3 {
		t.Fatalf("expected the update to be retried until it succeeds, got %d calls", calls.Load())
	}

	// after the success the update period applies again
	time.Sleep(100 * time.Millisecond)
	if calls.Load() != 3 {
		t.Errorf("expected no further update before the update period, got %d calls", calls.Load())
	}
	if d := conn.nextUpdateDelay(); d != time.Hour {
		t.Errorf("expected the update period after a success, got %v", d)
	}
}

func TestNextUpdateDelay(t *testing.T) {
	conn := &Connector{retryDelay: 15 * time.Second, updateTickerDuration: time.Minute}
	expected := []time.Duration{time.Minute, 15 * time.Second, 30 * time.Second, time.Minute, time.Minute}
	for i, e := range expected {
		if i > 0 {
			conn.recordUpdate(errors.New("failed"))
		}
		if d := conn.nextUpdateDelay(); d != e {
			t.Errorf("after %d failures expected %v, got %v", i, e, d)
		}
	}
	conn.recordUpdate(nil)
	if d := conn.nextUpdateDelay(); d != time.Minute {
		t.Errorf("expected the update period after a success, got %v", d)
	}
}
