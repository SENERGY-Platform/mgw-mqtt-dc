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
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/SENERGY-Platform/mgw-mqtt-dc/pkg/configuration"
	"github.com/SENERGY-Platform/mgw-mqtt-dc/pkg/integrationtests/mocks"
	"github.com/SENERGY-Platform/mgw-mqtt-dc/pkg/topicdescription"
)

func registrationConfig(t *testing.T, deleteDevices bool) configuration.Config {
	return configuration.Config{
		DeleteDevices:         deleteDevices,
		RegisteredDevicesFile: filepath.Join(t.TempDir(), "registered.json"),
	}
}

func readRegisteredFile(t *testing.T, location string) string {
	content, err := os.ReadFile(location)
	if err != nil {
		t.Fatal(err)
	}
	return string(content)
}

func TestDeviceRegisteredByEarlierRunIsDeleted(t *testing.T) {
	config := registrationConfig(t, true)
	first := newConnectorEnv(t, config, eventDesc, cmdDesc)
	first.update()
	if content := readRegisteredFile(t, config.RegisteredDevicesFile); content != `["d1","d2"]` {
		t.Fatalf("unexpected registered devices %s", content)
	}

	// e.g. a restart with a changed device filter
	restarted := newConnectorEnv(t, config, cmdDesc)
	restarted.update()

	calls := restarted.mgw.get()
	if !slices.Contains(calls, "RemoveDevice d1") {
		t.Errorf("expected deletion of d1, got %v", calls)
	}
	if slices.Contains(calls, "RemoveDevice d2") {
		t.Errorf("unexpected deletion of d2, got %v", calls)
	}
	if slices.Contains(calls, "StopListenToDeviceCommands d1") {
		t.Errorf("the restarted run has never listened to commands of d1, got %v", calls)
	}
	if content := readRegisteredFile(t, config.RegisteredDevicesFile); content != `["d2"]` {
		t.Errorf("unexpected registered devices %s", content)
	}

	restarted.update()
	if calls := restarted.mgw.get(); slices.Contains(calls, "RemoveDevice d1") {
		t.Errorf("d1 has been deleted twice, got %v", calls)
	}
}

func TestDeviceRegisteredByEarlierRunIsKeptOnGenerationError(t *testing.T) {
	config := registrationConfig(t, true)
	newConnectorEnv(t, config, eventDesc, cmdDesc).update()

	// e.g. a restart while the device repository is not reachable: only the static descriptions are available
	restarted := newConnectorEnv(t, config, cmdDesc)
	restarted.setProviderError(topicdescription.ErrGeneration)
	restarted.mgw.reset()
	err := restarted.connector.updateTopics()
	if !errors.Is(err, topicdescription.ErrGeneration) {
		t.Fatalf("expected generation error, got %v", err)
	}
	if calls := restarted.mgw.get(); slices.Contains(calls, "RemoveDevice d1") {
		t.Fatalf("unexpected deletion after a failed generation, got %v", calls)
	}
	if !restarted.connector.registeredDevices.Contains("d1") {
		t.Fatal("d1 has been forgotten after a failed generation")
	}

	restarted.setProviderError(nil)
	restarted.update()
	if calls := restarted.mgw.get(); !slices.Contains(calls, "RemoveDevice d1") {
		t.Errorf("expected deletion of d1 after a successful generation, got %v", calls)
	}
}

func TestDeviceRegisteredByEarlierRunIsNotDeletedWithoutDeleteDevices(t *testing.T) {
	config := registrationConfig(t, false)
	newConnectorEnv(t, config, eventDesc, cmdDesc).update()

	restarted := newConnectorEnv(t, config, cmdDesc)
	restarted.update()

	if calls := restarted.mgw.get(); slices.Contains(calls, "RemoveDevice d1") {
		t.Errorf("unexpected deletion with disabled device deletion, got %v", calls)
	}
	if content := readRegisteredFile(t, config.RegisteredDevicesFile); content != `["d2"]` {
		t.Errorf("unexpected registered devices %s", content)
	}
}

func TestRejectedDeviceRegisteredByEarlierRunIsKept(t *testing.T) {
	config := registrationConfig(t, true)
	newConnectorEnv(t, config, eventDesc, cmdDesc).update()

	invalid := eventDesc
	invalid.CmdTopic = "d1/cmd"
	restarted := newConnectorEnv(t, config, invalid, cmdDesc)
	restarted.update()

	if calls := restarted.mgw.get(); slices.Contains(calls, "RemoveDevice d1") {
		t.Errorf("unexpected deletion of a rejected device, got %v", calls)
	}
	if !restarted.connector.registeredDevices.Contains("d1") {
		t.Error("rejected device has been forgotten")
	}
}

func TestOnlyActivatedDevicesAreDeletedAfterRestart(t *testing.T) {
	config := registrationConfig(t, true)
	config.ActivateDevicesOnEvent = true
	config.ActivatedDevicesFile = filepath.Join(t.TempDir(), "activated.json")
	neverActivated := mocks.TopicDesc{DeviceName: "d3", DeviceType: "dt", DeviceId: "d3", ServiceId: "s1", EventTopic: "d3/event"}

	first := newConnectorEnv(t, config, eventDesc, neverActivated)
	first.update()
	first.mqtt.receive(t, "d1/event", "42")
	first.mgw.waitFor(t, "SendEvent d1 s1 42")

	restarted := newConnectorEnv(t, config)
	restarted.update()

	calls := restarted.mgw.get()
	if !slices.Contains(calls, "RemoveDevice d1") {
		t.Errorf("expected deletion of the activated device, got %v", calls)
	}
	if slices.Contains(calls, "RemoveDevice d3") {
		t.Errorf("unexpected deletion of a never activated device, got %v", calls)
	}
}

func TestSameFileForActivatedAndRegisteredDevicesIsRejected(t *testing.T) {
	location := filepath.Join(t.TempDir(), "devices.json")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, err := NewWithFactories(ctx, configuration.Config{
		ActivateDevicesOnEvent: true,
		ActivatedDevicesFile:   location,
		RegisteredDevicesFile:  filepath.Join(filepath.Dir(location), ".", "devices.json"),
	}, nil, nil, nil)
	if err == nil {
		t.Error("expected error for the same file")
	}
}
