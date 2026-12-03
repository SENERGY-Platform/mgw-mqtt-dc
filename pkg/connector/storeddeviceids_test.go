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
	"os"
	"path/filepath"
	"testing"
)

func TestStoredDeviceIdsSurviveReload(t *testing.T) {
	location := filepath.Join(t.TempDir(), "activated.json")
	devices, err := LoadStoredDeviceIds(location)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"b", "a", "c"} {
		if err = devices.Add(id); err != nil {
			t.Fatal(err)
		}
	}
	if err = devices.Retain(func(id string) bool { return id != "c" }); err != nil {
		t.Fatal(err)
	}

	content, err := os.ReadFile(location)
	if err != nil {
		t.Fatal(err)
	}
	if string(content) != `["a","b"]` {
		t.Errorf("unexpected file content %s", content)
	}

	reloaded, err := LoadStoredDeviceIds(location)
	if err != nil {
		t.Fatal(err)
	}
	if !reloaded.Contains("a") || !reloaded.Contains("b") || reloaded.Contains("c") {
		t.Errorf("unexpected reloaded ids %v", reloaded.ids)
	}
}

func TestStoredDeviceIdsStartEmptyWithoutFile(t *testing.T) {
	devices, err := LoadStoredDeviceIds(filepath.Join(t.TempDir(), "missing.json"))
	if err != nil {
		t.Fatal(err)
	}
	if len(devices.ids) != 0 {
		t.Errorf("expected no ids, got %v", devices.ids)
	}
}

func TestStoredDeviceIdsRejectInvalidFile(t *testing.T) {
	location := filepath.Join(t.TempDir(), "activated.json")
	if err := os.WriteFile(location, []byte("not json"), 0666); err != nil {
		t.Fatal(err)
	}
	_, err := LoadStoredDeviceIds(location)
	if err == nil {
		t.Error("expected error for invalid file")
	}
}
