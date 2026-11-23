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

package topicdescription

import (
	"errors"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/SENERGY-Platform/mgw-mqtt-dc/pkg/configuration"
	"github.com/SENERGY-Platform/mgw-mqtt-dc/pkg/devicerepo"
)

func TestLoadWithGeneratorFailedGenerationKeepsDirTopics(t *testing.T) {
	repo, err := devicerepo.New(devicerepo.RepoConfig{DeviceRepositoryUrl: unreachableUrl(t), CacheDuration: "1m"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	config := configuration.Config{
		GeneratorUse:                   true,
		DeviceDescriptionsDir:          "testdata/topicdesc",
		GeneratorDeviceDescriptionsDir: t.TempDir(),
	}
	expected, err := LoadDir(config.DeviceDescriptionsDir)
	if err != nil {
		t.Fatal(err)
	}

	result, err := LoadWithGenerator(config, repo)
	if !errors.Is(err, ErrGeneration) {
		t.Fatalf("expected ErrGeneration, got %v", err)
	}
	if len(expected) == 0 || len(result) != len(expected) {
		t.Fatalf("expected %d topic descriptions next to the error, got %d", len(expected), len(result))
	}
}

func TestLoadWithGeneratorFailedGenerationAndDir(t *testing.T) {
	repo, err := devicerepo.New(devicerepo.RepoConfig{DeviceRepositoryUrl: unreachableUrl(t), CacheDuration: "1m"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	config := configuration.Config{
		GeneratorUse:                   true,
		DeviceDescriptionsDir:          "testdata/does-not-exist",
		GeneratorDeviceDescriptionsDir: t.TempDir(),
	}
	_, err = LoadWithGenerator(config, repo)
	if err == nil || errors.Is(err, ErrGeneration) {
		t.Fatalf("expected an error without ErrGeneration, so that the caller discards the descriptions, got %v", err)
	}
	if !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("expected the LoadDir error in %v", err)
	}
}

// unreachableUrl returns the address of a server that has been shut down, so that requests fail fast.
func unreachableUrl(t *testing.T) string {
	server := httptest.NewServer(http.NotFoundHandler())
	url := server.URL
	server.Close()
	return url
}
