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

package onlinechecker

import (
	"errors"
	"strings"
	"testing"

	"github.com/SENERGY-Platform/mgw-mqtt-dc/pkg/configuration"
	"github.com/SENERGY-Platform/mgw-mqtt-dc/pkg/mgw"
	"github.com/SENERGY-Platform/models/go/models"
)

type healthTestTopic struct{ deviceId string }

func (healthTestTopic) GetLocalServiceId() string { return "lsid" }
func (healthTestTopic) GetDeviceTypeId() string   { return "dt" }
func (this healthTestTopic) GetLocalDeviceId() string {
	if this.deviceId == "" {
		return "ld"
	}
	return this.deviceId
}

type healthTestRepo struct {
	DeviceRepoMock
	service models.Service
}

func (this healthTestRepo) GetService(string, string) (models.Service, error) {
	return this.service, nil
}

func newHealthTestChecker(t *testing.T) *Checker[healthTestTopic] {
	service := models.Service{
		Id:      "sid",
		LocalId: "lsid",
		Outputs: []models.Content{{
			Id: "output",
			ContentVariable: models.ContentVariable{
				Id:   "outputcontentid",
				Name: "outputcontent",
				Type: models.Structure,
				SubContentVariables: []models.ContentVariable{
					{Id: "value", Name: "value", Type: models.Boolean, CharacteristicId: "bool", FunctionId: "fid"},
				},
			},
			Serialization:     models.JSON,
			ProtocolSegmentId: "seg",
		}},
	}
	repo := healthTestRepo{service: service, DeviceRepoMock: DeviceRepoMock{
		GetCharacteristicF: func(id string) (models.Characteristic, error) {
			return models.Characteristic{Id: id, Name: id, Type: models.Boolean}, nil
		},
		GetConceptF:             func(id string) (models.Concept, error) { return models.Concept{}, errors.New("not found") },
		GetConceptIdOfFunctionF: func(id string) string { return "" },
		GetAspectNodeF:          func(id string) (models.AspectNode, error) { return models.AspectNode{}, errors.New("not found") },
	}}
	config := configuration.Config{
		GeneratorUse:                       true,
		OnlineCheckFunctionId:              "fid",
		OnlineCheckBooleanCharacteristicId: "bool",
		ProtocolDataFieldName:              "data",
		ProtocolDescription: models.Protocol{
			ProtocolSegments: []models.ProtocolSegment{{Id: "seg", Name: "data"}},
		},
	}
	checker, err := New[healthTestTopic](config, repo)
	if err != nil {
		t.Fatal(err)
	}
	if err = checker.Preprocess([]healthTestTopic{{}}); err != nil {
		t.Fatal(err)
	}
	return checker
}

func TestCheckAndStoreStateCountsSuccess(t *testing.T) {
	checker := newHealthTestChecker(t)
	for i := 0; i < 3; i++ {
		checker.health.RecordFailure(errors.New("earlier"))
	}
	state, ignore := checker.CheckAndStoreState(healthTestTopic{}, false, []byte(`{"value": true}`))
	if ignore || state != mgw.Online {
		t.Fatalf("unexpected result %v %v", state, ignore)
	}
	if healthy, reason := checker.Health().Status(); !healthy {
		t.Errorf("success must make the checker healthy: %s", reason)
	}
}

func TestCheckAndStoreStateCountsServiceLookupFailure(t *testing.T) {
	checker := newHealthTestChecker(t)
	clear(checker.knownServices)
	for i := 0; i < 3; i++ {
		if _, ignore := checker.CheckAndStoreState(healthTestTopic{}, false, []byte(`{"value": true}`)); !ignore {
			t.Fatal("expected ignore")
		}
	}
	healthy, reason := checker.Health().Status()
	if healthy {
		t.Fatal("expected unhealthy")
	}
	if want := "last error: service not found in knownServices"; !strings.Contains(reason, want) {
		t.Errorf("%q does not contain %q", reason, want)
	}
	if state, _ := checker.LoadState(healthTestTopic{}); state != mgw.Offline {
		t.Errorf("state must stay unchanged, got %v", state)
	}
}

func TestCheckAndStoreStateCountsSerializeFailure(t *testing.T) {
	checker := newHealthTestChecker(t)
	for i := 0; i < 3; i++ {
		checker.CheckAndStoreState(healthTestTopic{}, false, []byte(`not json`))
	}
	if healthy, _ := checker.Health().Status(); healthy {
		t.Fatal("expected unhealthy")
	}
}

func TestCheckAndStoreStateCountsUnmarshalFailure(t *testing.T) {
	checker := newHealthTestChecker(t)
	checker.config.OnlineCheckFunctionId = "function-the-service-does-not-have"
	for i := 0; i < 3; i++ {
		if _, ignore := checker.CheckAndStoreState(healthTestTopic{}, false, []byte(`{"value": true}`)); !ignore {
			t.Fatal("expected ignore")
		}
	}
	if healthy, _ := checker.Health().Status(); healthy {
		t.Fatal("expected unhealthy")
	}
}

func TestCheckAndStoreStateOtherPathsCountNothing(t *testing.T) {
	checker := newHealthTestChecker(t)
	other := healthTestTopic{deviceId: "device-without-online-function"}
	for i := 0; i < 5; i++ {
		checker.CheckAndStoreState(other, false, []byte(`not json`))
	}
	if healthy, reason := checker.Health().Status(); !healthy {
		t.Errorf("paths before the online function must not be counted: %s", reason)
	}
}
