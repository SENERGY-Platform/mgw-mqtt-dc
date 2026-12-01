/*
 * Copyright 2023 InfAI (CC SES)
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
	"context"
	"fmt"
	"log/slog"

	"github.com/SENERGY-Platform/converter/lib/converter"
	marshallerconfig "github.com/SENERGY-Platform/marshaller/lib/config"
	"github.com/SENERGY-Platform/marshaller/lib/marshaller/v2"
	"github.com/SENERGY-Platform/models/go/models"
)

type Marshaller struct {
	marshaller *v2.Marshaller
	deviceRepo DeviceRepoForMarshaller
}

type DeviceRepoForMarshaller interface {
	GetCharacteristic(id string) (characteristic models.Characteristic, err error)
	GetConcept(id string) (concept models.Concept, err error)
	GetConceptIdOfFunction(id string) string
	GetAspectNode(id string) (models.AspectNode, error)
}

func NewMarshaller(deviceRepo DeviceRepoForMarshaller) (result *Marshaller, err error) {
	c, err := converter.New()
	if err != nil {
		return result, err
	}
	result = &Marshaller{
		marshaller: v2.New(marshallerconfig.Config{Debug: false}, converterAdapter{c}, deviceRepo),
		deviceRepo: deviceRepo,
	}
	return result, nil
}

func (this *Marshaller) Unmarshal(service models.Service, functionId string, targetCharacteristic string, message map[string]interface{}) (value interface{}, err error) {
	path, err := this.getPath(functionId, service)
	if err != nil {
		return value, err
	}

	//no protocol is needed because we provide a serialized message
	value, err = this.marshaller.Unmarshal(context.Background(), models.Protocol{}, service, targetCharacteristic, path, nil, message)
	return value, err
}

func (this *Marshaller) getPath(functionId string, service models.Service) (string, error) {
	if functionId == "" {
		return "", fmt.Errorf("%v", "missing function id in conditional event description")
	}
	paths := this.marshaller.GetOutputPaths(service, functionId, nil)
	if len(paths) > 1 {
		var err error
		paths, err = this.marshaller.SortPathsByAspectDistance(context.Background(), aspectRepoAdapter{this.deviceRepo}, service, nil, paths)
		if err != nil {
			slog.Error("unable to sort paths by aspect distance", "error", err)
			return "", fmt.Errorf("%v", err.Error())
		}
		slog.Warn("found multiple paths for function and aspect. only one will be used for Unmarshall", "paths", paths)
	}
	if len(paths) == 0 {
		return "", fmt.Errorf("%v", "no output path found for criteria")
	}
	return paths[0], nil
}

// converterAdapter gives the local converter the context-taking signature marshaller v0.4 expects.
type converterAdapter struct {
	converter *converter.Converter
}

func (this converterAdapter) Cast(_ context.Context, in interface{}, from v2.CharacteristicId, to v2.CharacteristicId) (interface{}, error) {
	return this.converter.Cast(in, from, to)
}

func (this converterAdapter) CastWithExtension(_ context.Context, in interface{}, from v2.CharacteristicId, to v2.CharacteristicId, extensions []models.ConverterExtension) (interface{}, error) {
	return this.converter.CastWithExtension(in, from, to, extensions)
}

// aspectRepoAdapter gives the device repository the context-taking GetAspectNode marshaller v0.4 expects.
type aspectRepoAdapter struct {
	repo DeviceRepoForMarshaller
}

func (this aspectRepoAdapter) GetAspectNode(_ context.Context, id string) (models.AspectNode, error) {
	return this.repo.GetAspectNode(id)
}
