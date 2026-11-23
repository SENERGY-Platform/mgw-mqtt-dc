/*
 * Copyright 2022 InfAI (CC SES)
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
	"fmt"
	"log/slog"

	"github.com/SENERGY-Platform/mgw-mqtt-dc/pkg/configuration"
	"github.com/SENERGY-Platform/mgw-mqtt-dc/pkg/devicerepo"
	"github.com/SENERGY-Platform/mgw-mqtt-dc/pkg/topicdescription/generator"
	"github.com/SENERGY-Platform/mgw-mqtt-dc/pkg/topicdescription/model"
)

// ErrGeneration marks a failed generation of topic descriptions. LoadWithGenerator returns it together with the
// descriptions that could be loaded from the directories anyway.
var ErrGeneration = errors.New("unable to generate topic descriptions")

func LoadWithGenerator(config configuration.Config, repo *devicerepo.DeviceRepo) (topicDescriptions []model.TopicDescription, err error) {
	generationErr := generate(config, repo)
	topicDescriptions, err = LoadDir(config.DeviceDescriptionsDir)
	if generationErr != nil {
		slog.Warn("unable to generate topic descriptions", "error", generationErr)
		if err != nil {
			// without ErrGeneration the caller discards the possibly partial descriptions
			return topicDescriptions, errors.Join(err, generationErr)
		}
		return topicDescriptions, fmt.Errorf("%w: %w", ErrGeneration, generationErr)
	}
	return topicDescriptions, err
}

func generate(config configuration.Config, repo *devicerepo.DeviceRepo) error {
	devices, deviceTypes, err := generator.GetDeviceInfos(repo, config.GeneratorFilterDevicesByAttribute)
	if err != nil {
		return err
	}
	return generator.Store(generator.GenerateTopicDescriptions(devices, deviceTypes, config.GeneratorTruncateDevicePrefix), config.GeneratorDeviceDescriptionsDir)
}
