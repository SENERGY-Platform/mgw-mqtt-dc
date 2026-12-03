/*
 * Copyright 2021 InfAI (CC SES)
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
	"path/filepath"
	"sync"
	"time"

	"github.com/SENERGY-Platform/mgw-mqtt-dc/pkg/configuration"
	"github.com/SENERGY-Platform/mgw-mqtt-dc/pkg/connector/onlinechecker"
	"github.com/SENERGY-Platform/mgw-mqtt-dc/pkg/devicerepo"
	"github.com/SENERGY-Platform/mgw-mqtt-dc/pkg/devicerepo/auth"
	"github.com/SENERGY-Platform/mgw-mqtt-dc/pkg/health"
	"github.com/SENERGY-Platform/mgw-mqtt-dc/pkg/mgw"
	"github.com/SENERGY-Platform/mgw-mqtt-dc/pkg/mqtt"
	"github.com/SENERGY-Platform/mgw-mqtt-dc/pkg/topicdescription"
	"github.com/SENERGY-Platform/mgw-mqtt-dc/pkg/util"
)

// DefaultUpdateRetryDelay is the delay before the first retry of a failed topic update.
const DefaultUpdateRetryDelay = 15 * time.Second

type Connector struct {
	mgwClient             MgwClient
	config                configuration.Config
	updateTickerDuration  time.Duration
	retryDelay            time.Duration // first retry delay after a failed update, doubled per consecutive failure
	updateFailures        int           // consecutive failed updates, guarded by updateFailuresMux
	updateFailuresMux     sync.Mutex
	updateResult          chan struct{} // wakes the update loop after RefreshDeviceInfo, so that it reschedules
	topicDescProvider     TopicDescriptionProvider
	commandMqttClient     MqttClient
	eventMqttClient       MqttClient
	updateTopicsMux       sync.Mutex
	eventTopicRegister    *util.SyncMap[TopicDescription]
	responseTopicRegister *util.SyncMap[TopicDescription]
	commandTopicRegister  *util.SyncMap[TopicDescription]
	correlationStore      *util.SyncMap[[]CorrelationId]
	MaxCorrelationIdAge   time.Duration
	onlineCheck           OnlineChecker
	devicerepo            *devicerepo.DeviceRepo
	activatedDevices      *StoredDeviceIds
	registeredDevices     *StoredDeviceIds // devices this deployment has sent to the device manager of the mgw
	healthTracker         *health.Tracker
}

type OnlineChecker interface {
	Preprocess(events []TopicDescription) error
	LoadState(desc TopicDescription) (state mgw.State, found bool)
	CheckAndStoreState(desc TopicDescription, retained bool, payload []byte) (state mgw.State, ignore bool)
}

func New(ctx context.Context, config configuration.Config) (result *Connector, err error) {
	return NewWithFactories(ctx, config, NewTopicDescriptionProvider(topicdescription.Load), NewMgwFactory(mgw.New), NewMqttFactory(mqtt.New))
}

func NewWithFactories(ctx context.Context, config configuration.Config, topicDescProvider TopicDescriptionProvider, mgwFactory MgwFactory, mqttFactory MqttFactory) (result *Connector, err error) {
	if config.MaxCorrelationIdAge == "" {
		config.MaxCorrelationIdAge = "90s"
	}
	if config.DeviceRepoCacheDuration == "" {
		config.DeviceRepoCacheDuration = "10m"
	}

	a := &auth.Auth{Credentials: auth.Credentials{
		MgwCertManagerUrl: config.GeneratorMgwCertManagerUrl,
		AuthEndpoint:      config.GeneratorAuthEndpoint,
		AuthClientId:      config.GeneratorAuthClientId,
		AuthClientSecret:  config.GeneratorAuthClientSecret,
		Username:          config.GeneratorAuthUsername,
		Password:          config.GeneratorAuthPassword,
	}}
	repo, err := devicerepo.New(devicerepo.RepoConfig{
		DeviceRepositoryUrl: config.GeneratorDeviceRepositoryUrl,
		CacheDuration:       config.DeviceRepoCacheDuration,
	}, a)
	if err != nil {
		return result, err
	}

	checker, err := onlinechecker.New[TopicDescription](config, repo)
	if err != nil {
		return result, err
	}

	activatedDevicesFile := ""
	if config.ActivateDevicesOnEvent {
		activatedDevicesFile = config.ActivatedDevicesFile
	}
	if isFileLocation(activatedDevicesFile) && isFileLocation(config.RegisteredDevicesFile) && filepath.Clean(activatedDevicesFile) == filepath.Clean(config.RegisteredDevicesFile) {
		return result, errors.New("activated_devices_file and registered_devices_file must not be the same file")
	}
	activatedDevices, err := LoadStoredDeviceIds(activatedDevicesFile)
	if err != nil {
		return result, err
	}
	registeredDevices, err := LoadStoredDeviceIds(config.RegisteredDevicesFile)
	if err != nil {
		return result, err
	}

	commandMqttClient, err := mqttFactory(ctx, config.MqttBroker, config.MqttCmdClientId, config.MqttUser, config.MqttPw, config.MqttInsecureSkipVerify)
	if err != nil {
		return result, err
	}

	eventMqttClient, err := mqttFactory(ctx, config.MqttBroker, config.MqttEventClientId, config.MqttUser, config.MqttPw, config.MqttInsecureSkipVerify)
	if err != nil {
		return result, err
	}

	result = &Connector{
		config:                config,
		topicDescProvider:     topicDescProvider,
		retryDelay:            DefaultUpdateRetryDelay,
		updateResult:          make(chan struct{}, 1),
		commandMqttClient:     commandMqttClient,
		eventMqttClient:       eventMqttClient,
		eventTopicRegister:    util.NewSyncMap[TopicDescription](),
		responseTopicRegister: util.NewSyncMap[TopicDescription](),
		commandTopicRegister:  util.NewSyncMap[TopicDescription](),
		correlationStore:      util.NewSyncMap[[]CorrelationId](),
		onlineCheck:           checker,
		devicerepo:            repo,
		activatedDevices:      activatedDevices,
		registeredDevices:     registeredDevices,
		healthTracker:         checker.Health(),
	}
	result.MaxCorrelationIdAge, err = time.ParseDuration(config.MaxCorrelationIdAge)
	if err != nil {
		return result, err
	}

	result.mgwClient, err = mgwFactory(ctx, config, result.RefreshDeviceInfo)
	if err != nil {
		return result, err
	}

	return result, result.start(ctx)
}

func (this *Connector) RefreshDeviceInfo() {
	err := this.updateTopics()
	if err != nil {
		this.config.GetLogger().Error("unable to update device registry after refresh notification", "error", err)
		this.mgwClient.SendClientError("unable to update device registry after refresh notification: " + util.MgwErrorMessage(err))
	}
	this.recordUpdate(err)
	// runs inside the on-connect handler of the mgw client and must not block
	select {
	case this.updateResult <- struct{}{}:
	default:
	}
	return
}

// recordUpdate counts consecutive failed updates, which shorten the delay of the next update.
func (this *Connector) recordUpdate(err error) {
	this.updateFailuresMux.Lock()
	defer this.updateFailuresMux.Unlock()
	if err != nil {
		this.updateFailures++
	} else {
		this.updateFailures = 0
	}
}

// nextUpdateDelay is the update period after a success and the retry delay, doubled per further failure and capped at the update period, after a failure.
func (this *Connector) nextUpdateDelay() time.Duration {
	this.updateFailuresMux.Lock()
	failures := this.updateFailures
	this.updateFailuresMux.Unlock()
	if failures == 0 {
		return this.updateTickerDuration
	}
	delay := this.retryDelay
	for i := 1; i < failures && delay < this.updateTickerDuration; i++ {
		delay *= 2
	}
	return min(max(delay, 1), this.updateTickerDuration)
}

func (this *Connector) start(ctx context.Context) (err error) {
	if this.config.HealthFile != "-" {
		path := this.config.HealthFile
		if path == "" {
			path = health.DefaultFile
		}
		go health.Run(ctx, path, this.healthTracker, this.config.GetLogger())
	}
	err = this.startPeriodicalTopicRegistryUpdate(ctx)
	if err != nil {
		return err
	}
	return nil
}

func (this *Connector) startPeriodicalTopicRegistryUpdate(ctx context.Context) (err error) {
	if this.config.UpdatePeriod != "" && this.config.UpdatePeriod != "-" {
		this.updateTickerDuration, err = time.ParseDuration(this.config.UpdatePeriod)
		if err != nil {
			this.config.GetLogger().Error("unable to parse update period as duration", "error", err, "period", this.config.UpdatePeriod)
			this.mgwClient.SendClientError("unable to parse update period as duration: " + util.MgwErrorMessage(err))
			return err
		}
		go this.runPeriodicalTopicRegistryUpdate(ctx)
	}
	return nil
}

func (this *Connector) splitTopicDescriptions(topics []TopicDescription) (events []TopicDescription, commands []TopicDescription, responses []TopicDescription) {
	for _, topic := range topics {
		if topic.GetEventTopic() != "" {
			events = append(events, topic)
		}
		if topic.GetResponseTopic() != "" && topic.GetCmdTopic() != "" {
			responses = append(responses, topic)
		}
		if topic.GetCmdTopic() != "" {
			commands = append(commands, topic)
		}
	}
	return
}

func (this *Connector) runPeriodicalTopicRegistryUpdate(ctx context.Context) {
	timer := time.NewTimer(this.nextUpdateDelay())
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			err := this.updateTopics()
			if err != nil {
				this.config.GetLogger().Error("unable to update topic registry", "error", err)
				this.mgwClient.SendClientError(util.MgwErrorMessage(err))
			}
			this.recordUpdate(err)
		case <-this.updateResult:
		}
		timer.Reset(this.nextUpdateDelay())
	}
}
