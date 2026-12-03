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

package configuration

import (
	"encoding/json"
	"fmt"
	"log"
	"log/slog"
	"os"
	"reflect"
	"regexp"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	struct_logger "github.com/SENERGY-Platform/go-service-base/struct-logger"
	"github.com/SENERGY-Platform/models/go/models"
)

type Config struct {
	ConnectorId              string `json:"connector_id"`
	MgwMqttBroker            string `json:"mgw_mqtt_broker"`
	MgwMqttUser              string `json:"mgw_mqtt_user"`
	MgwMqttPw                string `json:"mgw_mqtt_pw"`
	MgwMqttClientId          string `json:"mgw_mqtt_client_id"`
	Debug                    bool   `json:"debug"`
	UpdatePeriod             string `json:"update_period"`
	DeviceDescriptionsDir    string `json:"device_descriptions_dir"`
	MqttPw                   string `json:"mqtt_pw"`
	MqttUser                 string `json:"mqtt_user"`
	MqttEventClientId        string `json:"mqtt_event_client_id"`
	MqttCmdClientId          string `json:"mqtt_cmd_client_id"`
	MqttBroker               string `json:"mqtt_broker"`
	MqttInsecureSkipVerify   bool   `json:"mqtt_insecure_skip_verify"`
	DeleteDevices            bool   `json:"delete_devices"`
	MaxCorrelationIdAge      string `json:"max_correlation_id_age"`
	ErrorDeduplicationPeriod string `json:"error_deduplication_period"`
	ActivateDevicesOnEvent   bool   `json:"activate_devices_on_event"`
	ActivatedDevicesFile     string `json:"activated_devices_file"`
	RegisteredDevicesFile    string `json:"registered_devices_file"`

	GeneratorUse bool `json:"generator_use"`

	GeneratorMgwCertManagerUrl string `json:"generator_mgw_cert_manager_url"` //alternative to GeneratorAuthEndpoint

	GeneratorAuthEndpoint     string `json:"generator_auth_endpoint"`
	GeneratorAuthClientId     string `json:"generator_auth_client_id"`
	GeneratorAuthClientSecret string `json:"generator_auth_client_secret"`
	GeneratorAuthUsername     string `json:"generator_auth_username"`
	GeneratorAuthPassword     string `json:"generator_auth_password"`

	GeneratorDeviceRepositoryUrl      string `json:"generator_device_repository_url"`
	GeneratorFilterDevicesByAttribute string `json:"generator_filter_devices_by_attribute"`

	GeneratorDeviceDescriptionsDir string `json:"generator_device_descriptions_dir"`

	GeneratorTruncateDevicePrefix string `json:"generator_truncate_device_prefix"`

	DeviceRepoCacheDuration            string `json:"device_repo_cache_duration"`
	OnlineCheckFunctionId              string `json:"online_check_function_id"`
	OnlineCheckBooleanCharacteristicId string `json:"online_check_boolean_characteristic_id"`

	OnlineCheckHealthWindow      string `json:"online_check_health_window"`       // duration; empty means 15m
	OnlineCheckHealthMinFailures int64  `json:"online_check_health_min_failures"` // <= 0 means 3
	HealthFile                   string `json:"health_file"`                      // empty means /tmp/mgw-mqtt-dc-health, "-" disables the file

	ProtocolDescription   models.Protocol `json:"protocol_description"`
	ProtocolDataFieldName string          `json:"protocol_data_field_name"`

	LogLevel string       `json:"log_level"`
	logger   *slog.Logger `json:"-"`
}

// loads config from json in location and used environment variables (e.g ZookeeperUrl --> ZOOKEEPER_URL)
func Load(location string) (config Config, err error) {
	file, error := os.Open(location)
	if error != nil {
		log.Println("error on config load: ", error)
		return config, error
	}
	decoder := json.NewDecoder(file)
	error = decoder.Decode(&config)
	if error != nil {
		log.Println("invalid config json: ", error)
		return config, error
	}
	handleEnvironmentVars(&config)
	config.GetLogger()
	return config, nil
}

func (this Config) GeneratorAuthEnabled() bool {
	return this.GeneratorAuthEndpoint != "" && this.GeneratorAuthEndpoint != "-"
}

var camel = regexp.MustCompile("(^[^A-Z]*|[A-Z]*)([A-Z][^A-Z]+|$)")

func fieldNameToEnvName(s string) string {
	var a []string
	for _, sub := range camel.FindAllStringSubmatch(s, -1) {
		if sub[1] != "" {
			a = append(a, sub[1])
		}
		if sub[2] != "" {
			a = append(a, sub[2])
		}
	}
	return strings.ToUpper(strings.Join(a, "_"))
}

// preparations for docker
func handleEnvironmentVars(config *Config) {
	configValue := reflect.Indirect(reflect.ValueOf(config))
	configType := configValue.Type()
	for index := 0; index < configType.NumField(); index++ {
		fieldName := configType.Field(index).Name
		envName := fieldNameToEnvName(fieldName)
		envValue := os.Getenv(envName)
		if envValue != "" {
			fmt.Println("use environment variable: ", envName, " = ", envValue)
			if configValue.FieldByName(fieldName).Kind() == reflect.Int64 {
				i, _ := strconv.ParseInt(envValue, 10, 64)
				configValue.FieldByName(fieldName).SetInt(i)
			}
			if configValue.FieldByName(fieldName).Kind() == reflect.String {
				configValue.FieldByName(fieldName).SetString(envValue)
			}
			if configValue.FieldByName(fieldName).Kind() == reflect.Bool {
				b, _ := strconv.ParseBool(envValue)
				configValue.FieldByName(fieldName).SetBool(b)
			}
			if configValue.FieldByName(fieldName).Kind() == reflect.Float64 {
				f, _ := strconv.ParseFloat(envValue, 64)
				configValue.FieldByName(fieldName).SetFloat(f)
			}
			if configValue.FieldByName(fieldName).Kind() == reflect.Slice {
				val := []string{}
				for _, element := range strings.Split(envValue, ",") {
					val = append(val, strings.TrimSpace(element))
				}
				configValue.FieldByName(fieldName).Set(reflect.ValueOf(val))
			}
			if configValue.FieldByName(fieldName).Kind() == reflect.Map {
				value := map[string]string{}
				for _, element := range strings.Split(envValue, ",") {
					keyVal := strings.Split(element, ":")
					key := strings.TrimSpace(keyVal[0])
					val := strings.TrimSpace(keyVal[1])
					value[key] = val
				}
				configValue.FieldByName(fieldName).Set(reflect.ValueOf(value))
			}
		}
	}
}

func (this *Config) GetLogger() *slog.Logger {
	if this.logger == nil {
		if this.Debug {
			this.LogLevel = "debug"
		}
		info, ok := debug.ReadBuildInfo()
		project := ""
		org := ""
		if ok {
			if parts := strings.Split(info.Main.Path, "/"); len(parts) > 2 {
				project = strings.Join(parts[2:], "/")
				org = strings.Join(parts[:2], "/")
			}
		}
		this.logger = struct_logger.New(
			struct_logger.Config{
				Handler:    struct_logger.JsonHandlerSelector,
				Level:      this.LogLevel,
				TimeFormat: time.RFC3339Nano,
				TimeUtc:    true,
				AddMeta:    true,
			},
			os.Stdout,
			org,
			project,
		)
		slog.SetDefault(this.logger)
		slog.SetLogLoggerLevel(slog.LevelInfo)
	}
	return this.logger
}
