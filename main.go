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

package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/SENERGY-Platform/mgw-mqtt-dc/pkg/configuration"
	"github.com/SENERGY-Platform/mgw-mqtt-dc/pkg/connector"
	"github.com/SENERGY-Platform/mgw-mqtt-dc/pkg/health"
)

func main() {
	configLocation := flag.String("config", "config.json", "configuration file")
	healthcheck := flag.Bool("healthcheck", false, "check the status file written by the running connector and exit with 0 if healthy")
	healthFile := flag.String("health-file", "", "status file for -healthcheck (default: env HEALTH_FILE, then "+health.DefaultFile+")")
	flag.Parse()

	if *healthcheck {
		// deliberately reads no config and opens no connections
		path := *healthFile
		if path == "" {
			path = os.Getenv("HEALTH_FILE")
		}
		if path == "" {
			path = health.DefaultFile
		}
		os.Exit(health.Check(path, time.Now(), os.Stdout))
	}

	config, err := configuration.Load(*configLocation)
	if err != nil {
		log.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())

	_, err = connector.New(ctx, config)
	if err != nil {
		config.GetLogger().Error("fatal error starting connector", "error", err)
		log.Fatal(err)
		return
	}

	go func() {
		shutdown := make(chan os.Signal, 1)
		signal.Notify(shutdown, syscall.SIGINT, syscall.SIGTERM, syscall.SIGKILL)
		sig := <-shutdown
		config.GetLogger().Info("received shutdown signal", "signal", sig)
		cancel()
	}()

	<-ctx.Done()                //waiting for context end; may happen by shutdown signal
	time.Sleep(1 * time.Second) //give go routines time for cleanup
}
