package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"example.com/parking/app"
	"example.com/parking/service"
	"example.com/parking/store/migrations"
	"github.com/everything-dies/mechanization-takes-command/factory"
	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/platform/host"
	"github.com/everything-dies/mechanization-takes-command/platform/postgres"
	mtcblob "github.com/everything-dies/mtc-blob"
	mtckafka "github.com/everything-dies/mtc-kafka"
	mtcpubsub "github.com/everything-dies/mtc-pubsub"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	settings, err := host.FromEnv()
	if err == nil {
		settings.OpenFiles = func(ctx context.Context, buckets map[string]host.BucketConfig) (platform.Files, func(context.Context) error, error) {
			config := make(map[string]mtcblob.BucketConfig, len(buckets))
			for name, bucket := range buckets {
				config[name] = mtcblob.BucketConfig{URL: bucket.URL, Scope: bucket.Scope}
			}
			return mtcblob.OpenFromMap(ctx, config)
		}
		settings.OpenQueue = func(ctx context.Context, project, deadLetter string) (host.QueueRunner, error) {
			return mtcpubsub.NewQueue(ctx, project, deadLetter)
		}
		settings.OpenTopicSink = func(ctx context.Context, settings host.Settings, policy factory.SinkPolicy, topic string) (platform.Sink, func(context.Context) error, error) {
			switch policy.Type {
			case "push":
				if settings.PubSubProject == "" {
					return nil, nil, errors.New("SC_PUBSUB_PROJECT is required")
				}
				return mtcpubsub.OpenSink(settings.PubSubProject)(ctx, topic, policy)
			case "broker":
				if len(settings.KafkaBrokers) == 0 {
					return nil, nil, errors.New("SC_KAFKA_BROKERS is required")
				}
				return mtckafka.OpenSink(settings.KafkaBrokers, nil)(ctx, topic, policy)
			default:
				return nil, nil, fmt.Errorf("unknown sink type %q", policy.Type)
			}
		}
		err = host.Run(ctx, settings, service.NewServiceWithServices, service.OutboxPolicies(), app.ConfiguredServices, postgres.WithMigrations(migrations.Files))
	}
	stop()
	if err != nil {
		slog.Error("host stopped", "error", err)
		os.Exit(1)
	}
}
