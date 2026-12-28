package main

import (
	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/host"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/service"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/migrations"
)

func main() {
	host.Main(service.NewService, service.OutboxPolicies, factory.ConfiguredServices, postgres.WithMigrations(migrations.Files))
}
