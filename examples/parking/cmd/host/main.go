package main

import (
	"example.com/parking/app"
	"example.com/parking/service"
	"example.com/parking/store/migrations"
	"github.com/everything-dies/mechanization-takes-command/platform/host"
	"github.com/everything-dies/mechanization-takes-command/platform/postgres"
)

func main() {
	host.Main(service.NewServiceWithServices, service.OutboxPolicies, app.ConfiguredServices, postgres.WithMigrations(migrations.Files))
}
