package main

import (
	"github.com/everything-dies/mechanization-takes-command/app"
	"github.com/everything-dies/mechanization-takes-command/platform/host"
	"github.com/everything-dies/mechanization-takes-command/platform/postgres"
	"github.com/everything-dies/mechanization-takes-command/service"
	"github.com/everything-dies/mechanization-takes-command/store/migrations"
)

func main() {
	host.Main(service.NewServiceWithServices, service.OutboxPolicies, app.ConfiguredServices, postgres.WithMigrations(migrations.Files))
}
