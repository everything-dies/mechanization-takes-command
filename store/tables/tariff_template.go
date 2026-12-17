package tables

import (
	"time"

	"github.com/jackc/pgx/v5/pgtype"
)

func NewTariffTemplate(id, name string, at time.Time) Tariff {
	return Tariff{ID: id, Name: name, Status: "draft", UpdatedAt: pgtype.Timestamptz{Time: at, Valid: true}}
}
