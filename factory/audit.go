package factory

import (
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"time"

	"github.com/everything-dies/mechanization-takes-command/platform"
)

const auditTopic = "audit"

// AuditSettings identifies a feature's action and the columns omitted from its audit record.
type AuditSettings struct {
	Action string
	Hide   []string
}

type auditRecord struct {
	Change
	ID      string         `json:"id"`
	Time    time.Time      `json:"time"`
	Tenant  string         `json:"tenant"`
	Region  string         `json:"region"`
	AgentID string         `json:"agentId,omitempty"`
	OwnerID string         `json:"ownerId,omitempty"`
	Actor   string         `json:"actor"`
	Action  string         `json:"action"`
	Before  map[string]any `json:"before,omitempty"`
	After   map[string]any `json:"after,omitempty"`
	Feature string         `json:"feature"`
	TraceID string         `json:"traceId"`
}

// Record stages the change from a generated work hook in its business transaction.
func (settings AuditSettings) Record(env Env, feature string, change Change) error {
	return settings.record(env, feature, change, nil, nil)
}

func (settings AuditSettings) record(env Env, feature string, change Change, before, after map[string]any) error {
	if settings.Action == "" {
		return nil
	}
	tx, ok := env.Tx.(*traced)
	if !ok {
		return fmt.Errorf("%w: audit requires a business transaction", platform.ErrRejected)
	}
	if !tx.wroteBusiness.Load() {
		return nil
	}
	return settings.stage(env, tx, feature, change, before, after)
}

func (settings AuditSettings) recordFlow(tx *traced, caller platform.Identity, feature, state string, change Change) error {
	if settings.Action == "" {
		return nil
	}
	settings.Action += "." + state
	env := Env{Tx: tx, Caller: caller, Clock: tx.runtime.Deps.Clock}
	return settings.stage(env, tx, feature, change, nil, nil)
}

func (settings AuditSettings) stage(env Env, tx *traced, feature string, change Change, before, after map[string]any) error {
	actor := env.Caller.UserID
	var agentID, ownerID string
	if env.Caller.Partner != "" {
		actor = env.Caller.Partner
	}
	if env.Caller.AgentID != "" {
		agentID, ownerID = env.Caller.AgentID, env.Caller.OwnerID
		actor = "agent:" + agentID
	}
	if actor == "" {
		actor = "system:" + feature
	}
	change.Detail = maps.Clone(change.Detail)
	for _, column := range settings.Hide {
		delete(change.Detail, column)
	}
	return env.Publish(auditTopic, auditRecord{
		Change: change, ID: NewID(), Time: env.Clock.Now().UTC(), Tenant: env.Caller.Tenant,
		Region: tx.runtime.Deps.Region, Actor: actor, Action: settings.Action, Before: before, After: after,
		AgentID: agentID, OwnerID: ownerID, Feature: feature, TraceID: platform.TraceID(tx.ctx),
	})
}

// snapshot copies visible column values before work can mutate values held by reference.
func (settings AuditSettings) snapshot(row any) (map[string]any, error) {
	if settings.Action == "" {
		return nil, nil
	}
	value := reflect.ValueOf(row)
	for value.Kind() == reflect.Pointer && !value.IsNil() {
		value = value.Elem()
	}
	if value.Kind() != reflect.Struct {
		return nil, fmt.Errorf("%w: audit row must be a struct", platform.ErrRejected)
	}
	columns := make(map[string]any, value.NumField())
	for index := range value.NumField() {
		field := value.Type().Field(index)
		column := field.Tag.Get("db")
		if column == "" {
			column = field.Name
		}
		if column == "-" || !field.IsExported() || slices.Contains(settings.Hide, column) {
			continue
		}
		data, err := json.Marshal(value.Field(index).Interface())
		if err != nil {
			return nil, err
		}
		columns[column] = json.RawMessage(data)
	}
	return columns, nil
}
