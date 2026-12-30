package platform

import (
	"github.com/open-feature/go-sdk/openfeature"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

// Dependencies is the shared platform surface for every service feature.
type Dependencies struct {
	Deployment
	Config        RegionConfig
	Clock         Clock
	Store         Store
	Tenants       Tenants
	Agents        Agents
	AccessAuditor AccessAuditor
	Tokens        Tokens
	Queue         Queue
	Logger        Logger
	Partners      Partners
	PushProtocols map[string]PushProtocol
	Flags         openfeature.IClient
	Meter         metric.Meter
	Tracer        trace.Tracer
	Credentials   Credentials
	Files         Files
	Schedules     ScheduleStore
	Publications  Publications
	Jobs          Jobs
	Operations    Operations
	Flows         Flows
	Sinks         Sinks
	Deliveries    Deliveries
}
