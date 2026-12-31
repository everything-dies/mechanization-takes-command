// Package host runs a service with deployment settings and concrete platform adapters.
package host

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/everything-dies/mechanization-takes-command/factory"
	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/metric"
)

// JWTSettings identifies a remote signing key set and the tokens it issues.
type JWTSettings struct{ Endpoint, Issuer, Audience string }

// BucketConfig selects the URL and tenancy scope for one bucket.
type BucketConfig struct {
	URL   string `json:"url"`
	Scope string `json:"scope"`
}

// QueueRunner receives subscriptions and provides the queue operations.
type QueueRunner interface {
	platform.Queue
	Run(context.Context, map[string]platform.Subscription) error
	Close(context.Context) error
}

// Settings configures one host and its adapters.
type Settings struct {
	WrapHandler       func(http.Handler) http.Handler
	RegisterMetrics   func(metric.Meter) (func(context.Context) error, error)
	OnPool            func(*pgxpool.Pool)
	Deployment        platform.Deployment
	Features          platform.FeatureSwitches
	Name              string
	ListenAddress     string
	OpsAddress        string
	DrainDelay        time.Duration
	DBMaxConns        int32
	DBMinConns        int32
	DBMaxConnLifetime time.Duration
	Agents            platform.Agents
	DatabaseURL       string
	Credentials       platform.Credentials
	AgentJWTIssuers   []string
	JWT               JWTSettings
	PushJWT           JWTSettings
	PushOrigins       []string
	Buckets           map[string]BucketConfig
	OpenFiles         func(context.Context, map[string]BucketConfig) (platform.Files, func(context.Context) error, error)
	OpenQueue         func(context.Context, string, string) (QueueRunner, error)
	OpenTopicSink     func(context.Context, Settings, factory.SinkPolicy, string) (platform.Sink, func(context.Context) error, error)
	PubSubProject     string
	DeadLetter        string
	KafkaBrokers      []string
	Topics            map[string]string
	Partners          platform.Partners
	JobTimeout        time.Duration
	Shutdown          time.Duration
}

// FromEnv loads and validates the SC_ deployment settings.
func FromEnv() (Settings, error) {
	settings := Settings{
		Name:          os.Getenv("SC_HOST_NAME"),
		ListenAddress: os.Getenv("SC_LISTEN_ADDR"),
		OpsAddress:    os.Getenv("SC_OPS_ADDR"),
		DatabaseURL:   os.Getenv("SC_DATABASE_URL"),
		PubSubProject: os.Getenv("SC_PUBSUB_PROJECT"),
		DeadLetter:    os.Getenv("SC_DEAD_LETTER_TOPIC"),
		KafkaBrokers:  list("SC_KAFKA_BROKERS"),
		Deployment: platform.Deployment{
			Region:      os.Getenv("SC_REGION"),
			Environment: platform.Environment(os.Getenv("SC_ENVIRONMENT")),
		},
		JWT:             JWTSettings{os.Getenv("SC_JWKS_URL"), os.Getenv("SC_JWT_ISSUER"), os.Getenv("SC_JWT_AUDIENCE")},
		PushJWT:         JWTSettings{os.Getenv("SC_PUSH_JWKS_URL"), os.Getenv("SC_PUSH_ISSUER"), os.Getenv("SC_PUSH_AUDIENCE")},
		PushOrigins:     list("SC_PUSH_ORIGINS"),
		AgentJWTIssuers: list("SC_AGENT_JWT_ISSUERS"),
	}
	for _, name := range []string{
		"SC_HOST_NAME", "SC_LISTEN_ADDR", "SC_DATABASE_URL", "SC_REGION", "SC_ENVIRONMENT",
		"SC_JWKS_URL", "SC_JWT_ISSUER", "SC_JWT_AUDIENCE", "SC_JOB_TIMEOUT", "SC_SHUTDOWN_TIMEOUT",
	} {
		if strings.TrimSpace(os.Getenv(name)) == "" {
			return Settings{}, fmt.Errorf("%s is required", name)
		}
	}
	switch settings.Deployment.Environment {
	case platform.EnvLocal, platform.EnvTest, platform.EnvStaging, platform.EnvProd:
	default:
		return Settings{}, errors.New("SC_ENVIRONMENT must be local, test, staging or prod")
	}
	if (settings.PubSubProject == "") != (settings.DeadLetter == "") {
		return Settings{}, errors.New("SC_PUBSUB_PROJECT and SC_DEAD_LETTER_TOPIC are required together")
	}
	push := settings.PushJWT
	if (push != (JWTSettings{}) || len(settings.PushOrigins) > 0) &&
		(push.Endpoint == "" || push.Issuer == "" || push.Audience == "" || len(settings.PushOrigins) == 0) {
		return Settings{}, errors.New("SC_PUSH_JWKS_URL, SC_PUSH_ISSUER, SC_PUSH_AUDIENCE and SC_PUSH_ORIGINS are required together")
	}
	credentials := platform.ClientCredentials{
		ClientID: os.Getenv("SC_CLIENT_ID"), ClientSecret: os.Getenv("SC_CLIENT_SECRET"),
		TokenURL: os.Getenv("SC_TOKEN_URL"), Scopes: list("SC_CLIENT_SCOPES"),
	}
	if credentials.ClientID != "" || credentials.ClientSecret != "" || credentials.TokenURL != "" || len(credentials.Scopes) > 0 {
		if credentials.ClientID == "" || credentials.ClientSecret == "" || credentials.TokenURL == "" {
			return Settings{}, errors.New("SC_CLIENT_ID, SC_CLIENT_SECRET and SC_TOKEN_URL are required together")
		}
		settings.Credentials = credentials
	}
	var intervals map[string]string
	for _, field := range []struct {
		name        string
		destination any
	}{
		{"SC_FEATURES", &settings.Features}, {"SC_SERVICES", &settings.Deployment.Services},
		{"SC_BUCKETS", &settings.Buckets}, {"SC_TOPICS", &settings.Topics},
		{"SC_CRON", &settings.Deployment.Cron}, {"SC_INTERVALS", &intervals},
	} {
		if raw := os.Getenv(field.name); raw != "" {
			if err := json.Unmarshal([]byte(raw), field.destination); err != nil {
				return Settings{}, fmt.Errorf("%s must be a JSON object with the documented values", field.name)
			}
		}
	}
	settings.Deployment.Intervals = make(map[string]time.Duration, len(intervals))
	for name, value := range intervals {
		duration, err := positiveDuration("SC_INTERVALS."+name, value)
		if err != nil {
			return Settings{}, err
		}
		settings.Deployment.Intervals[name] = duration
	}
	if settings.OpsAddress != "" {
		_, port, err := net.SplitHostPort(settings.OpsAddress)
		n, portErr := strconv.Atoi(port)
		if err != nil || portErr != nil || n < 0 || n > 65535 {
			return Settings{}, errors.New("SC_OPS_ADDR must be a host:port address")
		}
	}
	for _, field := range []struct {
		name   string
		target *time.Duration
	}{{"SC_DRAIN_DELAY", &settings.DrainDelay}, {"SC_DB_MAX_CONN_LIFETIME", &settings.DBMaxConnLifetime}} {
		if raw := os.Getenv(field.name); raw != "" {
			value, err := positiveDuration(field.name, raw)
			if err != nil {
				return Settings{}, err
			}
			*field.target = value
		}
	}
	for _, field := range []struct {
		name   string
		target *int32
		min    int64
	}{{"SC_DB_MAX_CONNS", &settings.DBMaxConns, 1}, {"SC_DB_MIN_CONNS", &settings.DBMinConns, 0}} {
		if raw := os.Getenv(field.name); raw != "" {
			value, err := strconv.ParseInt(raw, 10, 32)
			if err != nil || value < field.min {
				return Settings{}, fmt.Errorf("%s must be an integer of at least %d", field.name, field.min)
			}
			*field.target = int32(value)
		}
	}
	if settings.DBMaxConns > 0 && settings.DBMinConns > settings.DBMaxConns {
		return Settings{}, errors.New("SC_DB_MIN_CONNS must not exceed SC_DB_MAX_CONNS")
	}
	var err error
	if settings.JobTimeout, err = positiveDuration("SC_JOB_TIMEOUT", os.Getenv("SC_JOB_TIMEOUT")); err != nil {
		return Settings{}, err
	}
	if settings.Shutdown, err = positiveDuration("SC_SHUTDOWN_TIMEOUT", os.Getenv("SC_SHUTDOWN_TIMEOUT")); err != nil {
		return Settings{}, err
	}
	if raw := os.Getenv("SC_PARTNERS"); raw != "" {
		partners, err := platform.ParsePartners(raw)
		if err != nil {
			return Settings{}, fmt.Errorf("SC_PARTNERS: %w", err)
		}
		settings.Partners = partners
	}
	return settings, nil
}

func positiveDuration(name, value string) (time.Duration, error) {
	duration, err := time.ParseDuration(value)
	if err != nil || duration <= 0 {
		return 0, fmt.Errorf("%s must be a positive duration", name)
	}
	return duration, nil
}

func list(name string) []string {
	var values []string
	for _, value := range strings.Split(os.Getenv(name), ",") {
		if value = strings.TrimSpace(value); value != "" {
			values = append(values, value)
		}
	}
	return values
}
