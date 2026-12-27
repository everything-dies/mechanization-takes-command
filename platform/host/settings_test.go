package host

import (
	"strings"
	"testing"
	"time"
)

func TestHostSettings(test *testing.T) {
	test.Setenv("SC_HOST_NAME", "parking-west")
	test.Setenv("SC_LISTEN_ADDR", ":0")
	test.Setenv("SC_DATABASE_URL", "postgres://parking@localhost/parking")
	test.Setenv("SC_REGION", "west")
	test.Setenv("SC_ENVIRONMENT", "staging")
	test.Setenv("SC_JWKS_URL", "https://parking.example/keys")
	test.Setenv("SC_JWT_ISSUER", "https://parking.example")
	test.Setenv("SC_JWT_AUDIENCE", "parking")
	test.Setenv("SC_JOB_TIMEOUT", "45s")
	test.Setenv("SC_SHUTDOWN_TIMEOUT", "15s")
	test.Setenv("SC_SERVICES", `{"optimizer":"https://optimizer.parking.example"}`)
	test.Setenv("SC_FEATURES", `{"resend-loyalty-rules":true,"rollback-city-tariffs":false}`)
	test.Setenv("SC_BUCKETS", `{"flags":{"url":"file:///flags","scope":"region"}}`)
	test.Setenv("SC_CRON", `{"expire-price-pilots":"-"}`)
	test.Setenv("SC_INTERVALS", `{"flags":"250ms","retainSent":"72h"}`)
	test.Setenv("SC_PARTNERS", `{"garage":{"tenant":"lisbon","active":true,"grants":{"lisbon":["read"]}}}`)
	test.Setenv("SC_PUBSUB_PROJECT", "parking")
	test.Setenv("SC_DEAD_LETTER_TOPIC", "parking-rejected")
	test.Setenv("SC_KAFKA_BROKERS", "kafka.parking.example:9092, backup.parking.example:9092")
	test.Setenv("SC_TOPICS", `{"rebalance":"zone-rebalance"}`)
	test.Setenv("SC_PUSH_JWKS_URL", "https://parking.example/push-keys")
	test.Setenv("SC_PUSH_ISSUER", "https://parking.example")
	test.Setenv("SC_PUSH_AUDIENCE", "parking-events")
	test.Setenv("SC_PUSH_ORIGINS", "parking.example")
	test.Setenv("SC_CLIENT_ID", "parking-host")
	test.Setenv("SC_CLIENT_SECRET", "test-secret")
	test.Setenv("SC_TOKEN_URL", "https://parking.example/token")
	test.Setenv("SC_CLIENT_SCOPES", "audit, rates")

	settings, err := FromEnv()
	if err != nil {
		test.Fatal(err)
	}
	if settings.Name != "parking-west" || settings.ListenAddress != ":0" || settings.Deployment.Region != "west" || settings.Deployment.Environment != "staging" {
		test.Errorf("host name, listen address, region and environment = %s, %s, %s, %s", settings.Name, settings.ListenAddress, settings.Deployment.Region, settings.Deployment.Environment)
	}
	if switches := settings.Features; !switches.FeatureEnabled("resend-loyalty-rules") || switches.FeatureEnabled("rollback-city-tariffs") {
		test.Errorf("enabled feature switches = %v", switches)
	}
	if settings.Deployment.Services["optimizer"] == "" || settings.Deployment.Cron["expire-price-pilots"] != "-" ||
		settings.Deployment.Intervals["flags"] != 250*time.Millisecond {
		test.Errorf("deployment settings = %+v", settings.Deployment)
	}
	if settings.JobTimeout != 45*time.Second || settings.Shutdown != 15*time.Second {
		test.Errorf("job timeout and shutdown deadline = %s, %s, want 45s and 15s", settings.JobTimeout, settings.Shutdown)
	}
	if settings.Buckets["flags"].Scope != "region" || settings.PubSubProject != "parking" || settings.DeadLetter != "parking-rejected" ||
		len(settings.KafkaBrokers) != 2 || settings.Topics["rebalance"] != "zone-rebalance" {
		test.Errorf("bucket, Pub/Sub and Kafka settings = %v, %q, %q, %v, %v", settings.Buckets, settings.PubSubProject, settings.DeadLetter, settings.KafkaBrokers, settings.Topics)
	}
	if settings.JWT.Audience != "parking" || settings.PushJWT.Audience != "parking-events" || len(settings.PushOrigins) != 1 {
		test.Errorf("bearer, push and origin settings = %+v, %+v, %v", settings.JWT, settings.PushJWT, settings.PushOrigins)
	}
	if settings.Credentials == nil {
		test.Error("credentials = nil, want OAuth client credentials")
	}
	partner, found, err := settings.Partners.Lookup(test.Context(), "garage")
	if err != nil || !found || partner.ID != "garage" || !partner.Active || partner.Tenant != "lisbon" {
		test.Errorf("partner identity = %q, %q, active %t, found %t, error %v", partner.ID, partner.Tenant, partner.Active, found, err)
	}
	for _, invalid := range []struct{ name, value string }{
		{"SC_HOST_NAME", ""}, {"SC_LISTEN_ADDR", ""}, {"SC_DATABASE_URL", ""}, {"SC_REGION", ""}, {"SC_ENVIRONMENT", ""},
		{"SC_ENVIRONMENT", "production"}, {"SC_JWKS_URL", ""}, {"SC_JWT_ISSUER", ""}, {"SC_JWT_AUDIENCE", ""},
		{"SC_JOB_TIMEOUT", ""}, {"SC_SHUTDOWN_TIMEOUT", ""}, {"SC_SERVICES", "[]"}, {"SC_JOB_TIMEOUT", "0s"}, {"SC_SHUTDOWN_TIMEOUT", "soon"},
		{"SC_INTERVALS", `{"flags":"-1s"}`}, {"SC_PUBSUB_PROJECT", ""}, {"SC_PUSH_AUDIENCE", ""},
		{"SC_CLIENT_SECRET", ""}, {"SC_PARTNERS", `{"garage":{"id":"other"}}`},
	} {
		test.Run(invalid.name, func(test *testing.T) {
			test.Setenv(invalid.name, invalid.value)
			if _, err := FromEnv(); err == nil || !strings.Contains(err.Error(), invalid.name) {
				test.Errorf("invalid %s gave %v", invalid.name, err)
			}
		})
	}
}
