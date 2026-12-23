package postgres_test

import (
	"bytes"
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/riverqueue/river"
)

func TestPartnerSignatureClaimsAcrossCities(test *testing.T) {
	const signatureBytes = 32
	const validity = time.Hour
	store := postgres.New(storetest.New(test))
	signature := bytes.Repeat([]byte{1}, signatureBytes)
	expires := time.Now().Add(validity)
	partners := []platform.PartnerCredentials{{ID: "garage-lisbon", Tenant: "lisbon"}, {ID: "garage-porto", Tenant: "porto"}}
	for _, partner := range partners {
		for _, want := range []bool{true, false} {
			got, err := store.ClaimPartnerSignature(test.Context(), partner.ID, signature, expires)
			if got != want || err != nil {
				test.Fatalf("%s partner %s claim = %t, %v, want %t", partner.Tenant, partner.ID, got, err, want)
			}
		}
	}
}

func TestPartnerSignatureClaimsAndCleanup(test *testing.T) {
	const queue = "partner_signature_cleanup"
	ctx, cancel := context.WithTimeout(test.Context(), 20*time.Second)
	defer cancel()
	signature := bytes.Repeat([]byte{1}, 32)
	pool := storetest.New(test, `INSERT INTO public.partner_signatures (partner, signature, expires_at)
		VALUES ('expired-garage', decode(repeat('01', 32), 'hex'), statement_timestamp() - interval '1 day')`)
	store := postgres.New(pool)
	expiry := time.Now().Add(time.Hour)
	var successes atomic.Int32
	start := make(chan struct{})
	var group sync.WaitGroup
	for range 2 {
		group.Go(func() {
			<-start
			claimed, err := store.ClaimPartnerSignature(ctx, "garage", signature, expiry)
			if err != nil {
				test.Errorf("claim signature: %v", err)
			}
			if claimed {
				successes.Add(1)
			}
		})
	}
	close(start)
	group.Wait()
	if successes.Load() != 1 {
		test.Fatalf("accepted %d concurrent claims", successes.Load())
	}

	jobs := postgres.NewWorkerJobs(pool, river.Config{TestOnly: true})
	if err := jobs.RegisterPartnerSignatureCleanup(); err != nil {
		test.Fatal(err)
	}
	if err := jobs.Start(ctx); err != nil {
		test.Fatal(err)
	}
	defer func() {
		stop, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := jobs.Stop(stop); err != nil {
			test.Error(err)
		}
	}()
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		var complete bool
		err := pool.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM public.river_job WHERE queue = $1 AND state = 'completed')", queue).Scan(&complete)
		if err != nil {
			test.Fatal(err)
		}
		if complete {
			break
		}
		select {
		case <-ctx.Done():
			test.Fatal("cleanup job did not complete")
		case <-tick.C:
		}
	}
	for partner, want := range map[string]bool{"expired-garage": true, "garage": false, "other-garage": true} {
		got, err := store.ClaimPartnerSignature(ctx, partner, signature, expiry)
		if err != nil || got != want {
			test.Errorf("claim after cleanup for %s: %v, %v", partner, got, err)
		}
	}
}
