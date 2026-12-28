package blobfiles

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/url"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/everything-dies/mechanization-takes-command/platform"
	"gocloud.dev/blob"
	"gocloud.dev/blob/fileblob"
	"gocloud.dev/blob/memblob"
)

func TestTenantScopeChecksumConditionalSaveAndGzip(test *testing.T) {
	bucket := memblob.OpenBucket(nil)
	defer func() { _ = bucket.Close() }()
	files := New(map[string]*blob.Bucket{"imports": bucket}, map[string]string{"imports": "tenant"})
	ctx := platform.WithFileTenant(context.Background(), "lisbon")
	payload := []byte("parking zones")
	checksum := sha256.Sum256(payload)
	info, err := files.Save(ctx, "imports", "zones.json", bytes.NewReader(payload), platform.FileInfo{ContentType: "application/json", Checksum: hex.EncodeToString(checksum[:])}, platform.SaveOptions{IfAbsent: true})
	if err != nil {
		test.Fatal(err)
	}
	if info.Checksum != hex.EncodeToString(checksum[:]) {
		test.Fatalf("checksum %q does not match %x", info.Checksum, checksum)
	}
	readInfo, err := files.Info(ctx, "imports", "zones.json")
	if err != nil || readInfo.Checksum != hex.EncodeToString(checksum[:]) {
		test.Fatalf("Info checksum = %q, %v", readInfo.Checksum, err)
	}
	if _, saveError := files.Save(ctx, "imports", "zones.json", bytes.NewReader([]byte("wrong checksum")), platform.FileInfo{Checksum: "invalid"}, platform.SaveOptions{}); saveError == nil {
		test.Fatal("save with a mismatched checksum succeeded")
	}
	reader, _, err := files.Open(ctx, "imports", "zones.json")
	if err != nil {
		test.Fatal(err)
	}
	unchanged, readError := io.ReadAll(reader)
	closeError := reader.Close()
	if readError != nil || closeError != nil || !bytes.Equal(unchanged, payload) {
		test.Fatalf("failed save changed the old object: %q, %v, %v", unchanged, readError, closeError)
	}
	if _, saveError := files.Save(ctx, "imports", "zones.json", bytes.NewReader([]byte("replacement")), platform.FileInfo{}, platform.SaveOptions{IfAbsent: true}); saveError == nil {
		test.Fatal("conditional save replaced the existing object")
	}
	wrong := platform.WithFileTenant(context.Background(), "porto")
	if _, _, openError := files.Open(wrong, "imports", "zones.json"); openError == nil {
		test.Fatal("another tenant opened Lisbon's object")
	}
	if _, _, openError := files.Open(ctx, "imports", "porto/zones.json"); openError == nil {
		test.Fatal("a path escaped the tenant namespace")
	}
	compressedInfo, err := files.Save(ctx, "imports", "zones.gz", bytes.NewReader(payload), platform.FileInfo{ContentType: "application/json"}, platform.SaveOptions{})
	if err != nil {
		test.Fatal(err)
	}
	stored, err := bucket.ReadAll(ctx, "lisbon/zones.gz")
	if err != nil {
		test.Fatal(err)
	}
	storedHash := sha256.Sum256(stored)
	if compressedInfo.Checksum != hex.EncodeToString(storedHash[:]) {
		test.Fatal("gzip checksum is not the checksum of stored bytes")
	}
	reader, _, err = files.Open(ctx, "imports", "zones.gz")
	if err != nil {
		test.Fatal(err)
	}
	decoded, err := io.ReadAll(reader)
	if closeError := reader.Close(); err == nil {
		err = closeError
	}
	if err != nil || !bytes.Equal(decoded, payload) {
		test.Fatalf("gzip round trip = %q, %v", decoded, err)
	}
}

func TestFileBucketURL(test *testing.T) {
	files, err := Open(context.Background(), map[string]Config{"imports": {URL: "file://" + test.TempDir(), Scope: "tenant"}})
	if err != nil {
		test.Fatal(err)
	}
	defer func() { _ = files.Close() }()
	ctx := platform.WithFileTenant(context.Background(), "lisbon")
	if _, err := files.Save(ctx, "imports", "one.txt", bytes.NewReader([]byte("one")), platform.FileInfo{}, platform.SaveOptions{}); err != nil {
		test.Fatal(err)
	}
	if _, err := files.Info(ctx, "imports", "one.txt"); err != nil {
		test.Fatal(err)
	}
}

func TestSignedURLScopeAndExpiry(test *testing.T) {
	for _, address := range []string{"mem://", "file://" + test.TempDir()} {
		files, err := Open(test.Context(), map[string]Config{"reports": {URL: address, Scope: "tenant"}})
		if err != nil {
			test.Fatal(err)
		}
		test.Cleanup(func() { _ = files.Close() })
		ctx := platform.WithFileTenant(test.Context(), "lisbon")
		start := time.Now()
		link, err := files.SignedURL(ctx, "reports", "day & night.csv", time.Minute)
		if err != nil {
			test.Fatal(err)
		}
		signed, err := url.Parse(link)
		if err != nil {
			test.Fatal(err)
		}
		key, err := files.local["reports"].KeyFromURL(ctx, signed)
		if err != nil || key != "lisbon/day & night.csv" || signed.Query().Get("method") != "GET" || signed.Host != "files.invalid" {
			test.Fatalf("unexpected signed object %q: %v", key, err)
		}
		expiry, err := strconv.ParseInt(signed.Query().Get("expiry"), 10, 64)
		if err != nil || expiry < start.Add(time.Minute).Unix() || expiry > time.Now().Add(time.Minute).Unix() {
			test.Fatalf("unexpected expiry %d: %v", expiry, err)
		}
		query := signed.Query()
		query.Set("obj", "porto/day & night.csv")
		signed.RawQuery = query.Encode()
		if _, err := files.local["reports"].KeyFromURL(ctx, signed); err == nil {
			test.Fatal("signature accepted a different tenant")
		}
		for _, invalid := range []struct {
			tenant, bucket, name string
			ttl                  time.Duration
		}{
			{"lisbon", "other", "day", time.Minute},
			{"", "reports", "day", time.Minute},
			{platform.EveryTenant, "reports", "day", time.Minute},
			{"../porto", "reports", "day", time.Minute},
			{"lisbon", "reports", "../day", time.Minute},
			{"lisbon", "reports", `..\day`, time.Minute},
			{"lisbon", "reports", "day", 0},
			{"lisbon", "reports", "day", -time.Second},
			{"lisbon", "reports", "day", platform.MaxSignedURLTTL + 1},
		} {
			scope := platform.WithFileTenant(ctx, invalid.tenant)
			if got, signErr := files.SignedURL(scope, invalid.bucket, invalid.name, invalid.ttl); signErr == nil || got != "" {
				test.Errorf("signed invalid request %+v", invalid)
			}
		}
	}
}

func TestLocalSignerAndDriverPrecedence(test *testing.T) {
	synctest.Test(test, func(test *testing.T) {
		ctx := platform.WithFileTenant(test.Context(), "lisbon")
		signer := fileblob.NewURLSignerHMAC(&url.URL{Scheme: "https", Host: "reports.invalid"}, []byte(test.Name()))
		var first string
		for _, address := range []string{"mem://", "file://" + test.TempDir()} {
			files, err := Open(ctx, map[string]Config{"reports": {URL: address, Scope: "tenant", LocalSigner: signer}})
			if err != nil {
				test.Fatal(err)
			}
			defer func() { _ = files.Close() }()
			link, err := files.SignedURL(ctx, "reports", "day.csv", time.Minute)
			if err != nil || link == "" || first != "" && link != first {
				test.Fatalf("inconsistent local signing: %v", err)
			}
			first = link
		}
		bucket, err := fileblob.OpenBucket(test.TempDir(), &fileblob.Options{URLSigner: signer})
		if err != nil {
			test.Fatal(err)
		}
		files := New(map[string]*blob.Bucket{"reports": bucket}, map[string]string{"reports": "tenant"})
		defer func() { _ = files.Close() }()
		link, err := files.SignedURL(ctx, "reports", "day.csv", time.Minute)
		if err != nil || link != first {
			test.Fatalf("driver did not sign the same scoped GET: %v", err)
		}
	})
}
