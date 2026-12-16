package blobfiles

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"gocloud.dev/blob"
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
