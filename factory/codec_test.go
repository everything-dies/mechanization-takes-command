package factory

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"math"
	"mime/multipart"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"testing/iotest"
)

func TestDecodeTableReadsPlainAndCompressedCSVWithinLimits(test *testing.T) {
	plain := []byte("zone,variant\na,control\nb,new\n")
	var compressed bytes.Buffer
	writer := gzip.NewWriter(&compressed)
	if _, err := writer.Write(plain); err != nil {
		test.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		test.Fatal(err)
	}
	plainRows, err := DecodeTable(bytes.NewReader(plain), int64(len(plain)), 4)
	if err != nil {
		test.Fatal(err)
	}
	gzipRows, err := DecodeTable(bytes.NewReader(compressed.Bytes()), int64(len(plain)), 4)
	if err != nil {
		test.Fatal(err)
	}
	if !reflect.DeepEqual(plainRows, gzipRows) {
		test.Fatalf("plain rows %v differ from gzip rows %v", plainRows, gzipRows)
	}
	if _, err := DecodeTable(bytes.NewReader(compressed.Bytes()), int64(len(plain)-1), 4); err == nil {
		test.Fatal("oversized decompressed CSV passed")
	}
	if _, err := DecodeTable(bytes.NewReader(plain), int64(len(plain)), 2); err == nil {
		test.Fatal("CSV above the row limit passed")
	}
}

func TestDecodeTablePreservesReadErrors(test *testing.T) {
	const csv = "facility,hour,occupied\n"
	const maxRows = 10
	readError := errors.New("interrupted object read")
	for _, prefix := range []string{"", csv} {
		reader := io.MultiReader(strings.NewReader(prefix), iotest.ErrReader(readError))
		if _, err := DecodeTable(reader, math.MaxInt64, maxRows); !errors.Is(err, readError) {
			test.Fatalf("decoder returned %v, want %v after %q", err, readError, prefix)
		}
	}
}

func TestUploadBoundsMIMEAndMultipartMultiplicity(test *testing.T) {
	request := httptest.NewRequestWithContext(context.Background(), "POST", "/", strings.NewReader("{}{}"))
	request.Header.Set("Content-Type", "application/json")
	_, err := DecodeLimit(request, &struct{}{}, 2)
	var status Status
	if !errors.As(err, &status) || status.Code != 413 {
		test.Fatalf("oversized JSON status = %v, want 413", err)
	}

	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	for range 2 {
		part, createError := writer.CreateFormFile("file", "zones.json")
		if createError != nil {
			test.Fatal(createError)
		}
		if _, writeError := part.Write([]byte("{}")); writeError != nil {
			test.Fatal(writeError)
		}
	}
	if closeError := writer.Close(); closeError != nil {
		test.Fatal(closeError)
	}
	request = httptest.NewRequestWithContext(context.Background(), "POST", "/", &body)
	request.Header.Set("Content-Type", writer.FormDataContentType())
	file, err := upload(httptest.NewRecorder(), request, Request{Format: "multipart", FileField: "file", MaxBytes: 1024})
	if err == nil || file.Data != nil {
		test.Fatal("duplicate multipart file field passed")
	}

	request = httptest.NewRequestWithContext(context.Background(), "POST", "/", strings.NewReader("{}"))
	request.Header.Set("Content-Type", "text/plain")
	_, err = upload(httptest.NewRecorder(), request, Request{Format: "raw", MaxBytes: 1, Accept: []string{"text/plain"}})
	if !errors.As(err, &status) || status.Code != 413 {
		test.Fatalf("oversized raw upload status = %v, want 413", err)
	}
	request = httptest.NewRequestWithContext(context.Background(), "POST", "/", strings.NewReader("{}"))
	request.Header.Set("Content-Type", "text/plain")
	_, err = upload(httptest.NewRecorder(), request, Request{Format: "raw", MaxBytes: 2, Accept: []string{"text/csv"}})
	if !errors.As(err, &status) || status.Code != 415 {
		test.Fatalf("disallowed MIME status = %v, want 415", err)
	}
}
