package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestExportBloodClientDeterminismAndTypedEffects(t *testing.T) {
	const sampleSpec = `{
		"openapi": "3.1.0",
		"info": {"title": "sample-service"},
		"paths": {
			"/api/v1/listings/{listingId}/reservations": {
				"post": {
					"operationId": "hold-reservation",
					"parameters": [
						{"in": "path", "name": "listingId", "required": true, "schema": {"type": "string"}}
					],
					"requestBody": {
						"required": true,
						"content": {
							"application/json": {
								"schema": {
									"type": "object",
									"required": ["checkIn", "checkOut"],
									"properties": {
										"checkIn": {"type": "string"},
										"checkOut": {"type": "string"},
										"expectedVersion": {"type": "integer", "format": "int64"}
									}
								}
							}
						}
					},
					"responses": {
						"201": {
							"content": {
								"application/json": {
									"schema": {"$ref": "#/components/schemas/HoldOutput"}
								}
							}
						}
					}
				}
			},
			"/api/v1/catalog/suggest": {
				"get": {
					"operationId": "suggest-terms",
					"parameters": [
						{"in": "query", "name": "prefix", "required": false, "schema": {"type": "string"}},
						{"in": "query", "name": "limit", "required": false, "schema": {"type": "integer", "format": "int32"}}
					],
					"responses": {
						"200": {
							"content": {
								"application/json": {
									"schema": {"$ref": "#/components/schemas/SuggestOutput"}
								}
							}
						}
					}
				}
			}
		},
		"components": {
			"schemas": {
				"HoldOutput": {
					"type": "object",
					"required": ["reservationId", "version"],
					"properties": {
						"reservationId": {"type": "string"},
						"version": {"type": "integer", "format": "int64"}
					}
				},
				"CounterOnly": {
					"type": "object",
					"required": ["count"],
					"properties": {
						"count": {"type": "integer", "format": "int64"}
					}
				},
				"SuggestOutput": {
					"type": "object",
					"properties": {
						"terms": {"type": "array", "items": {"type": "string"}}
					}
				}
			}
		}
	}`

	out1, err := generateBloodClientFromOpenAPI([]byte(sampleSpec), "sample_client")
	if err != nil {
		t.Fatal(err)
	}
	out2, err := generateBloodClientFromOpenAPI([]byte(sampleSpec), "sample_client")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(out1, out2) {
		t.Fatal("export blood output is non-deterministic")
	}

	s := string(out1)
	for _, want := range []string{
		"namespace sample_client",
		"@derive(Copy, std.Json)\npub struct CounterOnly {",
		"@derive(std.Json)\npub struct HoldOutput {",
		`@std.Json(rename: "reservationId") pub reservation_id: str,`,
		`@std.Json(rename: "expectedVersion", omit_empty: true) pub expected_version: Option<i64> = .None,`,
		"pub fn hold_reservation(listing_id: str, body: HoldReservationBody, options: http.RequestOptions = http.RequestOptions {}) -> HoldOutput needs { http.Client } fails { http.ClientError }",
		"pub fn suggest_terms(limit: Option<i32> = .None, prefix: Option<str> = .None, options: http.RequestOptions = http.RequestOptions {}) -> SuggestOutput needs { http.Client } fails { http.ClientError }",
	} {
		if !strings.Contains(s, want) {
			t.Fatalf("expected generated Blood client to contain:\n%s\n\ngot:\n%s", want, s)
		}
	}
}
