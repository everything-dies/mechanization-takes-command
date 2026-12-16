// Package client adapts the warehouse service to the generated service handle.
package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

// Client calls the data warehouse.
type Client struct{ client platform.HTTPClient }

// Occupancy is the recorded parking occupancy for one facility.
type Occupancy struct {
	OccupiedSpaces int `json:"occupied_spaces"`
	Capacity       int `json:"capacity"`
}

// NewClient creates a data warehouse client.
func NewClient(client platform.HTTPClient) (*Client, error) {
	return &Client{client: client}, nil
}

// GetOccupancy reads the recorded occupancy for a facility.
func (client *Client) GetOccupancy(ctx context.Context, facilityID string) (result Occupancy, resultError error) {
	status, body, err := client.client.Do(ctx, "GET", "occupancy", facilityID)
	if err != nil {
		return Occupancy{}, err
	}
	defer func() { resultError = errors.Join(resultError, body.Close()) }()
	if status < 200 || status >= 300 {
		return Occupancy{}, fmt.Errorf("warehouse returned HTTP %d", status)
	}
	if err := json.NewDecoder(body).Decode(&result); err != nil {
		return Occupancy{}, err
	}
	return result, nil
}
