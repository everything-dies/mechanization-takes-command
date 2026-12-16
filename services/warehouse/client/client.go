// Package client adapts the warehouse service to the generated service handle.
package client

import (
	"context"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

// Client calls the data warehouse.
type Client struct{ client *platform.WarehouseClient }

// Occupancy is the recorded parking occupancy for one facility.
type Occupancy = platform.Occupancy

// NewClient creates a data warehouse client.
func NewClient(serverURL string) (*Client, error) {
	client, err := platform.NewWarehouseClient(serverURL)
	if err != nil {
		return nil, err
	}
	return &Client{client: client}, nil
}

// GetOccupancy reads the recorded occupancy for a facility.
func (client *Client) GetOccupancy(ctx context.Context, facilityID string) (Occupancy, error) {
	return client.client.GetOccupancy(ctx, facilityID)
}
