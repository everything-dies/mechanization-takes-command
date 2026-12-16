package platform

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
)

// WarehouseClient calls the city parking data warehouse.
type WarehouseClient struct {
	baseURL string
	client  *http.Client
}

// Occupancy is the recorded parking occupancy for one facility.
type Occupancy struct {
	OccupiedSpaces int `json:"occupied_spaces"`
	Capacity       int `json:"capacity"`
}

// NewWarehouseClient creates a data warehouse client.
func NewWarehouseClient(serverURL string) (*WarehouseClient, error) {
	if _, err := url.ParseRequestURI(serverURL); err != nil {
		return nil, err
	}
	return &WarehouseClient{baseURL: strings.TrimRight(serverURL, "/"), client: http.DefaultClient}, nil
}

// GetOccupancy reads the recorded occupancy for a facility.
func (client *WarehouseClient) GetOccupancy(ctx context.Context, facilityID string) (result Occupancy, resultError error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, client.baseURL+"/occupancy/"+url.PathEscape(facilityID), nil)
	if err != nil {
		return Occupancy{}, err
	}
	response, err := client.client.Do(request)
	if err != nil {
		return Occupancy{}, err
	}
	defer func() { resultError = errors.Join(resultError, response.Body.Close()) }()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return Occupancy{}, fmt.Errorf("warehouse returned HTTP %d", response.StatusCode)
	}
	if err := json.NewDecoder(response.Body).Decode(&result); err != nil {
		return Occupancy{}, err
	}
	return result, nil
}
