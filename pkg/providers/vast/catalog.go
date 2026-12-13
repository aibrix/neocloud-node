package vast

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/aibrix/neocloud-node/pkg/core"
	burstresource "github.com/aibrix/neocloud-node/pkg/resource"
)

func (c *Client) Provider() string {
	return providerName
}

func (c *Client) ListOffers(ctx context.Context, intent burstresource.Intent) ([]burstresource.Offer, error) {
	markets := []string{core.MarketTypeOnDemand, core.MarketTypeSpot}
	switch intent.Market {
	case burstresource.MarketOnDemand:
		markets = []string{core.MarketTypeOnDemand}
	case burstresource.MarketSpot:
		markets = []string{core.MarketTypeSpot}
	}

	request := core.WorkloadRequest{
		GPUCount:   intent.GPUCount,
		GPUType:    intent.GPUType,
		GPUMemory:  intent.GPUMemory,
		MarketType: core.MarketTypeOnDemand,
		Provider:   providerName,
		ProviderHints: map[string]string{
			core.AnnotationVastDiskGB:   intent.ProviderHints[core.AnnotationVastDiskGB],
			core.AnnotationVastVerified: intent.ProviderHints[core.AnnotationVastVerified],
		},
	}
	if request.GPUCount <= 0 {
		request.GPUCount = 1
	}
	if intent.MaxHourlyPrice > 0 {
		request.MaxPrice = strconv.FormatFloat(intent.MaxHourlyPrice, 'f', -1, 64)
	}

	diskGB, err := c.diskGBForRequest(request)
	if err != nil {
		return nil, err
	}

	var all []burstresource.Offer
	var firstErr error
	for _, market := range markets {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		request.MarketType = market
		searchBody, normalizedMarket, _, err := c.createSearchBody(request, diskGB)
		if err != nil {
			return nil, err
		}
		offers, err := c.searchOffers(ctx, searchBody)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return nil, err
			}
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		for _, item := range offers {
			if item.identifier() == "" || strings.TrimSpace(item.GPUName) == "" || !item.NumGPUs.set || item.NumGPUs.value <= 0 {
				continue
			}
			providerHints := map[string]string{
				core.AnnotationVastOfferID: item.identifier(),
			}
			if machineID := item.MachineID.String(); machineID != "" {
				providerHints[core.AnnotationVastMachineID] = machineID
			}
			if item.Verified != nil {
				providerHints[core.AnnotationVastVerified] = strconv.FormatBool(*item.Verified)
			} else if verification := strings.TrimSpace(item.Verification); verification != "" {
				providerHints[core.AnnotationVastVerified] = strconv.FormatBool(strings.EqualFold(verification, "verified"))
			}
			providerHints[core.AnnotationVastDiskGB] = strconv.FormatFloat(diskGB, 'f', -1, 64)

			marketValue := burstresource.MarketOnDemand
			if normalizedMarket == core.MarketTypeSpot {
				marketValue = burstresource.MarketSpot
			}
			offer := burstresource.Offer{
				ID:            providerName + ":" + item.identifier() + ":" + normalizedMarket,
				Provider:      providerName,
				Location:      strings.TrimSpace(item.Geolocation),
				GPUType:       strings.TrimSpace(item.GPUName),
				GPUCount:      int(item.NumGPUs.value),
				Market:        marketValue,
				HourlyPrice:   offerPrice(item, normalizedMarket),
				Available:     true,
				ProviderHints: providerHints,
				Capabilities: map[burstresource.Capability]bool{
					burstresource.CapabilityPorts: true,
				},
			}
			if item.GPURAM.set && item.GPURAM.value > 0 {
				offer.GPUMemory = fmt.Sprintf("%gGi", item.GPURAM.value)
			}
			all = append(all, offer)
		}
	}
	if len(all) == 0 && firstErr != nil {
		return nil, firstErr
	}
	return all, nil
}
