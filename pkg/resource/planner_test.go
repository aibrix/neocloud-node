package resource

import (
	"math"
	"testing"
	"time"

	"github.com/aibrix/neocloud-node/pkg/core"
)

func TestPlannerChoosesRiskAdjustedSpotOffer(t *testing.T) {
	t.Parallel()

	planner := Planner{}
	decision, err := planner.Plan(Intent{
		GPUCount:       1,
		GPUType:        "H100",
		GPUMemory:      "80GB",
		Market:         MarketEither,
		Recoverable:    true,
		MaxHourlyPrice: 5.0,
	}, []Offer{
		{
			ID:                  "cheap-risky",
			Provider:            "runpod",
			Location:            "US-TX-3",
			GPUType:             "H100",
			GPUMemory:           "80GB",
			GPUCount:            1,
			Market:              MarketSpot,
			HourlyPrice:         1.5,
			Available:           true,
			InterruptionPenalty: 2.0,
		},
		{
			ID:                  "balanced",
			Provider:            "lambda",
			Location:            "us-west-1",
			GPUType:             "H100",
			GPUMemory:           "80GB",
			GPUCount:            1,
			Market:              MarketSpot,
			HourlyPrice:         2.2,
			Available:           true,
			InterruptionPenalty: 0.3,
		},
	}, Policy{})
	if err != nil {
		t.Fatalf("Plan returned error: %v", err)
	}
	if decision.Selected.ID != "balanced" {
		t.Fatalf("selected = %s, want balanced", decision.Selected.ID)
	}
	if math.Abs(decision.RiskAdjustedHourlyCost-2.5) > 0.000001 {
		t.Fatalf("risk-adjusted cost = %.2f, want 2.50", decision.RiskAdjustedHourlyCost)
	}
	if len(decision.Fallback) != 1 || decision.Fallback[0].ID != "cheap-risky" {
		t.Fatalf("fallback = %#v, want cheap-risky", decision.Fallback)
	}
}

func TestPlannerAmortizesMigrationCost(t *testing.T) {
	t.Parallel()

	planner := Planner{}
	decision, err := planner.Plan(Intent{
		GPUCount:     1,
		GPUType:      "H100",
		Market:       MarketSpot,
		Recoverable:  true,
		RemainingRun: 10 * time.Hour,
	}, []Offer{
		{
			ID:            "cheap-far",
			Provider:      "runpod",
			Location:      "asia-south2",
			GPUType:       "H100",
			GPUCount:      1,
			Market:        MarketSpot,
			HourlyPrice:   1.0,
			Available:     true,
			MigrationCost: 30,
		},
		{
			ID:          "local",
			Provider:    "runpod",
			Location:    "us-west1",
			GPUType:     "H100",
			GPUCount:    1,
			Market:      MarketSpot,
			HourlyPrice: 2.0,
			Available:   true,
		},
	}, Policy{})
	if err != nil {
		t.Fatalf("Plan returned error: %v", err)
	}
	if decision.Selected.ID != "local" {
		t.Fatalf("selected = %s, want local", decision.Selected.ID)
	}
	if math.Abs(decision.RiskAdjustedHourlyCost-2.0) > 0.000001 {
		t.Fatalf("risk-adjusted cost = %.2f, want 2.00", decision.RiskAdjustedHourlyCost)
	}
}

func TestPlannerRejectsUnsupportedAndBlockedOffers(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 6, 6, 12, 0, 0, 0, time.UTC)
	planner := Planner{Now: func() time.Time { return now }}
	_, err := planner.Plan(Intent{
		GPUCount:    1,
		GPUType:     "A100",
		Market:      MarketSpot,
		Recoverable: true,
		Capabilities: []Capability{
			CapabilityPorts,
			CapabilityRegistryAuth,
		},
	}, []Offer{
		{
			ID:           "missing-registry",
			Provider:     "runpod",
			GPUType:      "A100",
			GPUCount:     1,
			Market:       MarketSpot,
			HourlyPrice:  1,
			Available:    true,
			Capabilities: map[Capability]bool{CapabilityPorts: true},
		},
		{
			ID:           "blocked",
			Provider:     "lambda",
			GPUType:      "A100",
			GPUCount:     1,
			Market:       MarketSpot,
			HourlyPrice:  2,
			Available:    true,
			Capabilities: map[Capability]bool{CapabilityPorts: true, CapabilityRegistryAuth: true},
		},
	}, Policy{
		BlockedOffers: []BlockedOffer{
			{OfferID: "blocked", Class: core.ErrorClassCapacity, Until: now.Add(time.Minute)},
		},
	})
	if err == nil {
		t.Fatal("Plan returned nil error, want unavailable")
	}
	unavailable, ok := err.(*UnavailableError)
	if !ok {
		t.Fatalf("Plan error = %T %[1]v, want UnavailableError", err)
	}
	if len(unavailable.Rejected) != 2 {
		t.Fatalf("rejected = %#v, want two rejected offers", unavailable.Rejected)
	}
	assertRejected(t, unavailable.Rejected, "missing-registry", ReasonUnsupportedCapability)
	assertRejected(t, unavailable.Rejected, "blocked", ReasonRecentlyBlocked)
}

func TestPlannerRequiresRecoverableWorkloadForSpot(t *testing.T) {
	t.Parallel()

	planner := Planner{}
	_, err := planner.Plan(Intent{
		GPUCount: 1,
		GPUType:  "A100",
		Market:   MarketSpot,
	}, []Offer{
		{
			ID:          "spot",
			Provider:    "runpod",
			GPUType:     "A100",
			GPUCount:    1,
			Market:      MarketSpot,
			HourlyPrice: 1,
			Available:   true,
		},
	}, Policy{})
	if err == nil {
		t.Fatal("Plan returned nil error, want spot recovery rejection")
	}
	unavailable := err.(*UnavailableError)
	assertRejected(t, unavailable.Rejected, "spot", ReasonSpotRequiresRecovery)
}

func TestPlannerSwitchesToOnDemandWhenDeadlineIsTight(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 6, 6, 12, 0, 0, 0, time.UTC)
	planner := Planner{Now: func() time.Time { return now }}
	decision, err := planner.Plan(Intent{
		GPUCount:     1,
		GPUType:      "H100",
		Market:       MarketEither,
		Recoverable:  true,
		Deadline:     now.Add(2 * time.Hour),
		RemainingRun: 90 * time.Minute,
	}, []Offer{
		{
			ID:          "cheap-spot",
			Provider:    "lambda",
			GPUType:     "H100",
			GPUCount:    1,
			Market:      MarketSpot,
			HourlyPrice: 1,
			Available:   true,
			ColdStart:   10 * time.Minute,
		},
		{
			ID:          "od-safety-net",
			Provider:    "lambda",
			GPUType:     "H100",
			GPUCount:    1,
			Market:      MarketOnDemand,
			HourlyPrice: 4,
			Available:   true,
			ColdStart:   10 * time.Minute,
		},
	}, Policy{DeadlineFallbackBuffer: 30 * time.Minute})
	if err != nil {
		t.Fatalf("Plan returned error: %v", err)
	}
	if decision.Selected.ID != "od-safety-net" {
		t.Fatalf("selected = %s, want od-safety-net", decision.Selected.ID)
	}
	assertRejected(t, decision.Rejected, "cheap-spot", ReasonDeadlineRequiresOD)
}

func TestPlannerRejectsOfferThatCannotMeetDeadline(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 6, 6, 12, 0, 0, 0, time.UTC)
	planner := Planner{Now: func() time.Time { return now }}
	_, err := planner.Plan(Intent{
		GPUCount:     1,
		GPUType:      "H100",
		Market:       MarketOnDemand,
		Deadline:     now.Add(1 * time.Hour),
		RemainingRun: 70 * time.Minute,
	}, []Offer{
		{
			ID:          "too-late",
			Provider:    "lambda",
			GPUType:     "H100",
			GPUCount:    1,
			Market:      MarketOnDemand,
			HourlyPrice: 4,
			Available:   true,
			ColdStart:   5 * time.Minute,
		},
	}, Policy{})
	if err == nil {
		t.Fatal("Plan returned nil error, want unavailable")
	}
	unavailable := err.(*UnavailableError)
	assertRejected(t, unavailable.Rejected, "too-late", ReasonDeadlineCannotMeet)
}

func TestPlannerRejectsShortExpectedSpotLifetime(t *testing.T) {
	t.Parallel()

	planner := Planner{}
	_, err := planner.Plan(Intent{
		GPUCount:    1,
		GPUType:     "H100",
		Market:      MarketSpot,
		Recoverable: true,
	}, []Offer{
		{
			ID:               "volatile",
			Provider:         "runpod",
			GPUType:          "H100",
			GPUCount:         1,
			Market:           MarketSpot,
			HourlyPrice:      1,
			Available:        true,
			ColdStart:        10 * time.Minute,
			ExpectedLifetime: 10 * time.Minute,
		},
	}, Policy{})
	if err == nil {
		t.Fatal("Plan returned nil error, want unavailable")
	}
	unavailable := err.(*UnavailableError)
	assertRejected(t, unavailable.Rejected, "volatile", ReasonSpotLifetimeTooShort)
}

func TestPlannerHonorsProviderOrderBeforeCost(t *testing.T) {
	t.Parallel()

	planner := Planner{}
	decision, err := planner.Plan(Intent{
		GPUCount: 1,
		GPUType:  "L40S",
		Market:   MarketOnDemand,
	}, []Offer{
		{ID: "cheap", Provider: "runpod", GPUType: "L40S", GPUCount: 1, Market: MarketOnDemand, HourlyPrice: 1.0, Available: true},
		{ID: "preferred", Provider: "lambda", GPUType: "L40S", GPUCount: 1, Market: MarketOnDemand, HourlyPrice: 2.0, Available: true},
	}, Policy{ProviderOrder: []string{"lambda", "runpod"}})
	if err != nil {
		t.Fatalf("Plan returned error: %v", err)
	}
	if decision.Selected.ID != "preferred" {
		t.Fatalf("selected = %s, want preferred", decision.Selected.ID)
	}
}

func TestUnavailableErrorSummarizesRejectionReasons(t *testing.T) {
	t.Parallel()

	t.Run("empty", func(t *testing.T) {
		err := &UnavailableError{}
		if got, want := err.Error(), "no resource offer available; rejected=0"; got != want {
			t.Fatalf("Error() = %q, want %q", got, want)
		}
	})

	t.Run("single reason with detail", func(t *testing.T) {
		err := &UnavailableError{
			Rejected: []RejectedOffer{
				{Reason: ReasonUnsupportedCapability, Message: "offer does not support required capability registry-auth"},
				{Reason: ReasonUnsupportedCapability, Message: "offer does not support required capability registry-auth"},
			},
		}
		want := "no resource offer available; rejected=2 (UnsupportedCapability=2: offer does not support required capability registry-auth)"
		if got := err.Error(); got != want {
			t.Fatalf("Error() = %q, want %q", got, want)
		}
	})

	t.Run("two reasons with details sorted deterministically", func(t *testing.T) {
		err := &UnavailableError{
			Rejected: []RejectedOffer{
				{Reason: ReasonUnsupportedCapability, Message: "offer does not support required capability registry-auth"},
				{Reason: ReasonRecentlyBlocked, Message: "offer is temporarily blocked by a recent provider failure"},
			},
		}
		want := "no resource offer available; rejected=2 (RecentlyBlocked=1: offer is temporarily blocked by a recent provider failure; UnsupportedCapability=1: offer does not support required capability registry-auth)"
		if got := err.Error(); got != want {
			t.Fatalf("Error() = %q, want %q", got, want)
		}
	})

	t.Run("more than three reasons capped with overflow count", func(t *testing.T) {
		err := &UnavailableError{
			Rejected: []RejectedOffer{
				{Reason: ReasonGPUTypeMismatch, Message: "mismatch"},
				{Reason: ReasonGPUTypeMismatch, Message: "mismatch"},
				{Reason: ReasonPriceExceeded, Message: "too expensive"},
				{Reason: ReasonMarketMismatch, Message: "wrong market"},
				{Reason: ReasonUnavailable, Message: "sold out"},
			},
		}
		want := "no resource offer available; rejected=5 (GPUTypeMismatch=2, MarketMismatch=1, PriceExceeded=1, +1 more)"
		if got := err.Error(); got != want {
			t.Fatalf("Error() = %q, want %q", got, want)
		}
	})
}

func TestPlannerSpotPreferredRanksSpotAheadOfOnDemandWithFallback(t *testing.T) {
	t.Parallel()

	planner := Planner{}
	offers := []Offer{
		{ID: "runpod-od", Provider: "runpod", GPUType: "A40", GPUCount: 1, Market: MarketOnDemand, HourlyPrice: 0.59, Available: true},
		{ID: "vast-spot", Provider: "vast", GPUType: "A40", GPUCount: 1, Market: MarketSpot, HourlyPrice: 0.45, Available: true},
		{ID: "vast-od", Provider: "vast", GPUType: "A40", GPUCount: 1, Market: MarketOnDemand, HourlyPrice: 0.65, Available: true},
	}

	decision, err := planner.Plan(Intent{
		GPUCount:    1,
		GPUType:     "A40",
		Market:      MarketSpotPreferred,
		Recoverable: true,
	}, offers, Policy{ProviderOrder: []string{"runpod", "vast"}})
	if err != nil {
		t.Fatalf("Plan() error = %v", err)
	}
	if decision.Selected.ID != "vast-spot" {
		t.Fatalf("selected = %q, want vast-spot", decision.Selected.ID)
	}
	if len(decision.Fallback) != 2 || decision.Fallback[0].ID != "runpod-od" || decision.Fallback[1].ID != "vast-od" {
		t.Fatalf("fallback = %#v, want [runpod-od, vast-od]", decision.Fallback)
	}
}

func TestPlannerSpotPreferredFallsBackToOnDemandWhenSpotIneligible(t *testing.T) {
	t.Parallel()

	planner := Planner{}
	offers := []Offer{
		{ID: "vast-spot-unavailable", Provider: "vast", GPUType: "A40", GPUCount: 1, Market: MarketSpot, HourlyPrice: 0.30, Available: false},
		{ID: "vast-spot-live", Provider: "vast", GPUType: "A40", GPUCount: 1, Market: MarketSpot, HourlyPrice: 0.45, Available: true},
		{ID: "runpod-od", Provider: "runpod", GPUType: "A40", GPUCount: 1, Market: MarketOnDemand, HourlyPrice: 0.59, Available: true},
	}

	// Non-recoverable workload rejects spot via safety gate and falls back to on-demand.
	decision, err := planner.Plan(Intent{
		GPUCount:    1,
		GPUType:     "A40",
		Market:      MarketSpotPreferred,
		Recoverable: false,
	}, offers, Policy{})
	if err != nil {
		t.Fatalf("Plan() error = %v", err)
	}
	if decision.Selected.ID != "runpod-od" {
		t.Fatalf("selected = %q, want runpod-od when workload is not recoverable", decision.Selected.ID)
	}
	assertRejected(t, decision.Rejected, "vast-spot-live", ReasonSpotRequiresRecovery)
}

func assertRejected(t *testing.T, rejected []RejectedOffer, offerID string, reason RejectionReason) {
	t.Helper()

	for _, item := range rejected {
		if item.Offer.ID == offerID {
			if item.Reason != reason {
				t.Fatalf("offer %s reason = %s, want %s", offerID, item.Reason, reason)
			}
			return
		}
	}
	t.Fatalf("offer %s not rejected; rejected=%#v", offerID, rejected)
}
