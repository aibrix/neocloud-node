package resource

import (
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/aibrix/neocloud-node/pkg/core"
)

type Market string

const (
	MarketOnDemand      Market = "on-demand"
	MarketSpot          Market = "spot"
	MarketEither        Market = "either"
	MarketSpotPreferred Market = "spot-preferred"
)

type Capability string

const (
	CapabilityPorts         Capability = "ports"
	CapabilityRegistryAuth  Capability = "registry-auth"
	CapabilityNetworkVolume Capability = "network-volume"
	CapabilityCloudInit     Capability = "cloud-init"
	CapabilityPublicIP      Capability = "public-ip"
)

// Only identity and location selectors use CSV membership semantics.
var placementHintKeys = [...]string{
	core.AnnotationRunPodCloudType,
	core.AnnotationRunPodDataCenterIDs,
	core.AnnotationLambdaInstanceType,
	core.AnnotationVastOfferID,
	core.AnnotationVastMachineID,
}

type Intent struct {
	ProviderHints  map[string]string
	GPUCount       int
	GPUType        string
	GPUMemory      string
	Market         Market
	Recoverable    bool
	MaxHourlyPrice float64
	Capabilities   []Capability
	Deadline       time.Time
	RemainingRun   time.Duration
}

type Offer struct {
	ID                  string
	Provider            string
	Location            string
	GPUType             string
	GPUMemory           string
	GPUCount            int
	Market              Market
	HourlyPrice         float64
	Available           bool
	Capabilities        map[Capability]bool
	ProviderHints       map[string]string
	MigrationCost       float64
	ColdStart           time.Duration
	ExpectedLifetime    time.Duration
	StartupPenalty      float64
	FailurePenalty      float64
	InterruptionPenalty float64
}

type Policy struct {
	ProviderOrder            []string
	LocationOrder            []string
	AllowSpotWithoutRecovery bool
	AllowSpotOnTightDeadline bool
	AllowShortSpotLifetime   bool
	DeadlineFallbackBuffer   time.Duration
	BlockedOffers            []BlockedOffer
}

type BlockedOffer struct {
	OfferID  string
	Provider string
	Location string
	GPUType  string
	Class    core.ErrorClass
	Until    time.Time
}

type Decision struct {
	Selected               Offer
	Fallback               []Offer
	Rejected               []RejectedOffer
	EstimatedHourlyCost    float64
	RiskAdjustedHourlyCost float64
}

type RejectedOffer struct {
	Offer   Offer
	Reason  RejectionReason
	Message string
	Class   core.ErrorClass
}

type RejectionReason string

const (
	ReasonProviderHintMismatch  RejectionReason = "ProviderHintMismatch"
	ReasonGPUTypeMismatch       RejectionReason = "GPUTypeMismatch"
	ReasonGPUMemoryMismatch     RejectionReason = "GPUMemoryMismatch"
	ReasonInsufficientGPUCount  RejectionReason = "InsufficientGPUCount"
	ReasonMarketMismatch        RejectionReason = "MarketMismatch"
	ReasonUnavailable           RejectionReason = "Unavailable"
	ReasonPriceExceeded         RejectionReason = "PriceExceeded"
	ReasonUnsupportedCapability RejectionReason = "UnsupportedCapability"
	ReasonRecentlyBlocked       RejectionReason = "RecentlyBlocked"
	ReasonSpotRequiresRecovery  RejectionReason = "SpotRequiresRecovery"
	ReasonDeadlineCannotMeet    RejectionReason = "DeadlineCannotMeet"
	ReasonDeadlineRequiresOD    RejectionReason = "DeadlineRequiresOnDemand"
	ReasonSpotLifetimeTooShort  RejectionReason = "SpotLifetimeTooShort"
)

type UnavailableError struct {
	Rejected []RejectedOffer
}

func (e *UnavailableError) Error() string {
	if len(e.Rejected) == 0 {
		return "no resource offer available; rejected=0"
	}
	type reasonSummary struct {
		reason  string
		count   int
		message string
	}
	byReason := make(map[string]*reasonSummary, len(e.Rejected))
	for _, rejected := range e.Rejected {
		reason := strings.TrimSpace(string(rejected.Reason))
		if reason == "" {
			reason = "Unknown"
		}
		summary, ok := byReason[reason]
		if !ok {
			summary = &reasonSummary{reason: reason}
			byReason[reason] = summary
		}
		summary.count++
		if summary.message == "" {
			summary.message = truncateRejectionMessage(strings.TrimSpace(rejected.Message), 120)
		}
	}
	summaries := make([]reasonSummary, 0, len(byReason))
	for _, summary := range byReason {
		summaries = append(summaries, *summary)
	}
	sort.Slice(summaries, func(i, j int) bool {
		if summaries[i].count != summaries[j].count {
			return summaries[i].count > summaries[j].count
		}
		return summaries[i].reason < summaries[j].reason
	})

	const maxReasons = 3
	limit := len(summaries)
	if limit > maxReasons {
		limit = maxReasons
	}
	parts := make([]string, 0, limit+1)
	includeMessage := len(summaries) <= 2
	for _, summary := range summaries[:limit] {
		if includeMessage && summary.message != "" {
			parts = append(parts, fmt.Sprintf("%s=%d: %s", summary.reason, summary.count, summary.message))
		} else {
			parts = append(parts, fmt.Sprintf("%s=%d", summary.reason, summary.count))
		}
	}
	if len(summaries) > maxReasons {
		parts = append(parts, fmt.Sprintf("+%d more", len(summaries)-maxReasons))
	}
	sep := ", "
	if includeMessage {
		sep = "; "
	}
	return fmt.Sprintf("no resource offer available; rejected=%d (%s)", len(e.Rejected), strings.Join(parts, sep))
}

func truncateRejectionMessage(message string, maxRunes int) string {
	if maxRunes <= 3 {
		return message
	}
	runes := []rune(message)
	if len(runes) <= maxRunes {
		return message
	}
	return string(runes[:maxRunes-3]) + "..."
}

type Planner struct {
	Now func() time.Time
}

func (p Planner) Plan(intent Intent, offers []Offer, policy Policy) (Decision, error) {
	now := p.now()
	matches := make([]Offer, 0, len(offers))
	rejected := make([]RejectedOffer, 0)

	for _, offer := range offers {
		if rejection, ok := rejectOffer(intent, offer, policy, now); ok {
			rejected = append(rejected, rejection)
			continue
		}
		matches = append(matches, offer)
	}

	if len(matches) == 0 {
		return Decision{}, &UnavailableError{Rejected: rejected}
	}

	sort.SliceStable(matches, func(i, j int) bool {
		left := matches[i]
		right := matches[j]
		if intent.Market == MarketSpotPreferred {
			if marketPreferenceRank(left.Market) != marketPreferenceRank(right.Market) {
				return marketPreferenceRank(left.Market) < marketPreferenceRank(right.Market)
			}
		}
		if providerRank(left.Provider, policy.ProviderOrder) != providerRank(right.Provider, policy.ProviderOrder) {
			return providerRank(left.Provider, policy.ProviderOrder) < providerRank(right.Provider, policy.ProviderOrder)
		}
		if locationRank(left.Location, policy.LocationOrder) != locationRank(right.Location, policy.LocationOrder) {
			return locationRank(left.Location, policy.LocationOrder) < locationRank(right.Location, policy.LocationOrder)
		}
		return riskAdjustedCost(left, intent) < riskAdjustedCost(right, intent)
	})

	selected := matches[0]
	return Decision{
		Selected:               selected,
		Fallback:               append([]Offer(nil), matches[1:]...),
		Rejected:               rejected,
		EstimatedHourlyCost:    selected.HourlyPrice,
		RiskAdjustedHourlyCost: riskAdjustedCost(selected, intent),
	}, nil
}

func (p Planner) now() time.Time {
	if p.Now != nil {
		return p.Now()
	}
	return time.Now().UTC()
}

func rejectOffer(intent Intent, offer Offer, policy Policy, now time.Time) (RejectedOffer, bool) {
	if blocked, ok := blockedOffer(offer, policy.BlockedOffers, now); ok {
		return RejectedOffer{
			Offer:   offer,
			Reason:  ReasonRecentlyBlocked,
			Message: "offer is temporarily blocked by a recent provider failure",
			Class:   blocked.Class,
		}, true
	}
	for _, key := range placementHintKeys {
		value, present := offer.ProviderHints[key]
		if !present {
			continue
		}
		allowed := strings.TrimSpace(intent.ProviderHints[key])
		if allowed == "" {
			continue
		}
		matches := false
		for _, candidate := range strings.Split(allowed, ",") {
			if strings.EqualFold(strings.TrimSpace(candidate), strings.TrimSpace(value)) {
				matches = true
				break
			}
		}
		if !matches {
			return RejectedOffer{Offer: offer, Reason: ReasonProviderHintMismatch, Message: fmt.Sprintf("provider hint %s: offer value %q is not in requested values %q", key, value, allowed)}, true
		}
	}
	if strings.TrimSpace(intent.GPUType) != "" && offer.GPUType != intent.GPUType {
		return RejectedOffer{Offer: offer, Reason: ReasonGPUTypeMismatch, Message: "offer GPU type does not match request"}, true
	}
	if strings.TrimSpace(intent.GPUMemory) != "" && strings.TrimSpace(offer.GPUMemory) != "" && normalizeMemory(offer.GPUMemory) < normalizeMemory(intent.GPUMemory) {
		return RejectedOffer{Offer: offer, Reason: ReasonGPUMemoryMismatch, Message: "offer GPU memory is lower than request"}, true
	}
	if intent.GPUCount > 0 && offer.GPUCount < intent.GPUCount {
		return RejectedOffer{Offer: offer, Reason: ReasonInsufficientGPUCount, Message: "offer does not have enough GPUs"}, true
	}
	if !marketMatches(intent.Market, offer.Market) {
		return RejectedOffer{Offer: offer, Reason: ReasonMarketMismatch, Message: "offer market does not match request"}, true
	}
	if offer.Market == MarketSpot && !intent.Recoverable && !policy.AllowSpotWithoutRecovery {
		return RejectedOffer{Offer: offer, Reason: ReasonSpotRequiresRecovery, Message: "spot requires recoverable or checkpointed workload"}, true
	}
	if !offer.Available {
		return RejectedOffer{Offer: offer, Reason: ReasonUnavailable, Message: "offer is not currently available", Class: core.ErrorClassCapacity}, true
	}
	if intent.MaxHourlyPrice > 0 && offer.HourlyPrice > intent.MaxHourlyPrice {
		return RejectedOffer{Offer: offer, Reason: ReasonPriceExceeded, Message: "offer price exceeds request max price"}, true
	}
	for _, capability := range intent.Capabilities {
		if !offer.Capabilities[capability] {
			return RejectedOffer{
				Offer:   offer,
				Reason:  ReasonUnsupportedCapability,
				Message: fmt.Sprintf("offer does not support required capability %s", capability),
			}, true
		}
	}
	if deadlineCannotMeet(intent, offer, now) {
		return RejectedOffer{
			Offer:   offer,
			Reason:  ReasonDeadlineCannotMeet,
			Message: "offer cannot finish the remaining runtime before the deadline",
		}, true
	}
	if offer.Market == MarketSpot && deadlineRequiresOnDemand(intent, offer, policy, now) {
		return RejectedOffer{
			Offer:   offer,
			Reason:  ReasonDeadlineRequiresOD,
			Message: "deadline slack is below fallback buffer, so spot is not admitted",
		}, true
	}
	if offer.Market == MarketSpot && !policy.AllowShortSpotLifetime && spotLifetimeTooShort(offer) {
		return RejectedOffer{
			Offer:   offer,
			Reason:  ReasonSpotLifetimeTooShort,
			Message: "expected spot lifetime does not amortize cold start",
		}, true
	}
	return RejectedOffer{}, false
}

func blockedOffer(offer Offer, blocked []BlockedOffer, now time.Time) (BlockedOffer, bool) {
	for _, item := range blocked {
		if !item.Until.IsZero() && !now.Before(item.Until) {
			continue
		}
		if item.OfferID != "" && item.OfferID == offer.ID {
			return item, true
		}
		if item.Provider != "" && item.Provider != offer.Provider {
			continue
		}
		if item.Location != "" && item.Location != offer.Location {
			continue
		}
		if item.GPUType != "" && item.GPUType != offer.GPUType {
			continue
		}
		if item.OfferID == "" && (item.Provider != "" || item.Location != "" || item.GPUType != "") {
			return item, true
		}
	}
	return BlockedOffer{}, false
}

func marketMatches(intent Market, offer Market) bool {
	if intent == "" || intent == MarketEither || intent == MarketSpotPreferred {
		return true
	}
	return intent == offer
}

func marketPreferenceRank(market Market) int {
	if market == MarketSpot {
		return 0
	}
	return 1
}

func riskAdjustedCost(offer Offer, intent Intent) float64 {
	return offer.HourlyPrice +
		offer.StartupPenalty +
		offer.FailurePenalty +
		offer.InterruptionPenalty +
		amortizedMigrationCost(offer, intent)
}

func amortizedMigrationCost(offer Offer, intent Intent) float64 {
	if offer.MigrationCost <= 0 || intent.RemainingRun <= 0 {
		return 0
	}
	return offer.MigrationCost / intent.RemainingRun.Hours()
}

func deadlineCannotMeet(intent Intent, offer Offer, now time.Time) bool {
	if intent.Deadline.IsZero() || intent.RemainingRun <= 0 {
		return false
	}
	return now.Add(offer.ColdStart).Add(intent.RemainingRun).After(intent.Deadline)
}

func deadlineRequiresOnDemand(intent Intent, offer Offer, policy Policy, now time.Time) bool {
	if policy.AllowSpotOnTightDeadline || intent.Deadline.IsZero() || intent.RemainingRun <= 0 {
		return false
	}
	slack := intent.Deadline.Sub(now) - intent.RemainingRun - offer.ColdStart
	return slack <= policy.DeadlineFallbackBuffer
}

func spotLifetimeTooShort(offer Offer) bool {
	return offer.ExpectedLifetime > 0 && offer.ColdStart > 0 && offer.ExpectedLifetime <= offer.ColdStart
}

func providerRank(provider string, order []string) int {
	for index, item := range order {
		if item == provider {
			return index
		}
	}
	return len(order)
}

func locationRank(location string, order []string) int {
	for index, item := range order {
		if item == location {
			return index
		}
	}
	return len(order)
}

func normalizeMemory(value string) float64 {
	value = strings.TrimSpace(strings.ToLower(value))
	value = strings.TrimSuffix(value, "ib")
	value = strings.TrimSuffix(value, "b")
	multiplier := 1.0
	switch {
	case strings.HasSuffix(value, "g"):
		value = strings.TrimSuffix(value, "g")
	case strings.HasSuffix(value, "m"):
		value = strings.TrimSuffix(value, "m")
		multiplier = 1.0 / 1024.0
	default:
		multiplier = 1.0
	}
	parsed, err := strconv.ParseFloat(strings.TrimSpace(value), 64)
	if err != nil {
		return math.Inf(1)
	}
	return parsed * multiplier
}
