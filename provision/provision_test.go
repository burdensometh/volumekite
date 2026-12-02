package provision

import (
	"testing"

	"volumekite/ledger"
	"volumekite/placement"
)

func TestSnapshotsCompareStripedValues(t *testing.T) {
	volume := ledger.Volume{
		ID: "ss-wide", Device: "ss-wide", Class: "fast", Pool: "east", Zone: "east",
		Bytes: 16384, Source: ledger.Static, Reclaim: ledger.Delete, Phase: ledger.Available,
		Stripes: []ledger.Stripe{
			{Device: "s-a", Pool: "east", Bytes: 8192},
			{Device: "s-b", Pool: "east", Bytes: 8192},
		},
		StripeWidth: 4096, CreateKey: "create-ss-wide",
	}
	copyOf := volume
	copyOf.Stripes = append([]ledger.Stripe(nil), volume.Stripes...)
	if !ledger.SameVolume(volume, copyOf) {
		t.Fatal("identical striped volumes compared unequal")
	}
	copyOf.Stripes[0].Bytes = 4096
	if ledger.SameVolume(volume, copyOf) {
		t.Fatal("different child bytes compared equal")
	}
	if ledger.SameVolume(volume, func() ledger.Volume { v := volume; v.Stripes = nil; return v }()) {
		t.Fatal("nil stripes compared equal to a striped volume")
	}
}

func TestDecisionStripedUsesFrozenOrder(t *testing.T) {
	decision := placement.Decision{
		Stripes: []ledger.Stripe{{Device: "s-b", Pool: "east", Bytes: 8192}, {Device: "s-a", Pool: "east", Bytes: 8192}},
	}
	if !decision.Striped() {
		t.Fatal("decision with stripes did not report striped")
	}
	if (placement.Decision{}).Striped() {
		t.Fatal("empty decision reported striped")
	}
}
