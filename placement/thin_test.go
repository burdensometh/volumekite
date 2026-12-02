package placement

import (
	"testing"

	"volumekite/ledger"
)

func TestThinPlacementOversubscribesLogicallyNotPhysically(t *testing.T) {
	s := ledger.NewState()
	class := ledger.StorageClass{Name: "thin", Mode: ledger.Immediate, Provision: true, Thin: true}
	s.Pools["p1"] = ledger.Pool{Name: "p1", Zone: "east", Bytes: ledger.BlockSize}
	s.Classes["thin"] = class
	// A claim 8x the pool's physical size is still placeable because the
	// pool retains at least one free block.
	req := Request{Class: class, Bytes: 8 * ledger.BlockSize}
	decision, err := (Planner{}).Choose(s, req)
	if err != nil {
		t.Fatal(err)
	}
	if decision.Pool != "p1" {
		t.Fatalf("thin claim rejected despite free block: %+v", decision)
	}
	// Consume the last physical block: further thin placement must report
	// no capacity rather than inventing pool bytes.
	s.Volumes["d-1"] = ledger.Volume{
		ID: "d-1", Pool: "p1", Zone: "east", Bytes: ledger.BlockSize,
		Source: ledger.Dynamic, Phase: ledger.Allocated, Thin: true,
		AllocatedBytes: ledger.BlockSize, Class: "thin", Reclaim: ledger.Delete,
		Device: "d-1", CreateKey: "create-d-1",
	}
	decision, err = (Planner{}).Choose(s, req)
	if err != nil {
		t.Fatal(err)
	}
	if decision.Reason != NoCapacity || decision.Pool != "" {
		t.Fatalf("expected physical exhaustion, got %+v", decision)
	}
	// Thick claims still require the full logical size up front.
	thick := ledger.StorageClass{Name: "thick", Mode: ledger.Immediate, Provision: true}
	s.Classes["thick"] = thick
	s.Pools["p2"] = ledger.Pool{Name: "p2", Zone: "east", Bytes: ledger.BlockSize}
	thickReq := Request{Class: thick, Bytes: 2 * ledger.BlockSize}
	decision, err = (Planner{}).Choose(s, thickReq)
	if err != nil {
		t.Fatal(err)
	}
	if decision.Reason != NoCapacity {
		t.Fatalf("thick claim bypassed physical gating: %+v", decision)
	}
}

func TestStaticThinMatchingRequiresSameProvisioningMode(t *testing.T) {
	s := ledger.NewState()
	thinClass := ledger.StorageClass{Name: "thin", Mode: ledger.Immediate, Provision: true, Thin: true}
	s.Classes["thin"] = thinClass
	s.Pools["p1"] = ledger.Pool{Name: "p1", Zone: "east", Bytes: 64 * ledger.BlockSize}
	// A thick static volume must never satisfy a thin class claim.
	s.Volumes["s-thick"] = ledger.Volume{
		ID: "s-thick", Class: "thin", Pool: "p1", Zone: "east", Bytes: 4 * ledger.BlockSize,
		Source: ledger.Static, Phase: ledger.Available, Reclaim: ledger.Delete,
		Device: "s-thick", CreateKey: "create-s-thick",
	}
	decision, err := (Planner{}).Choose(s, Request{Class: thinClass, Bytes: ledger.BlockSize})
	if err != nil {
		t.Fatal(err)
	}
	if decision.Volume != "" {
		t.Fatalf("thick static volume matched a thin claim: %+v", decision)
	}
	s.Volumes["s-thin"] = ledger.Volume{
		ID: "s-thin", Class: "thin", Pool: "p1", Zone: "east", Bytes: 4 * ledger.BlockSize,
		Source: ledger.Static, Phase: ledger.Available, Reclaim: ledger.Delete, Thin: true,
		Device: "s-thin", CreateKey: "create-s-thin",
	}
	decision, err = (Planner{}).Choose(s, Request{Class: thinClass, Bytes: ledger.BlockSize})
	if err != nil {
		t.Fatal(err)
	}
	if decision.Volume != "s-thin" {
		t.Fatalf("thin static volume not selected: %+v", decision)
	}
}
