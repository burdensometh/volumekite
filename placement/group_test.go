package placement

import (
	"errors"
	"testing"

	"volumekite/ledger"
)

func TestGroupPlacementRequiresOnePoolForTotal(t *testing.T) {
	s := ledger.NewState()
	class := ledger.StorageClass{Name: "fast", Mode: ledger.Immediate, Provision: true, Zones: []string{"east", "west"}}
	for _, p := range []ledger.Pool{
		{Name: "east-a", Zone: "east", Bytes: 100},
		{Name: "east-b", Zone: "east", Bytes: 60},
		{Name: "west-a", Zone: "west", Bytes: 100},
	} {
		s.Pools[p.Name] = p
	}
	// Existing volumes leave east-a with 50 free and east-b with 40 free, so
	// neither single pool can satisfy an 80-byte group even though the zone's
	// aggregate free capacity is ample.
	s.Volumes["d-1"] = ledger.Volume{ID: "d-1", Device: "d-1", Pool: "east-a", Zone: "east", Bytes: 50, Phase: ledger.Allocated, Source: ledger.Dynamic}
	s.Volumes["d-2"] = ledger.Volume{ID: "d-2", Device: "d-2", Pool: "east-b", Zone: "east", Bytes: 20, Phase: ledger.Allocated, Source: ledger.Dynamic}

	decision, err := (Planner{}).ChooseGroup(s, GroupRequest{Group: "g", Class: class, Total: 80, Zone: "east"})
	if err != nil || decision.Reason != NoCapacity || decision.Pool != "" {
		t.Fatalf("%+v %v", decision, err)
	}

	// A group that fits the largest free pool is admitted to that pool and
	// stays inside the requested zone.
	decision, err = (Planner{}).ChooseGroup(s, GroupRequest{Group: "g", Class: class, Total: 50, Zone: "east"})
	if err != nil || decision.Pool != "east-a" || decision.Zone != "east" {
		t.Fatalf("%+v %v", decision, err)
	}

	// Without a pinned zone the group may use any allowed zone.
	decision, err = (Planner{}).ChooseGroup(s, GroupRequest{Group: "g", Class: class, Total: 90})
	if err != nil || decision.Pool != "west-a" {
		t.Fatalf("%+v %v", decision, err)
	}

	// A non-provisioning class is rejected outright.
	disabled := class
	disabled.Provision = false
	if _, err := (Planner{}).ChooseGroup(s, GroupRequest{Group: "g", Class: disabled, Total: 10}); !errors.Is(err, ledger.ErrInvalid) {
		t.Fatal(err)
	}

	// A zone outside the class topology is a conflict, not a capacity wait.
	if _, err := (Planner{}).ChooseGroup(s, GroupRequest{Group: "g", Class: class, Total: 10, Zone: "north"}); !errors.Is(err, ledger.ErrConflict) {
		t.Fatal(err)
	}
}

func TestGroupZoneResolution(t *testing.T) {
	class := ledger.StorageClass{Name: "fast", Zones: []string{"east", "west"}}
	if zone, err := GroupZone(class, "east"); err != nil || zone != "east" {
		t.Fatal(zone, err)
	}
	if _, err := GroupZone(class, "north"); !errors.Is(err, ledger.ErrConflict) {
		t.Fatal(err)
	}
	// No consumer and multiple class zones: the shared zone is ambiguous.
	if _, err := GroupZone(class, ""); !errors.Is(err, ledger.ErrConflict) {
		t.Fatal(err)
	}
	single := ledger.StorageClass{Name: "fast", Zones: []string{"east"}}
	if zone, err := GroupZone(single, ""); err != nil || zone != "east" {
		t.Fatal(zone, err)
	}
	any := ledger.StorageClass{Name: "fast"}
	if zone, err := GroupZone(any, "east"); err != nil || zone != "east" {
		t.Fatal(zone, err)
	}
}
