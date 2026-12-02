package placement

import (
	"fmt"
	"testing"

	"volumekite/ledger"
)

func TestStaticAndDynamicPlacement(t *testing.T) {
	s := ledger.NewState()
	class := ledger.StorageClass{Name: "fast", Mode: ledger.WaitForConsumer, Provision: true}
	for _, p := range []ledger.Pool{
		{Name: "one", Zone: "east", Bytes: 64},
		{Name: "two", Zone: "west", Bytes: 64},
		{Name: "three", Zone: "east", Bytes: 64},
	} {
		s.Pools[p.Name] = p
	}
	request := Request{Class: class, Bytes: 8}
	waiting, err := (Planner{}).Choose(s, request)
	if err != nil || waiting.Reason != WaitingForConsumer {
		t.Fatalf("%+v %v", waiting, err)
	}
	request.Consumer = ledger.Node{Name: "first", Zone: "east"}
	picked, err := (Planner{}).Choose(s, request)
	if err != nil || picked.Pool != "one" {
		t.Fatalf("%+v %v", picked, err)
	}
	for _, v := range []ledger.Volume{
		{ID: "s-two", Pool: "one", Zone: "east", Bytes: 8},
		{ID: "s-one", Pool: "three", Zone: "east", Bytes: 8},
		{ID: "s-zero", Pool: "two", Zone: "west", Bytes: 8},
		{ID: "s-three", Pool: "one", Zone: "east", Bytes: 9},
	} {
		v.Class, v.Source, v.Phase = "fast", ledger.Static, ledger.Available
		s.Volumes[v.ID] = v
	}
	picked, err = (Planner{}).Choose(s, request)
	if err != nil || picked.Volume != "s-one" || picked.StaticExamined != 4 {
		t.Fatalf("%+v %v", picked, err)
	}
	request.Bytes = 100
	picked, err = (Planner{}).Choose(s, request)
	if err != nil || picked.Reason != NoCapacity {
		t.Fatalf("%+v %v", picked, err)
	}
	request.Class.Provision = false
	picked, err = (Planner{}).Choose(s, request)
	if err != nil || picked.Reason != NoMatchingStatic {
		t.Fatalf("%+v %v", picked, err)
	}
}

func BenchmarkStaticPlacement(b *testing.B) {
	state := ledger.NewState()
	for i := 0; i < 4096; i++ {
		id := fmt.Sprintf("s-%05d", i)
		zone := "west"
		if i%64 == 0 {
			zone = "east"
		}
		state.Volumes[id] = ledger.Volume{
			ID: id, Zone: zone, Class: "class", Source: ledger.Static, Phase: ledger.Available,
			Bytes: int64(8192 + i%17),
		}
	}
	request := Request{
		Class: ledger.StorageClass{Name: "class", Mode: ledger.WaitForConsumer}, Bytes: 8192,
		Consumer: ledger.Node{Name: "worker", Zone: "east"},
	}
	b.ReportAllocs()
	for b.Loop() {
		selected, err := (Planner{}).Choose(state, request)
		if err != nil || selected.Volume != "s-00000" {
			b.Fatal(selected, err)
		}
		b.ReportMetric(float64(selected.StaticExamined), "candidates/op")
	}
}

func BenchmarkCapacityView(b *testing.B) {
	state := ledger.NewState()
	for zone := 0; zone < 8; zone++ {
		name := fmt.Sprintf("zone-%d", zone)
		for j := 0; j < 16; j++ {
			id := fmt.Sprintf("pool-%d-%d", zone, j)
			state.Pools[id] = ledger.Pool{Name: id, Zone: name, Bytes: 1 << 30}
			for k := 0; k < 16; k++ {
				key := fmt.Sprintf("%s-%d", id, k)
				state.Volumes[key] = ledger.Volume{Pool: id, Bytes: 4096, Phase: ledger.Allocated}
				state.Reservations[key] = ledger.Reservation{Pool: id, Bytes: 8192}
			}
		}
	}
	b.ReportAllocs()
	for b.Loop() {
		result, err := Capacity(state, "zone-5")
		if err != nil || len(result) != 16 ||
			result[0].Used != 16*4096 || result[0].Reserved != 16*8192 {
			b.Fatal(result, err)
		}
	}
}

func TestDynamicStripingAcrossPools(t *testing.T) {
	s := ledger.NewState()
	class := ledger.StorageClass{Name: "spread", Mode: ledger.Immediate, Provision: true}
	for _, p := range []ledger.Pool{
		{Name: "big", Zone: "east", Bytes: 65536},
		{Name: "small-a", Zone: "east", Bytes: 12288},
		{Name: "small-b", Zone: "east", Bytes: 12288},
	} {
		s.Pools[p.Name] = p
	}
	// A single pool fits, so no striping.
	picked, err := (Planner{}).Choose(s, Request{Serial: 1, Class: class, Bytes: 20000})
	if err != nil || picked.Striped() || picked.Pool != "big" {
		t.Fatalf("%+v %v", picked, err)
	}
	// Remove the big pool: the two small pools now stripe.
	delete(s.Pools, "big")
	picked, err = (Planner{}).Choose(s, Request{Serial: 2, Class: class, Bytes: 20000})
	if err != nil || !picked.Striped() || !picked.DynamicStripes || len(picked.Stripes) != 2 {
		t.Fatalf("%+v %v", picked, err)
	}
	for _, stripe := range picked.Stripes {
		if stripe.Bytes%picked.StripeWidth != 0 {
			t.Fatalf("unaligned child %+v", stripe)
		}
	}
	// The chosen child set must cover the logical request.
	geometry := ledger.StripeGeometry{Stripes: picked.Stripes, Width: picked.StripeWidth}
	if geometry.Bytes() < 20000 {
		t.Fatalf("striped set too small: %d", geometry.Bytes())
	}
	// A request too large for every pool combined still fails capacity.
	picked, err = (Planner{}).Choose(s, Request{Serial: 3, Class: class, Bytes: 40000})
	if err != nil || picked.Reason != NoCapacity {
		t.Fatalf("%+v %v", picked, err)
	}
}
