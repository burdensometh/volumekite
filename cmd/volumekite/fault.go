package main

import (
	"fmt"
	"io"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"

	"volumekite/ledger"
)

var driverOperations = []string{
	"create", "attach", "detach", "delete", "read", "write",
	"snapshot.create", "snapshot.delete", "snapshot.attach", "snapshot.detach",
}

var transactions = []string{
	"node.create", "pool.create", "class.create", "static.reserve", "static.publish",
	"claim.submit", "claim.consumer", "claim.wait", "reservation.create",
	"binding.static", "binding.dynamic", "attach.begin", "detach.begin", "attach.publish",
	"reclaim.begin", "reclaim.publish",
	"snapshot.publish", "snapshot.delete",
	"snapshot.attach.begin", "snapshot.attach.publish", "snapshot.detach",
}

type faultSpec struct {
	point      string
	occurrence uint64
	action     string
}

type faultPlan struct {
	mu         sync.Mutex
	diagnostic io.Writer
	faults     []faultSpec
	counts     map[string]uint64
}

func (f *faultPlan) String() string {
	values := make([]string, 0, len(f.faults))
	for _, fault := range f.faults {
		values = append(values, fmt.Sprintf("%s:%d:%s", fault.point, fault.occurrence, fault.action))
	}
	return strings.Join(values, ",")
}

func (f *faultPlan) Set(input string) error {
	parts := strings.Split(input, ":")
	if len(parts) != 3 || !validPoint(parts[0]) {
		return fmt.Errorf("unknown fault point in %q", input)
	}
	point, action := parts[0], parts[2]
	n, err := strconv.ParseUint(parts[1], 10, 64)
	if err != nil || n == 0 || (action != "error" && action != "exit") {
		return fmt.Errorf("fault needs a positive occurrence and action error or exit")
	}
	for _, rule := range f.faults {
		if rule.point == point && rule.occurrence == n {
			return fmt.Errorf("duplicate fault point and occurrence")
		}
	}
	f.faults = append(f.faults, faultSpec{point: point, occurrence: n, action: action})
	return nil
}

func (f *faultPlan) check(point string) error {
	if len(f.faults) == 0 {
		return nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.counts == nil {
		f.counts = make(map[string]uint64)
	}
	f.counts[point]++
	match := faultSpec{}
	for _, spec := range f.faults {
		if spec.point == point && spec.occurrence == f.counts[point] {
			match = spec
			break
		}
	}
	if match.action == "" {
		return nil
	}
	fmt.Fprintf(f.diagnostic, "FAULT %s occurrence=%d action=%s\n", point, match.occurrence, match.action)
	if match.action == "exit" {
		os.Exit(86)
	}
	return fmt.Errorf("%w: controlled interruption at %s", ledger.ErrUnavailable, point)
}

func validPoint(point string) bool {
	family, rest, ok := strings.Cut(point, ".")
	if !ok {
		return false
	}
	// The operation is everything after the before/after marker, so it may
	// itself contain dots, e.g. "snapshot.create".
	position, op, ok := strings.Cut(rest, ".")
	if !ok || (position != "before" && position != "after") || op == "" {
		return false
	}
	switch family {
	case "driver":
		return slices.Contains(driverOperations, op) && (op != "read" || position == "before")
	case "ledger":
		return slices.Contains(transactions, op)
	default:
		return false
	}
}
