package ledger

import "fmt"

// StripeUnit is the default width of one contiguous stripe run. The width is
// frozen into a striped volume when it is created and never changes.
const StripeUnit int64 = 4096

// StripeGeometry is the fixed layout of a striped volume. Logical offsets map
// round-robin over equal-sized child devices in StripeUnit-sized runs, so a
// contiguous logical range reads the same bytes as one continuous device.
type StripeGeometry struct {
	Stripes []Stripe
	Width   int64
}

// Geometry returns the striped layout of a volume. The second result is false
// for a single-device volume, which keeps the original layout untouched.
func (v Volume) Geometry() (StripeGeometry, bool) {
	if len(v.Stripes) == 0 {
		return StripeGeometry{}, false
	}
	return StripeGeometry{Stripes: v.Stripes, Width: v.StripeWidth}, true
}

// ValidateGeometry reports whether the striped layout is internally consistent.
func (g StripeGeometry) ValidateGeometry() error {
	return g.validate()
}

func (g StripeGeometry) validate() error {
	if g.Width <= 0 || g.Width > MaxDeviceBytes {
		return invalid("stripe width must be a positive device size")
	}
	if len(g.Stripes) < 2 {
		return invalid("a striped volume needs at least two child devices")
	}
	var childBytes int64
	for i, stripe := range g.Stripes {
		if !ValidDeviceID(stripe.Device) || stripe.Pool == "" {
			return invalid("stripe %d has an invalid child", i)
		}
		if !ValidBytes(stripe.Bytes) || stripe.Bytes%g.Width != 0 {
			return invalid("stripe %d is not a whole number of stripe units", i)
		}
		if i > 0 && stripe.Bytes != childBytes {
			return invalid("striped children must have equal capacity")
		}
		childBytes = stripe.Bytes
	}
	if g.Bytes() > MaxDeviceBytes {
		return invalid("striped volume exceeds the maximum device size")
	}
	return nil
}

// Units is the number of stripe units held by each child.
func (g StripeGeometry) Units() int64 {
	if g.Width <= 0 || len(g.Stripes) == 0 {
		return 0
	}
	return g.Stripes[0].Bytes / g.Width
}

// Bytes is the logical size of the striped volume.
func (g StripeGeometry) Bytes() int64 {
	if g.Width <= 0 || len(g.Stripes) == 0 {
		return 0
	}
	return g.Width * g.Units() * int64(len(g.Stripes))
}

// Map splits a logical offset into a child index and an offset within that
// child. Logical offsets must be inside Bytes().
func (g StripeGeometry) Map(offset int64) (int, int64) {
	if offset < 0 || g.Width <= 0 {
		return 0, 0
	}
	count := int64(len(g.Stripes))
	unit := offset / g.Width
	child := int(unit % count)
	local := unit/count*g.Width + offset%g.Width
	return child, local
}

// ChildAttachKey is the physical attach key of a child device at an epoch.
func ChildAttachKey(child string, epoch uint64) string {
	return "attach-" + child + "-" + fmt.Sprint(epoch)
}

// ChildDetachKey is the physical detach key of a child device at an epoch.
func ChildDetachKey(child string, epoch uint64) string {
	return "detach-" + ChildAttachKey(child, epoch)
}

// ChildDeleteKey is the physical delete key of a child device.
func ChildDeleteKey(child string) string {
	return "delete-" + child
}
