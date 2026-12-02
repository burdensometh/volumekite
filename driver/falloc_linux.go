//go:build linux

package driver

// Linux fallocate mode flags used to deallocate thin-volume extents. They
// are numeric ABI constants (see fcntl.h), duplicated here because the
// syscall package does not expose every flag on every architecture.
const (
	fallocKeepSize  = 0x01
	fallocPunchHole = 0x02
)
