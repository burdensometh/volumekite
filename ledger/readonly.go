package ledger

import (
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

const lockFilename = "controller.lock"

// InspectQuiescent prevents a controller from making physical changes
// while a read-only inspector compares the state file and device tree.
func InspectQuiescent(directory string, inspect func(*State) error) error {
	lock, err := os.Open(filepath.Join(directory, lockFilename))
	if err != nil {
		return fmt.Errorf("open existing state lock: %w", err)
	}
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_SH|syscall.LOCK_NB); err != nil {
		return fmt.Errorf("%w: stop the controller before physical inspection: %v", ErrUnavailable, err)
	}
	state, err := ReadV1(filepath.Join(directory, Filename))
	if err != nil {
		return err
	}
	return inspect(state)
}
