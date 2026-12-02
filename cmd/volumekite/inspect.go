package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"

	"volumekite/driver"
	"volumekite/ledger"
	"volumekite/placement"
)

type verification struct {
	Version            int                        `json:"version"`
	Revision           uint64                     `json:"revision"`
	Claims             map[ledger.ClaimPhase]int  `json:"claims"`
	Volumes            map[ledger.VolumePhase]int `json:"volumes"`
	LiveAttachments    int                        `json:"liveAttachments"`
	SharedAttachments  int                        `json:"sharedAttachments"`
	PendingAttachments int                        `json:"pendingAttachments"`
	Reservations       int                        `json:"reservations"`
	Registrations      int                        `json:"registrations"`
	Reclaims           int                        `json:"reclaims"`
	BindingReceipts    int                        `json:"bindingReceipts"`
	DeviceReceipts     int                        `json:"deviceReceipts"`
	Capacity           []ledger.PoolUsage         `json:"capacity"`
}

func verify(args []string, out, diagnostics io.Writer) error {
	f := flag.NewFlagSet("verify-v1", flag.ContinueOnError)
	f.SetOutput(diagnostics)
	filename := f.String("file", "", "written v1 ledger file")
	if err := f.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if f.NArg() != 0 || *filename == "" {
		return errors.New("verify-v1 requires -file and no positional arguments")
	}
	state, err := ledger.ReadV1(*filename)
	if err != nil {
		return err
	}
	summary, err := summarize(state)
	if err != nil {
		return err
	}
	return printJSON(out, summary)
}

func summarize(state *ledger.State) (verification, error) {
	summary := verification{
		Version:            state.Version,
		Revision:           state.Revision,
		Claims:             make(map[ledger.ClaimPhase]int),
		Volumes:            make(map[ledger.VolumePhase]int),
		LiveAttachments:    len(state.Attachments),
		SharedAttachments:  len(state.SharedAttachments),
		PendingAttachments: len(state.AttachIntents),
		Reservations:       len(state.Reservations),
		Registrations:      len(state.StaticIntents),
		Reclaims:           len(state.Reclaims),
		BindingReceipts:    len(state.Bindings),
		DeviceReceipts:     len(state.DeviceReceipts),
	}
	for _, claim := range state.Claims {
		summary.Claims[claim.Phase]++
	}
	for _, volume := range state.Volumes {
		summary.Volumes[volume.Phase]++
	}
	var err error
	summary.Capacity, err = placement.Capacity(state, "")
	return summary, err
}

func inspect(args []string, out, diagnostics io.Writer) error {
	f := flag.NewFlagSet("inspect", flag.ContinueOnError)
	f.SetOutput(diagnostics)
	directory := f.String("state", "", "quiescent state directory containing v1 ledger and devices")
	if err := f.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if f.NArg() != 0 || *directory == "" {
		return errors.New("inspect requires -state and no positional arguments")
	}
	return ledger.InspectQuiescent(*directory, func(state *ledger.State) error {
		report, err := driver.Audit(*directory, state)
		if err != nil {
			return err
		}
		if err := printJSON(out, report); err != nil {
			return err
		}
		if len(report.Findings) != 0 {
			return fmt.Errorf("physical audit found %d inconsistencies", len(report.Findings))
		}
		return nil
	})
}

func printJSON(out io.Writer, value any) error {
	encoder := json.NewEncoder(out)
	encoder.SetIndent("", "  ")
	return encoder.Encode(value)
}
