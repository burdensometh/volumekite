package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"

	"volumekite/expand"
	"volumekite/ledger"
)

func expandVolume(args []string, out, diagnostics io.Writer) error {
	f := flag.NewFlagSet("expand", flag.ContinueOnError)
	f.SetOutput(diagnostics)
	var server serverFlags
	server.attach(f)
	volume := f.String("volume", "", "detached bound volume ID to grow")
	bytes := f.Int64("bytes", 0, "new total device size in bytes")
	if err := f.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if f.NArg() != 0 || !ledger.ValidDeviceID(*volume) || *bytes <= 0 {
		return errors.New("expand requires a valid -volume and positive -bytes")
	}
	client, err := server.client()
	if err != nil {
		return err
	}
	defer client.close()
	var result ledger.Volume
	if err := client.json(http.MethodPost, "/v1/volumes/"+*volume+"/expand",
		expand.Spec{Bytes: *bytes}, &result); err != nil {
		return err
	}
	if result.ID != *volume || result.Bytes != *bytes {
		return fmt.Errorf("controller returned an unexpected expansion result: %+v", result)
	}
	return printJSON(out, result)
}
