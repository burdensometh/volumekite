package main

import (
	"errors"
	"flag"
	"io"
	"net/http"

	"volumekite/claims"
	"volumekite/ledger"
)

func plan(args []string, out, diagnostic io.Writer) error {
	f := flag.NewFlagSet("plan", flag.ContinueOnError)
	f.SetOutput(diagnostic)
	var server serverFlags
	server.attach(f)
	name := f.String("claim", "", "submitted claim to evaluate")
	if err := f.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if f.NArg() != 0 || !ledger.ValidName(*name) {
		return errors.New("plan requires a valid -claim and no positional arguments")
	}
	client, err := server.client()
	if err != nil {
		return err
	}
	defer client.close()
	var planned claims.PlanResult
	if err := client.json(http.MethodGet, "/v1/claims/"+*name+"/plan", nil, &planned); err != nil {
		return err
	}
	return printJSON(out, planned)
}
