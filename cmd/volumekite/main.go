package main

import (
	"errors"
	"fmt"
	"io"
	"os"
)

func main() {
	err := run(os.Args[1:], os.Stdout, os.Stderr)
	if err == nil {
		return
	}
	fmt.Fprintln(os.Stderr, err)
	os.Exit(1)
}

func run(args []string, out, diagnostic io.Writer) error {
	if len(args) == 0 {
		usage(diagnostic)
		return errors.New("a subcommand is required")
	}
	switch args[0] {
	case "serve":
		return serve(args[1:], out, diagnostic)
	case "configure":
		return configure(args[1:], out, diagnostic)
	case "plan":
		return plan(args[1:], out, diagnostic)
	case "connect":
		return connect(args[1:], out, diagnostic)
	case "read", "write":
		return transfer(args[0], args[1:], out, diagnostic)
	case "snapshot":
		return snapshotCommand(args[1:], out, diagnostic)
	case "snapshot-read":
		return snapshotReadCommand(args[1:], out, diagnostic)
	case "verify-v1":
		return verify(args[1:], out, diagnostic)
	case "inspect":
		return inspect(args[1:], out, diagnostic)
	case "help", "--help", "-h":
		usage(out)
		return nil
	default:
		usage(diagnostic)
		return fmt.Errorf("unknown command %q", args[0])
	}
}

func usage(out io.Writer) {
	fmt.Fprintln(out, "Usage: volumekite serve | configure | plan | connect | read | write | snapshot | snapshot-read | verify-v1 | inspect")
	fmt.Fprintln(out, "See volumekite <command> -h for command flags.")
}
