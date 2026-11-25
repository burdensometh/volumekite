package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"volumekite/claims"
)

func serve(args []string, stdout, diagnostic io.Writer) error {
	flags := flag.NewFlagSet("serve", flag.ContinueOnError)
	flags.SetOutput(diagnostic)
	state := flags.String("state", "", "directory for ledger and file devices")
	address := flags.String("listen", "127.0.0.1:8080", "loopback listen address")
	interval := flags.Duration("interval", time.Second, "queue interval; 0 selects manual reconciliation")
	startup := flags.Bool("recover", true, "resume persisted work before listening")
	faults := &faultPlan{diagnostic: diagnostic}
	flags.Var(faults, "fault", "test checkpoint as point:occurrence:error|exit")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if flags.NArg() != 0 || *state == "" || *interval < 0 {
		return errors.New("serve requires -state, a nonnegative -interval, and no positional arguments")
	}
	if err := validateListen(*address); err != nil {
		return err
	}
	c, err := claims.Open(*state, claims.Options{Hook: faults.check})
	if err != nil {
		return err
	}
	defer c.Close()
	logger := log.New(diagnostic, "volumekite ", log.LstdFlags|log.LUTC)
	if *startup {
		results, err := c.Recover()
		if err != nil {
			return err
		}
		logCycle(logger, results)
	}
	listener, err := net.Listen("tcp", *address)
	if err != nil {
		return err
	}
	defer listener.Close()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	srv := &http.Server{
		Handler:           claims.Handler(c),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    16 << 10,
		ErrorLog:          logger,
	}
	var background sync.WaitGroup
	if *interval != 0 {
		background.Add(1)
		go func() {
			defer background.Done()
			runQueue(ctx, logger, c, *interval)
		}()
	}
	defer background.Wait()
	defer stop()
	exited := make(chan error, 1)
	go func() {
		exited <- srv.Serve(listener)
	}()
	fmt.Fprintln(stdout, "READY", "http://"+listener.Addr().String())
	select {
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdown); err != nil {
			srv.Close()
			return err
		}
		err = <-exited
	case err = <-exited:
	}
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func validateListen(address string) error {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return err
	}
	if ip := net.ParseIP(host); ip == nil || !ip.IsLoopback() {
		return errors.New("listen host must be a literal loopback IP")
	}
	return nil
}

func runQueue(ctx context.Context, logger *log.Logger, c *claims.Controller, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			report, err := c.Tick()
			if err != nil {
				logger.Print(err)
			}
			logCycle(logger, report)
		}
	}
}

func logCycle(logger *log.Logger, cycle claims.Cycle) {
	for _, work := range cycle.Operations {
		if work.Error != "" {
			logger.Printf("%s %s: %s", work.Kind, work.Resource, work.Error)
		}
	}
}
