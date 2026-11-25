package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"

	"volumekite/ledger"
)

type config struct {
	Nodes         []ledger.Node         `json:"nodes,omitempty"`
	Pools         []ledger.Pool         `json:"pools,omitempty"`
	Classes       []ledger.StorageClass `json:"classes,omitempty"`
	StaticVolumes []ledger.StaticSpec   `json:"staticVolumes,omitempty"`
}

type configEntry struct {
	path  string
	input any
}

type configResult struct {
	Applied []string `json:"applied"`
	Failed  string   `json:"failed,omitempty"`
}

type serverFlags struct {
	endpoint string
	timeout  time.Duration
}

func (s *serverFlags) attach(f *flag.FlagSet) {
	f.StringVar(&s.endpoint, "endpoint", defaultEndpoint, "loopback controller URL")
	f.DurationVar(&s.timeout, "timeout", 20*time.Second, "timeout per HTTP request")
}

func (s serverFlags) client() (*controlClient, error) {
	return newClient(s.endpoint, s.timeout)
}

func configure(args []string, out, diagnostics io.Writer) error {
	f := flag.NewFlagSet("configure", flag.ContinueOnError)
	f.SetOutput(diagnostics)
	var opts serverFlags
	opts.attach(f)
	file := f.String("file", "", "JSON with nodes, pools, classes, and staticVolumes")
	if err := f.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if f.NArg() != 0 || *file == "" {
		return errors.New("configure requires -file and no positional arguments")
	}
	var spec config
	if err := readInput(*file, &spec); err != nil {
		return err
	}
	entries, err := spec.plan()
	if err != nil {
		return err
	}
	c, err := opts.client()
	if err != nil {
		return err
	}
	defer c.close()
	result := configResult{Applied: []string{}}
	for _, step := range entries {
		if err := c.json(http.MethodPut, step.path, step.input, nil); err != nil {
			result.Failed = step.path
			return errors.Join(fmt.Errorf("configure %s: %w", step.path, err), printJSON(out, result))
		}
		result.Applied = append(result.Applied, step.path)
	}
	return printJSON(out, result)
}

func readInput(path string, result any) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() > 8<<20 {
		return errors.New("expected a regular JSON input file up to 8 MiB")
	}
	dec := json.NewDecoder(file)
	dec.DisallowUnknownFields()
	if err := dec.Decode(result); err != nil {
		return fmt.Errorf("read %s: %w", path, err)
	}
	var extra json.RawMessage
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return fmt.Errorf("%s must contain one JSON document", path)
	}
	return nil
}

func (cfg config) plan() ([]configEntry, error) {
	var result []configEntry
	seen := make(map[string]bool)
	add := func(kind, name string, input any) error {
		if err := ledger.ValidateName(kind, name); err != nil {
			return err
		}
		path := "/v1/" + kind + "/" + name
		if seen[path] {
			return fmt.Errorf("duplicate configuration for %s", path)
		}
		seen[path] = true
		result = append(result, configEntry{path: path, input: input})
		return nil
	}
	for _, node := range cfg.Nodes {
		if err := ledger.ValidateName("zone", node.Zone); err != nil {
			return nil, err
		}
		if err := add("nodes", node.Name, node); err != nil {
			return nil, err
		}
	}
	for _, pool := range cfg.Pools {
		if err := ledger.ValidateName("zone", pool.Zone); err != nil {
			return nil, err
		}
		if pool.Bytes <= 0 {
			return nil, fmt.Errorf("pool %q needs positive capacity", pool.Name)
		}
		if err := add("pools", pool.Name, pool); err != nil {
			return nil, err
		}
	}
	for _, spec := range cfg.Classes {
		class, err := ledger.ValidateClass(spec)
		if err != nil {
			return nil, err
		}
		if err := add("classes", class.Name, class); err != nil {
			return nil, err
		}
	}
	for _, volume := range cfg.StaticVolumes {
		if err := ledger.ValidateName("class", volume.Class); err != nil {
			return nil, err
		}
		if err := ledger.ValidateName("pool", volume.Pool); err != nil {
			return nil, err
		}
		if !ledger.ValidBytes(volume.Bytes) {
			return nil, fmt.Errorf("volume %q has invalid capacity", volume.Name)
		}
		if err := add("static-volumes", volume.Name, volume); err != nil {
			return nil, err
		}
	}
	return result, nil
}
