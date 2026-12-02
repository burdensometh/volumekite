package main

import (
	"bytes"
	"encoding/json"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"volumekite/attach"
	"volumekite/claims"
	"volumekite/ledger"
)

// startServer runs the controller on a real loopback port so the native client,
// which insists on a literal loopback endpoint, can talk to it.
func startServer(t *testing.T, path string) (string, *claims.Controller) {
	t.Helper()
	c, err := claims.Open(path, claims.Options{})
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &http.Server{Handler: claims.Handler(c)}
	go server.Serve(listener)
	t.Cleanup(func() {
		server.Close()
		c.Close()
	})
	return "http://" + listener.Addr().String(), c
}

func doJSON(t *testing.T, endpoint, method, path string, body any) {
	t.Helper()
	var reader *bytes.Reader
	if body != nil {
		encoded, _ := json.Marshal(body)
		reader = bytes.NewReader(encoded)
	} else {
		reader = bytes.NewReader(nil)
	}
	req, _ := http.NewRequest(method, endpoint+path, reader)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		t.Fatalf("%s %s: %d", method, path, resp.StatusCode)
	}
}

func TestSnapshotCLIRoundTrip(t *testing.T) {
	path := t.TempDir()
	endpoint, c := startServer(t, path)
	// Minimal topology: one node, one pool, one provisioning class.
	doJSON(t, endpoint, http.MethodPut, "/v1/nodes/a", map[string]string{"name": "a", "zone": "east"})
	doJSON(t, endpoint, http.MethodPut, "/v1/nodes/b", map[string]string{"name": "b", "zone": "east"})
	doJSON(t, endpoint, http.MethodPut, "/v1/pools/east", map[string]any{"name": "east", "zone": "east", "bytes": 65536})
	doJSON(t, endpoint, http.MethodPut, "/v1/classes/keep", map[string]any{
		"name": "keep", "mode": "Immediate", "reclaim": "Retain", "provision": true, "zones": []string{"east"},
	})
	doJSON(t, endpoint, http.MethodPut, "/v1/claims/c", map[string]any{"name": "c", "class": "keep", "bytes": 8192})
	reconciled, err := c.Reconcile("c")
	if err != nil {
		t.Fatal(err)
	}
	binding := reconciled.Claim
	live, err := c.Attach(binding.Volume, attach.ConnectSpec{Node: "a"})
	if err != nil {
		t.Fatal(err)
	}
	session := attach.Credential{Node: live.Node, Epoch: live.Epoch, Token: live.Token}
	if err := c.Write(binding.Volume, session, 0, bytes.Repeat([]byte{'x'}, 8192)); err != nil {
		t.Fatal(err)
	}

	var out bytes.Buffer
	runCLI(t, &out, "snapshot", "-endpoint", endpoint, "-action", "create", "-volume", binding.Volume, "-name", "snap")
	var created ledger.Snapshot
	if err := json.Unmarshal(out.Bytes(), &created); err != nil || created.Name != "snap" {
		t.Fatalf("create: %v %s", err, out.String())
	}

	if err := c.Write(binding.Volume, session, 3500, bytes.Repeat([]byte{'y'}, 1200)); err != nil {
		t.Fatal(err)
	}

	sessionPath := filepath.Join(path, "snap-session.json")
	out.Reset()
	runCLI(t, &out, "snapshot", "-endpoint", endpoint, "-action", "attach",
		"-volume", binding.Volume, "-name", "snap", "-node", "b", "-session", sessionPath)
	info, err := os.Stat(sessionPath)
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("session perms: %v %v", info, err)
	}

	target := filepath.Join(path, "out.bin")
	out.Reset()
	runCLI(t, &out, "snapshot-read", "-endpoint", endpoint, "-session", sessionPath,
		"-name", "snap", "-offset", "0", "-length", "8192", "-file", target)
	got, err := os.ReadFile(target)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, bytes.Repeat([]byte{'x'}, 8192)) {
		t.Fatalf("snapshot data drifted to live writes")
	}
	if got[3500] != 'x' || got[4699] != 'x' {
		t.Fatal("cross-page write leaked into the snapshot")
	}

	out.Reset()
	runCLI(t, &out, "snapshot", "-endpoint", endpoint, "-action", "list", "-volume", binding.Volume)
	var list []ledger.Snapshot
	if err := json.Unmarshal(out.Bytes(), &list); err != nil || len(list) != 1 {
		t.Fatalf("list: %v %s", err, out.String())
	}

	// Detach then delete via the client.
	runCLI(t, &out, "snapshot", "-endpoint", endpoint, "-action", "detach",
		"-volume", binding.Volume, "-name", "snap", "-session", sessionPath)
	out.Reset()
	runCLI(t, &out, "snapshot", "-endpoint", endpoint, "-action", "delete", "-volume", binding.Volume, "-name", "snap")
	out.Reset()
	runCLI(t, &out, "snapshot", "-endpoint", endpoint, "-action", "list", "-volume", binding.Volume)
	list = nil
	json.Unmarshal(out.Bytes(), &list)
	if len(list) != 0 {
		t.Fatalf("snapshot not deleted: %s", out.String())
	}
}

func runCLI(t *testing.T, out *bytes.Buffer, args ...string) {
	t.Helper()
	if err := run(args, out, out); err != nil {
		t.Fatalf("%v: %v (%s)", args, err, out.String())
	}
}
