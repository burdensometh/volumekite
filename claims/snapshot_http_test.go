package claims

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"volumekite/attach"
	"volumekite/ledger"
)

func jsonCall(t *testing.T, client *http.Client, method, url string, body any, out any) int {
	t.Helper()
	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		reader = bytes.NewReader(encoded)
	}
	req, err := http.NewRequest(method, url, reader)
	if err != nil {
		t.Fatal(err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	payload, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if out != nil && resp.StatusCode < 300 {
		if err := json.Unmarshal(payload, out); err != nil {
			t.Fatalf("%s %s: %v: %s", method, url, err, payload)
		}
	}
	return resp.StatusCode
}

func TestSnapshotHTTPContract(t *testing.T) {
	c := ready(t, t.TempDir(), nil)
	bootstrap(t, c)
	server := httptest.NewServer(Handler(c))
	defer server.Close()
	client := server.Client()

	claim(t, c, "keep", "keep", 8192)
	item := must(c.Reconcile("keep"))(t).Claim
	live := session(must(c.Attach(item.Volume, attach.ConnectSpec{Node: "a"}))(t))
	if err := c.Write(item.Volume, live, 0, bytes.Repeat([]byte{1}, 8192)); err != nil {
		t.Fatal(err)
	}

	base := server.URL + "/v1/volumes/" + item.Volume + "/snapshots"
	var created ledger.Snapshot
	if code := jsonCall(t, client, http.MethodPut, base+"/first", map[string]any{"name": "first"}, &created); code != http.StatusOK {
		t.Fatalf("create status %d", code)
	}
	if created.Name != "first" || created.Volume != item.Volume {
		t.Fatal(created)
	}
	// Duplicate PUT returns the same snapshot.
	var duplicate ledger.Snapshot
	jsonCall(t, client, http.MethodPut, base+"/first", map[string]any{"name": "first"}, &duplicate)
	if duplicate != created {
		t.Fatalf("duplicate create: %+v vs %+v", created, duplicate)
	}

	// Overwrite the live volume.
	if err := c.Write(item.Volume, live, 3500, bytes.Repeat([]byte{2}, 1200)); err != nil {
		t.Fatal(err)
	}

	var attached ledger.SnapshotAttachment
	if code := jsonCall(t, client, http.MethodPost, base+"/first/attach", map[string]any{"node": "b"}, &attached); code != http.StatusOK {
		t.Fatalf("attach status %d", code)
	}
	if attached.Node != "b" || attached.Epoch == 0 {
		t.Fatal(attached)
	}

	// Read through the HTTP data plane with the snapshot credential.
	req, _ := http.NewRequest(http.MethodGet, base+"/first/data?offset=0&length=8192", nil)
	req.Header.Set("VolumeKite-Node", attached.Node)
	req.Header.Set("VolumeKite-Epoch", strconv.FormatUint(attached.Epoch, 10))
	req.Header.Set("Authorization", "VolumeKite "+attached.Token)
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	payload, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("read status %d: %s", resp.StatusCode, payload)
	}
	if !bytes.Equal(payload, bytes.Repeat([]byte{1}, 8192)) {
		t.Fatalf("snapshot read saw later writes")
	}

	// List snapshots for the volume.
	var list []ledger.Snapshot
	if code := jsonCall(t, client, http.MethodGet, base, nil, &list); code != http.StatusOK || len(list) != 1 || list[0].Name != "first" {
		t.Fatalf("list: %d %+v", code, list)
	}

	// Deleting while attached is refused.
	if code := jsonCall(t, client, http.MethodDelete, base+"/first", nil, nil); code != http.StatusConflict {
		t.Fatalf("delete while attached status %d", code)
	}
	// Detach, then delete.
	if code := jsonCall(t, client, http.MethodPost, base+"/first/detach", map[string]any{
		"node": attached.Node, "epoch": attached.Epoch, "token": attached.Token,
	}, nil); code != http.StatusNoContent {
		t.Fatalf("detach status %d", code)
	}
	if code := jsonCall(t, client, http.MethodDelete, base+"/first", nil, nil); code != http.StatusOK {
		t.Fatalf("delete status %d", code)
	}
	var after []ledger.Snapshot
	jsonCall(t, client, http.MethodGet, base, nil, &after)
	if len(after) != 0 {
		t.Fatalf("snapshot survived delete: %+v", after)
	}
	// Reading a deleted snapshot is gone.
	missing, _ := http.NewRequest(http.MethodGet, base+"/first/data?offset=0&length=1", nil)
	missing.Header.Set("VolumeKite-Node", attached.Node)
	missing.Header.Set("VolumeKite-Epoch", strconv.FormatUint(attached.Epoch, 10))
	missing.Header.Set("Authorization", "VolumeKite "+attached.Token)
	resp, _ = client.Do(missing)
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("read deleted snapshot status %d", resp.StatusCode)
	}
}
