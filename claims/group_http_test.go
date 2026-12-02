package claims

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"volumekite/ledger"
)

func jsonRequest(t testing.TB, handler http.Handler, method, path string, body any) (*httptest.ResponseRecorder, map[string]any) {
	t.Helper()
	var reader *bytes.Reader
	if body != nil {
		payload, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		reader = bytes.NewReader(payload)
	} else {
		reader = bytes.NewReader(nil)
	}
	req := httptest.NewRequest(method, path, reader)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	var decoded map[string]any
	if rec.Code >= 200 && rec.Code < 300 && rec.Body.Len() != 0 {
		if err := json.Unmarshal(rec.Body.Bytes(), &decoded); err != nil {
			t.Fatalf("response was not JSON: %v (%s)", err, rec.Body.String())
		}
	}
	return rec, decoded
}

func TestGroupHTTPLifecycle(t *testing.T) {
	c := ready(t, t.TempDir(), nil)
	bootstrap(t, c)
	handler := Handler(c)
	for _, name := range []string{"one", "two"} {
		rec, _ := jsonRequest(t, handler, http.MethodPut, "/v1/claims/"+name,
			map[string]any{"name": name, "class": "keep", "bytes": 4096})
		if rec.Code != http.StatusOK {
			t.Fatalf("submit claim %s: %d %s", name, rec.Code, rec.Body.String())
		}
	}

	// Submit the group with the path carrying the group id.
	rec, body := jsonRequest(t, handler, http.MethodPut, "/v1/groups/batch",
		map[string]any{"name": "batch", "claims": []map[string]any{{"name": "one"}, {"name": "two"}}})
	if rec.Code != http.StatusOK {
		t.Fatalf("submit group: %d %s", rec.Code, rec.Body.String())
	}
	if body["group"].(map[string]any)["phase"] != "Reserving" {
		t.Fatal(body)
	}

	// The group is listed and individually readable.
	listReq := httptest.NewRequest(http.MethodGet, "/v1/groups", nil)
	listRec := httptest.NewRecorder()
	handler.ServeHTTP(listRec, listReq)
	if listRec.Code != http.StatusOK {
		t.Fatal(listRec.Body.String())
	}
	var listed []map[string]any
	if err := json.Unmarshal(listRec.Body.Bytes(), &listed); err != nil || len(listed) != 1 || listed[0]["name"] != "batch" {
		t.Fatalf("group list: %v %s", err, listRec.Body.String())
	}
	rec, fetched := jsonRequest(t, handler, http.MethodGet, "/v1/groups/batch", nil)
	if rec.Code != http.StatusOK || fetched["name"] != "batch" {
		t.Fatal(rec.Body.String())
	}

	// Fulfill and confirm the receipt plus per-claim bindings are visible.
	rec, fulfilled := jsonRequest(t, handler, http.MethodPost, "/v1/groups/batch/fulfill", map[string]any{})
	if rec.Code != http.StatusOK {
		t.Fatalf("fulfill: %d %s", rec.Code, rec.Body.String())
	}
	group := fulfilled["group"].(map[string]any)
	if group["phase"] != "Fulfilled" {
		t.Fatal(fulfilled)
	}
	receipt, ok := group["receipt"].(map[string]any)
	if !ok || len(receipt["bindings"].([]any)) != 2 {
		t.Fatal(fulfilled)
	}
	for _, name := range []string{"one", "two"} {
		rec, binding := jsonRequest(t, handler, http.MethodGet, "/v1/claims/"+name+"/binding", nil)
		if rec.Code != http.StatusOK || binding["source"] != "Dynamic" {
			t.Fatalf("binding %s: %d %s", name, rec.Code, rec.Body.String())
		}
	}

	// An unknown group is a structured 404.
	rec, _ = jsonRequest(t, handler, http.MethodGet, "/v1/groups/missing", nil)
	if rec.Code != http.StatusNotFound {
		t.Fatal(rec.Code, rec.Body.String())
	}
}

func TestGroupHTTPCapacityConflict(t *testing.T) {
	c := ready(t, t.TempDir(), nil)
	bootstrap(t, c)
	handler := Handler(c)
	for _, name := range []string{"big-a", "big-b"} {
		jsonRequest(t, handler, http.MethodPut, "/v1/claims/"+name,
			map[string]any{"name": name, "class": "keep", "bytes": 20000})
	}
	rec, _ := jsonRequest(t, handler, http.MethodPut, "/v1/groups/batch",
		map[string]any{"name": "batch", "claims": []map[string]any{{"name": "big-a"}, {"name": "big-b"}}})
	if rec.Code != http.StatusConflict {
		t.Fatalf("expected 409, got %d: %s", rec.Code, rec.Body.String())
	}
	var payload map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil || payload["code"] != "capacity" {
		t.Fatalf("bad error payload: %v %s", err, rec.Body.String())
	}
}

func TestGroupHTTPRejectsUnknownFieldsAndMalformedBatch(t *testing.T) {
	c := ready(t, t.TempDir(), nil)
	bootstrap(t, c)
	handler := Handler(c)
	// Unknown field is rejected by the strict decoder.
	req := httptest.NewRequest(http.MethodPut, "/v1/groups/batch",
		bytes.NewReader([]byte(`{"name":"batch","claims":[],"unexpected":true}`)))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatal(rec.Code, rec.Body.String())
	}
	// Empty membership is an invalid request.
	rec2, _ := jsonRequest(t, handler, http.MethodPut, "/v1/groups/batch",
		map[string]any{"name": "batch", "claims": []any{}})
	if rec2.Code != http.StatusBadRequest {
		t.Fatal(rec2.Code, rec2.Body.String())
	}
	// Status now reports the group counters.
	rec3, status := jsonRequest(t, handler, http.MethodGet, "/v1/status", nil)
	if rec3.Code != http.StatusOK {
		t.Fatal(rec3.Body.String())
	}
	if _, ok := status["groups"]; !ok {
		t.Fatal("status missing groups counter")
	}
}

func TestGroupClaimsExposedInClaimsList(t *testing.T) {
	c := ready(t, t.TempDir(), nil)
	bootstrap(t, c)
	handler := Handler(c)
	claim(t, c, "one", "keep", 1024)
	jsonRequest(t, handler, http.MethodPut, "/v1/groups/batch",
		map[string]any{"name": "batch", "claims": []map[string]any{{"name": "one"}}})
	listReq := httptest.NewRequest(http.MethodGet, "/v1/claims", nil)
	listRec := httptest.NewRecorder()
	handler.ServeHTTP(listRec, listReq)
	if listRec.Code != http.StatusOK {
		t.Fatal(listRec.Body.String())
	}
	var claims []map[string]any
	if err := json.Unmarshal(listRec.Body.Bytes(), &claims); err != nil || len(claims) != 1 || claims[0]["group"] != "batch" {
		t.Fatalf("claims list: %v %s", err, listRec.Body.String())
	}
	got := must(c.Claim("one"))(t)
	if got.Group != "batch" || got.Phase != ledger.Reserved {
		t.Fatal(got)
	}
}
