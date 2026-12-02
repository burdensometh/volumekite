package claims

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strconv"
	"strings"

	"volumekite/attach"
	"volumekite/ledger"
)

const jsonLimit = 64 << 10

type API struct {
	controller *Controller
	mux        *http.ServeMux
}

func Handler(c *Controller) http.Handler {
	api := &API{controller: c, mux: http.NewServeMux()}
	api.routes()
	return api
}

func (a *API) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	a.mux.ServeHTTP(w, r)
}

func (a *API) routes() {
	a.mux.HandleFunc("GET /v1/status", query(a.controller.Status))
	a.mux.HandleFunc("GET /v1/topology", a.topology)
	a.mux.HandleFunc("GET /v1/events", a.events)
	a.mux.HandleFunc("PUT /v1/nodes/{name}", inputNamed(a.controller.PutNode, nodeName))
	a.mux.HandleFunc("PUT /v1/pools/{name}", inputNamed(a.controller.PutPool, poolName))
	a.mux.HandleFunc("PUT /v1/classes/{name}", inputNamed(a.controller.PutClass, className))
	a.mux.HandleFunc("PUT /v1/static-volumes/{name}", inputNamed(a.controller.RegisterStatic, staticName))
	a.mux.HandleFunc("GET /v1/claims", query(a.controller.Claims))
	a.mux.HandleFunc("PUT /v1/claims/{name}", inputNamed(a.controller.Submit, claimName))
	a.mux.HandleFunc("GET /v1/claims/{name}", withName(a.controller.Claim))
	a.mux.HandleFunc("GET /v1/claims/{name}/plan", withName(a.controller.Plan))
	a.mux.HandleFunc("PUT /v1/claims/{name}/consumer", a.selectConsumer)
	a.mux.HandleFunc("POST /v1/claims/{name}/reconcile", withName(a.controller.Reconcile))
	a.mux.HandleFunc("POST /v1/claims/{name}/release", withName(a.controller.Release))
	a.mux.HandleFunc("GET /v1/claims/{name}/binding", withName(a.controller.Binding))
	a.mux.HandleFunc("GET /v1/claims/{name}/reclaim", withName(a.controller.Reclaim))
	a.mux.HandleFunc("GET /v1/volumes", query(a.controller.Volumes))
	a.mux.HandleFunc("GET /v1/volumes/{name}", withName(a.controller.Volume))
	a.mux.HandleFunc("POST /v1/volumes/{name}/attach", withInput(a.controller.Attach))
	a.mux.HandleFunc("POST /v1/volumes/{name}/detach", withInput(a.controller.Detach))
	a.mux.HandleFunc("GET /v1/volumes/{name}/data", a.read)
	a.mux.HandleFunc("PUT /v1/volumes/{name}/data", a.write)
	a.mux.HandleFunc("GET /v1/device-receipts/{name}", a.deviceReceipt)
	a.mux.HandleFunc("GET /v1/device-receipts/{name}/versioned", withName(a.controller.VersionedReceipt))
	a.mux.HandleFunc("POST /v1/device-receipts/{name}", a.applyDeviceOperation)
	a.mux.HandleFunc("GET /v1/versioned-receipts/{name}", withName(a.controller.VersionedReceipt))
	a.mux.HandleFunc("GET /v1/operation-receipts/{name}", withName(a.controller.VersionedReceipt))
	a.mux.HandleFunc("PUT /v1/device-operations/{name}", a.applyDeviceOperation)
	a.mux.HandleFunc("POST /v1/device-operations/{name}", a.applyDeviceOperation)
	a.mux.HandleFunc("PUT /v1/operations/{name}", a.applyDeviceOperation)
	a.mux.HandleFunc("POST /v1/operations/{name}", a.applyDeviceOperation)
	a.mux.HandleFunc("POST /v1/tick", query(a.controller.Tick))
	a.mux.HandleFunc("POST /v1/recover", query(a.controller.Recover))
}

func query[T any](method func() (T, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		result, err := method()
		reply(w, result, err)
	}
}

func withName[T any](method func(string) (T, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		result, err := method(r.PathValue("name"))
		reply(w, result, err)
	}
}

func withInput[I, O any](method func(string, I) (O, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var input I
		if err := decode(w, r, &input); err != nil {
			reply(w, nil, err)
			return
		}
		result, err := method(r.PathValue("name"), input)
		reply(w, result, err)
	}
}

func inputNamed[I, O any](method func(I) (O, error), setName func(*I, string) error) http.HandlerFunc {
	return withInput(func(name string, input I) (O, error) {
		if err := setName(&input, name); err != nil {
			var zero O
			return zero, err
		}
		return method(input)
	})
}

func pathName(field *string, name string) error {
	if *field != "" && *field != name {
		return fmt.Errorf("%w: path and body names disagree", ledger.ErrInvalid)
	}
	*field = name
	return nil
}

func nodeName(x *ledger.Node, name string) error {
	return pathName(&x.Name, name)
}

func poolName(x *ledger.Pool, name string) error {
	return pathName(&x.Name, name)
}

func className(x *ledger.StorageClass, name string) error {
	return pathName(&x.Name, name)
}

func staticName(x *ledger.StaticSpec, name string) error {
	return pathName(&x.Name, name)
}

func claimName(x *ledger.ClaimSpec, name string) error {
	return pathName(&x.Name, name)
}

func (a *API) topology(w http.ResponseWriter, r *http.Request) {
	zone := r.URL.Query().Get("zone")
	if zone != "" {
		if err := ledger.ValidateName("zone", zone); err != nil {
			reply(w, nil, err)
			return
		}
	}
	topology, err := a.controller.Topology(zone)
	reply(w, topology, err)
}

func (a *API) events(w http.ResponseWriter, r *http.Request) {
	var after uint64
	if query := r.URL.Query().Get("after"); query != "" {
		var err error
		after, err = strconv.ParseUint(query, 10, 64)
		if err != nil {
			reply(w, nil, fmt.Errorf("%w: invalid after revision", ledger.ErrInvalid))
			return
		}
	}
	result, err := a.controller.Events(after)
	reply(w, result, err)
}

func (a *API) selectConsumer(w http.ResponseWriter, r *http.Request) {
	var selection struct {
		Node string `json:"node"`
	}
	if err := decode(w, r, &selection); err != nil {
		reply(w, nil, err)
		return
	}
	result, err := a.controller.SelectConsumer(r.PathValue("name"), selection.Node)
	reply(w, result, err)
}

// deviceReceipt serves the legacy v1 physical receipt by default, preserving
// the original operation result for old keys. ?view=versioned (or
// ?version=2) returns the request-bound versioned receipt instead.
func (a *API) deviceReceipt(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("name")
	query := r.URL.Query()
	view := query.Get("view")
	if view == "" && query.Get("version") == "2" {
		view = "versioned"
	}
	switch view {
	case "", "v1", "legacy":
		result, err := a.controller.DeviceReceipt(key)
		reply(w, result, err)
	case "versioned", "v2":
		result, err := a.controller.VersionedReceipt(key)
		reply(w, result, err)
	default:
		reply(w, nil, fmt.Errorf("%w: unknown receipt view %q", ledger.ErrInvalid, view))
	}
}

// applyDeviceOperation submits a versioned Create/Delete operation under the
// path key. Equivalent retries reuse the bound result; conflicting requests
// receive 409 without a device action.
func (a *API) applyDeviceOperation(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("name")
	var input ledger.OperationRequest
	if err := decode(w, r, &input); err != nil {
		reply(w, nil, err)
		return
	}
	if err := pathName(&input.Key, key); err != nil {
		reply(w, nil, err)
		return
	}
	result, err := a.controller.ApplyDeviceOperation(key, input)
	reply(w, result, err)
}

func credential(r *http.Request) (attach.Credential, error) {
	node := r.Header.Get("VolumeKite-Node")
	epoch, err := strconv.ParseUint(r.Header.Get("VolumeKite-Epoch"), 10, 64)
	if err != nil || epoch == 0 || !ledger.ValidName(node) {
		return attach.Credential{}, fmt.Errorf("%w: missing or invalid device credential", ledger.ErrFenced)
	}
	scheme, token, ok := strings.Cut(r.Header.Get("Authorization"), " ")
	if !ok || !strings.EqualFold(scheme, "VolumeKite") || len(token) != 48 {
		return attach.Credential{}, fmt.Errorf("%w: missing device token", ledger.ErrFenced)
	}
	return attach.Credential{Node: node, Epoch: epoch, Token: token}, nil
}

func (a *API) read(w http.ResponseWriter, r *http.Request) {
	session, err := credential(r)
	if err != nil {
		reply(w, nil, err)
		return
	}
	offset, err := requiredInt(r, "offset", 64)
	if err != nil {
		reply(w, nil, err)
		return
	}
	length, err := requiredInt(r, "length", 32)
	if err != nil {
		reply(w, nil, err)
		return
	}
	data, err := a.controller.Read(r.PathValue("name"), session, offset, int(length))
	if err != nil {
		reply(w, nil, err)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	w.Write(data)
}

func (a *API) write(w http.ResponseWriter, r *http.Request) {
	session, err := credential(r)
	if err != nil {
		reply(w, nil, err)
		return
	}
	offset, err := requiredInt(r, "offset", 64)
	if err != nil {
		reply(w, nil, err)
		return
	}
	media, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if media != "application/octet-stream" {
		fail(w, http.StatusUnsupportedMediaType, "media_type", "data writes require application/octet-stream")
		return
	}
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, attach.MaxTransfer))
	if err != nil {
		reply(w, nil, err)
		return
	}
	if err := a.controller.Write(r.PathValue("name"), session, offset, data); err != nil {
		reply(w, nil, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func requiredInt(r *http.Request, key string, bits int) (int64, error) {
	input := r.URL.Query()[key]
	if len(input) == 1 {
		v, err := strconv.ParseInt(input[0], 10, bits)
		if err == nil {
			return v, nil
		}
	}
	return 0, fmt.Errorf("%w: %s must be a single integer", ledger.ErrInvalid, key)
}

type mediaTypeError struct{}

func (mediaTypeError) Error() string {
	return "request requires application/json"
}

func decode(w http.ResponseWriter, r *http.Request, out any) error {
	media, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if media != "application/json" {
		return mediaTypeError{}
	}
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, jsonLimit))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(out); err != nil {
		var limit *http.MaxBytesError
		if errors.As(err, &limit) {
			return err
		}
		return fmt.Errorf("%w: %v", ledger.ErrInvalid, err)
	}
	var extra json.RawMessage
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		var limit *http.MaxBytesError
		if errors.As(err, &limit) {
			return err
		}
		return fmt.Errorf("%w: request needs one JSON object", ledger.ErrInvalid)
	}
	return nil
}

func reply(w http.ResponseWriter, result any, err error) {
	if err != nil {
		status, code := classify(err)
		fail(w, status, code, err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(result)
}

func fail(w http.ResponseWriter, status int, code, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	}{Code: code, Message: message})
}

func classify(err error) (int, string) {
	var limit *http.MaxBytesError
	var media mediaTypeError
	switch {
	case errors.Is(err, ledger.ErrInvalid):
		return http.StatusBadRequest, "invalid"
	case errors.Is(err, ledger.ErrNotFound):
		return http.StatusNotFound, "not_found"
	case errors.Is(err, ledger.ErrFenced):
		return http.StatusConflict, "fenced"
	case errors.Is(err, ledger.ErrConflict):
		return http.StatusConflict, "conflict"
	case errors.Is(err, ledger.ErrExhausted):
		return http.StatusConflict, "capacity"
	case errors.Is(err, ledger.ErrUnavailable):
		return http.StatusServiceUnavailable, "unavailable"
	case errors.As(err, &limit):
		return http.StatusRequestEntityTooLarge, "body_limit"
	case errors.As(err, &media):
		return http.StatusUnsupportedMediaType, "media_type"
	default:
		return http.StatusInternalServerError, "device_or_store"
	}
}
