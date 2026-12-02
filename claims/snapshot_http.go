package claims

import (
	"fmt"
	"net/http"
	"strconv"

	"volumekite/attach"
	"volumekite/ledger"
	"volumekite/snapshot"
)

func (a *API) listSnapshots(w http.ResponseWriter, r *http.Request) {
	result, err := a.controller.Snapshots("")
	reply(w, result, err)
}

func (a *API) listVolumeSnapshots(w http.ResponseWriter, r *http.Request) {
	result, err := a.controller.Snapshots(r.PathValue("name"))
	reply(w, result, err)
}

func (a *API) createSnapshot(w http.ResponseWriter, r *http.Request) {
	volume := r.PathValue("name")
	var spec snapshot.CreateSpec
	if err := decode(w, r, &spec); err != nil {
		reply(w, nil, err)
		return
	}
	if spec.Name != "" && spec.Name != r.PathValue("snapshot") {
		reply(w, nil, conflict("path and body snapshot names disagree"))
		return
	}
	spec.Name = r.PathValue("snapshot")
	result, err := a.controller.SnapshotCreate(volume, spec)
	reply(w, result, err)
}

func (a *API) snapshotStatus(w http.ResponseWriter, r *http.Request) {
	result, err := a.controller.Snapshot(r.PathValue("name"), r.PathValue("snapshot"))
	reply(w, result, err)
}

func (a *API) deleteSnapshot(w http.ResponseWriter, r *http.Request) {
	result, err := a.controller.SnapshotDelete(r.PathValue("name"), r.PathValue("snapshot"))
	reply(w, result, err)
}

func (a *API) attachSnapshot(w http.ResponseWriter, r *http.Request) {
	var spec snapshot.ConnectSpec
	if err := decode(w, r, &spec); err != nil {
		reply(w, nil, err)
		return
	}
	result, err := a.controller.SnapshotAttach(r.PathValue("name"), r.PathValue("snapshot"), spec)
	reply(w, result, err)
}

func (a *API) detachSnapshot(w http.ResponseWriter, r *http.Request) {
	var input struct {
		Node  string `json:"node"`
		Epoch uint64 `json:"epoch"`
		Token string `json:"token"`
	}
	if err := decode(w, r, &input); err != nil {
		reply(w, nil, err)
		return
	}
	if input.Epoch == 0 || !ledger.ValidName(input.Node) {
		reply(w, nil, fmtFenced("detach needs node, epoch and token"))
		return
	}
	credential := attach.Credential{Node: input.Node, Epoch: input.Epoch, Token: input.Token}
	if err := a.controller.SnapshotDetach(r.PathValue("name"), r.PathValue("snapshot"), credential); err != nil {
		reply(w, nil, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *API) readSnapshot(w http.ResponseWriter, r *http.Request) {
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
	data, err := a.controller.SnapshotRead(r.PathValue("name"), r.PathValue("snapshot"), session, offset, int(length))
	if err != nil {
		reply(w, nil, err)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	w.Write(data)
}

func fmtFenced(message string) error {
	return fmt.Errorf("%w: %s", ledger.ErrFenced, message)
}
