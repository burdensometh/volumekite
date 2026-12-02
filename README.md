# VolumeKite

VolumeKite is a Linux control plane for Kubernetes-style persistent volumes. It reconciles claims against a topology and byte-capacity ledger, publishes static or dynamic bindings, and fences each file-backed device with a single attachment epoch. Local workload processes use the HTTP data plane or the native client to read and write the actual sparse device files.

## Build and run

Requires Linux and Go 1.24 or newer. The controller uses the standard library and does not require mount privileges. Run this against a private state directory. The controller listens on literal loopback addresses and assumes a trusted local operator. Workloads need attachment credentials for data access. The listener is intended for local fixtures and development.

```sh
go build -o ./volumekite ./cmd/volumekite
go test ./...
./volumekite serve -state ./state -listen 127.0.0.1:8080
```

In another process, set up a topology and run a manual round. The background queue also reconciles at one-second intervals by default. Set `-interval 0` to keep every step under manual control.

```sh
./volumekite configure -file examples/topology.json
curl -H 'Content-Type: application/json' -X PUT \
  -d '{"class":"fast","bytes":4096}' http://127.0.0.1:8080/v1/claims/work
./volumekite plan -claim work
curl -H 'Content-Type: application/json' -X PUT \
  -d '{"node":"worker-a"}' http://127.0.0.1:8080/v1/claims/work/consumer
curl -X POST http://127.0.0.1:8080/v1/claims/work/reconcile
curl http://127.0.0.1:8080/v1/claims/work/binding
```

A fresh topology as shown above binds `work` to `s-ready`. Configure is a sequence of idempotent registration calls. It names the first failed call and the calls already applied so it can be rerun after correcting configuration. The plan view reports a point-in-time decision and revision. A subsequent reconcile reevaluates live capacity.

```sh
./volumekite connect -volume s-ready -node worker-a -session ./worker-a.json
printf 'persisted bytes' > input
./volumekite write -session ./worker-a.json -file input
./volumekite connect -volume s-ready -node worker-b -previous ./worker-a.json -session ./worker-b.json
./volumekite read -session ./worker-b.json -file output -length 15
cmp input output
curl -X POST http://127.0.0.1:8080/v1/claims/work/release
```

The previous attachment can no longer read or write after handoff. Client transfers larger than 1 MiB use multiple individually fenced requests. A failed multi-request write reports the confirmed prefix. Reads publish the local output only after all chunks succeed. Session files contain credentials and are written with mode 0600.

Run the complete example in a fresh fixture with Python 3.

```sh
python3 examples/demo.py ./volumekite
go test -run '^$' -bench 'Benchmark(StaticPlacement|CapacityView|AttachedRead)$' -benchtime=200ms -benchmem ./...
```

## Placement and reclaim

- A storage class chooses `Immediate` or `WaitForConsumer`, its allowed zones, dynamic provisioning permission, and `Delete` or `Retain`. Static inventory participates in both binding modes.
- Provisioning prefers the smallest compatible free static volume and then its stable ID. Dynamic provisioning uses the pool with the most available bytes and breaks ties by zone and pool name. A reserved dynamic plan counts against free capacity before the file is created. The background queue processes pending claims in submission order.
- Handing a volume to another node in the same zone requires the current attachment credential. Old requests are fenced by both the ledger and the physical marker. A same-node attach can recover the current credential for the trusted operator. Detach requires that credential.
- `Delete` removes device files and returns pool capacity. The controller keeps binding and operation receipts for lookup. `Retain` leaves the device, its bytes and its capacity charge in place. Released attachments are fenced for both policies.
- Every Create and Delete is recorded as a **versioned receipt** (`version: 2`) that binds the original request (`action`, `device`, and create `bytes`) to the physical result returned by the device driver. The flat v1 `deviceReceipts` record is retained unchanged, so `GET /v1/device-receipts/{key}` keeps returning the original operation result for old and new keys alike. A same-key retry carrying an equivalent request reuses the stored result and performs no device action; a same-key request with a different operation or parameters fails with `409 conflict` before any device action. Each operation key has exactly one valid versioned receipt.
- The controller serializes lifecycle mutations and waits for admitted I/O to drain before mutation. A workspace has one controller owner. Startup resumes committed pending intents. The recovery route also permits operator-driven retries. Recovery can report an individual device failure while continuing other pending operations.

## HTTP routes

Writes accepting objects use `application/json`. A path name can also be included in the body if it agrees with the path. A successful binary write returns 204. Request failures have a structured code and message. All paths below are under `/v1`.

| Method and path | Action or input |
|---|---|
| `PUT /nodes/{name}` | Register a node with its zone |
| `PUT /pools/{name}` | Register inventory with zone and positive byte capacity |
| `PUT /classes/{name}` | Register a class with binding mode, reclaim policy, provision flag and optional zones |
| `PUT /static-volumes/{name}` | Register a managed static device using class, pool and bytes |
| `PUT /claims/{name}` | Submit class and requested bytes |
| `PUT /claims/{name}/consumer` | Set the consumer node |
| `GET /claims`, `GET /claims/{name}`, `GET /claims/{name}/plan` | Read claim state and preview placement |
| `POST /claims/{name}/reconcile`, `POST /claims/{name}/release` | Advance one claim or start and complete reclaim |
| `GET /claims/{name}/binding`, `GET /claims/{name}/reclaim` | Get published binding or release receipts |
| `GET /volumes`, `GET /volumes/{name}` | Inspect phase, pending and active epoch without attachment credentials |
| `POST /volumes/{name}/attach`, `POST /volumes/{name}/detach` | Attach with node and optional previous credential, or detach with node, epoch and token |
| `GET /volumes/{name}/data?offset=0&length=12` | Read a byte range |
| `PUT /volumes/{name}/data?offset=0` | Write octet-stream bytes |
| `GET /device-receipts/{key}` | Inspect the flat v1 physical operation receipt (original result; add `?view=versioned` for the request-bound envelope) |
| `GET /versioned-receipts/{key}`, `GET /operation-receipts/{key}` | Inspect the versioned receipt binding the original Create/Delete request to its physical result |
| `PUT|POST /device-operations/{key}`, `PUT|POST /operations/{key}` | Submit a `Create` (`action`,`device`,`bytes`) or `Delete` (`action`,`device`) under an idempotency key; equivalent retries replay the receipt, mismatched requests return `409 conflict` without a device action |
| `GET /status`, `GET /topology?zone=east`, `GET /events?after=0` | Inspect metrics, topology and bounded event history |
| `POST /tick`, `POST /recover` | Reconcile the queue or resume only durable operations |

Data requests use the `VolumeKite-Node` and `VolumeKite-Epoch` headers and `Authorization: VolumeKite <token>`. Both reads and writes use zero-based, half-open byte ranges and limit each request to 1 MiB. Where the driver reports an I/O failure, a write may have reached the device before the failure. A replay of the same bytes to the same admitted range is safe.

## State and recovery

The controller writes `state.v1.json` atomically. Device directories under `devices/` contain metadata, a sparse `data.bin`, and an attachment marker once it has been used. The state file stores credentials for live and pending attachments. Keep it together with the matching device directory and private controller lock when copying a stopped fixture. An attach marker update or device creation can become durable before its ledger receipt. A restart reads the original v1 intent and completes the corresponding operation against the same device.

On open, the ledger runs an idempotent receipt upgrade: every legacy v1 Create/Delete `deviceReceipts` entry is copied into `versionedReceipts` as a versioned receipt that binds the request reconstructed from the receipt to the same physical result. The upgrade is one atomic transaction (`receipt.upgrade`); if the process is interrupted before the commit (for example with `-fault ledger.before.receipt.upgrade:1:exit`), the file stays at the previous snapshot and the next open resumes the same pass. Already upgraded keys are skipped, so an interrupted or repeated upgrade never produces a second receipt for a completed operation. New Create/Delete operations write the versioned binding together with the v1 physical receipt and are gated by the same key semantics before touching the device. The read-only `verify-v1` and `inspect` commands decode the native v1 file without running the upgrade.

```sh
./volumekite verify-v1 -file ./state/state.v1.json
./volumekite inspect -state ./state
```

The first command decodes the native v1 file. The second compares the stopped ledger and device tree and distinguishes legal intermediate states from mismatches. It takes a shared lock and fails if a controller owns the workspace.

The server accepts a repeatable fixture control `-fault point:occurrence:error|exit`. For example, `-fault driver.after.create:1:exit` exits with code 86 after the first real device creation. Checkpoints include `driver.before.create`, `driver.after.attach`, `driver.after.delete`, `ledger.before.attach.publish`, `ledger.before.receipt.upgrade`, and `ledger.before.operation.create|delete`. An error action returns a recoverable error and leaves any already durable facts intact. Configure these switches only for isolated fixture workspaces.
