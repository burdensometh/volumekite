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

## Snapshots

A bound volume can be snapshotted while it is attached and being written, without pausing writes or copying the whole device. A snapshot records one committed write boundary: bytes that change after the snapshot was taken live in the volume's copy-on-write pre-image store, so the snapshot keeps returning the bytes it saw and reads never tear a cross-page write. Writes are only ever made to the live volume; snapshots are read-only.

```sh
./volumekite snapshot -action create -volume d-1 -name backup
./volumekite snapshot -action attach -volume d-1 -name backup -node worker-a -session ./backup.json
./volumekite snapshot-read -session ./backup.json -name backup -offset 0 -length 4096 -file copy
```

Copy-on-write granularity is 4096 bytes. Before a live write changes any block, the pre-image of each block it touches is copied into every snapshot that has not captured it yet, made durable, and then the live bytes are overwritten. Unchanged blocks are shared between the volume and every snapshot, so a snapshot costs O(bytes changed since it was taken), not O(volume). Cross-page and multi-page writes preserve every block they straddle, so a snapshot never observes a partial write.

- Snapshot names are unique within a volume. Re-sending a create for the same name returns the existing snapshot instead of allocating another, so a lost reply is safe to retry.
- Snapshots are read-only and independently attachable with their own epoch space; attaching one never disturbs the source volume's attachment epoch or write credentials. Reads use the same `VolumeKite-Node`, `VolumeKite-Epoch` and `Authorization` headers and the same 1 MiB request limit.
- Deleting one snapshot never affects another snapshot or the live volume, because each snapshot's pre-images live in its own directory. A snapshot that is attached must be detached first.
- A `Delete` reclaim of a bound volume waits until every snapshot referencing the volume is removed. A `Retain` reclaim keeps the snapshot bytes with the retained device.
- Snapshot state survives restart. A create is durable physically before its ledger record is published and a delete is durable in the ledger before its files are removed, so startup can finish either direction; any physical snapshot with no ledger record is swept on recovery while a referenced snapshot is never removed.

## Placement and reclaim

- A storage class chooses `Immediate` or `WaitForConsumer`, its allowed zones, dynamic provisioning permission, and `Delete` or `Retain`. Static inventory participates in both binding modes.
- Provisioning prefers the smallest compatible free static volume and then its stable ID. Dynamic provisioning uses the pool with the most available bytes and breaks ties by zone and pool name. A reserved dynamic plan counts against free capacity before the file is created. The background queue processes pending claims in submission order.
- Handing a volume to another node in the same zone requires the current attachment credential. Old requests are fenced by both the ledger and the physical marker. A same-node attach can recover the current credential for the trusted operator. Detach requires that credential.
- `Delete` removes device files and returns pool capacity. The controller keeps binding and operation receipts for lookup. `Retain` leaves the device, its bytes and its capacity charge in place. Released attachments are fenced for both policies.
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
| `GET /snapshots`, `GET /volumes/{name}/snapshots` | List snapshots |
| `PUT /volumes/{name}/snapshots/{snapshot}` | Create a snapshot of a live volume (idempotent by name) |
| `GET /volumes/{name}/snapshots/{snapshot}` | Inspect one snapshot and its active reader |
| `DELETE /volumes/{name}/snapshots/{snapshot}` | Delete one snapshot (detached only) |
| `POST /volumes/{name}/snapshots/{snapshot}/attach`, `POST .../detach` | Attach a read-only reader, or detach with node, epoch and token |
| `GET /volumes/{name}/snapshots/{snapshot}/data?offset=0&length=12` | Read a snapshot byte range |
| `GET /device-receipts/{key}` | Inspect a physical operation receipt |
| `GET /status`, `GET /topology?zone=east`, `GET /events?after=0` | Inspect metrics, topology and bounded event history |
| `POST /tick`, `POST /recover` | Reconcile the queue or resume only durable operations |

Data requests use the `VolumeKite-Node` and `VolumeKite-Epoch` headers and `Authorization: VolumeKite <token>`. Both reads and writes use zero-based, half-open byte ranges and limit each request to 1 MiB. Where the driver reports an I/O failure, a write may have reached the device before the failure. A replay of the same bytes to the same admitted range is safe.

## State and recovery

The controller writes `state.v1.json` atomically. Device directories under `devices/` contain metadata, a sparse `data.bin`, and an attachment marker once it has been used. A device with snapshots also has a `snapshots/<name>/` directory holding that snapshot's pre-image blocks and coverage map. The state file stores credentials for live and pending attachments, including snapshot readers. Keep it together with the matching device directory and private controller lock when copying a stopped fixture. An attach marker update or device creation can become durable before its ledger receipt. A restart reads the original v1 intent and completes the corresponding operation against the same device.

```sh
./volumekite verify-v1 -file ./state/state.v1.json
./volumekite inspect -state ./state
```

The first command decodes the native v1 file. The second compares the stopped ledger and device tree and distinguishes legal intermediate states from mismatches. It takes a shared lock and fails if a controller owns the workspace.

The server accepts a repeatable fixture control `-fault point:occurrence:error|exit`. For example, `-fault driver.after.create:1:exit` exits with code 86 after the first real device creation. Checkpoints include `driver.before.create`, `driver.after.attach`, `driver.after.delete`, and `ledger.before.attach.publish`. An error action returns a recoverable error and leaves any already durable facts intact. Configure these switches only for isolated fixture workspaces.
