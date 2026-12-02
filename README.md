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

- A storage class chooses `Immediate` or `WaitForConsumer`, its allowed zones, dynamic provisioning permission, and `Delete` or `Retain`. Static inventory participates in both binding modes. A class may additionally select thin provisioning with `thin: true`.
- Provisioning prefers the smallest compatible free static volume and then its stable ID. Dynamic provisioning uses the pool with the most available bytes and breaks ties by zone and pool name. A reserved dynamic plan counts against free capacity before the file is created. The background queue processes pending claims in submission order.
- Thick volumes reserve and are billed for their full logical size at bind time. **Thin volumes may declare a logical size larger than the pool's free physical bytes.** They reserve nothing up front and consume one 4096-byte block from the pool only when a write first touches that block. Reads of never-written areas return zeros, writes past the logical size are rejected, and rewriting an already allocated block never bills the pool again. Capacity views report both the physical `used`/`free` and the oversubscribed `logical` total; logical oversubscription never invents physical capacity, and a first write a pool cannot fund fails whole with a `capacity` error and leaves no partial charge or half data.
- TRIM (`POST /v1/volumes/{name}/trim`) deallocates whole blocks fully inside the requested range that this volume still references, punching them from the sparse data file and returning their pool charge. Partially covered edge blocks keep their data, and trimming one volume never releases capacity backing another. A trim is a fenced attachment operation and is refused for thick volumes.
- Handing a volume to another node in the same zone requires the current attachment credential. Old requests are fenced by both the ledger and the physical marker. A same-node attach can recover the current credential for the trusted operator. Detach requires that credential.
- `Delete` removes device files and returns pool capacity (the physical charge for a thin volume, its full size for a thick one). The controller keeps binding and operation receipts for lookup. `Retain` leaves the device, its bytes and its capacity charge in place. Released attachments are fenced for both policies. Pre-existing thick volumes keep their original full-size accounting forever; thin mode is fixed at provisioning time and never flips on an existing device.
- The controller serializes lifecycle mutations and waits for admitted I/O to drain before mutation. Thin writes take the same lifecycle gate so the block reservation decision and the device allocation are one serialized ordering. A workspace has one controller owner. On startup the controller reconciles every thin volume's ledger charge against the device allocation bitmap, healing only the safe crash direction (a reservation that never reached the bitmap); attachment handoff, deletion and reopen each cross-check both the logical size and the physical allocation. Recovery can report an individual device failure while continuing other pending operations.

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
| `GET /volumes/{name}/data?offset=0&length=12` | Read a byte range; unwritten thin areas read as zeros |
| `PUT /volumes/{name}/data?offset=0` | Write octet-stream bytes; thin first writes fund blocks atomically |
| `POST /volumes/{name}/trim?offset=0&length=4096` | TRIM whole interior blocks of a thin volume |
| `GET /device-receipts/{key}` | Inspect a physical operation receipt |
| `GET /status`, `GET /topology?zone=east`, `GET /events?after=0` | Inspect metrics, topology and bounded event history |
| `POST /tick`, `POST /recover` | Reconcile the queue or resume only durable operations |

Data requests use the `VolumeKite-Node` and `VolumeKite-Epoch` headers and `Authorization: VolumeKite <token>`. Both reads and writes use zero-based, half-open byte ranges and limit each request to 1 MiB. Where the driver reports an I/O failure, a write may have reached the device before the failure. A replay of the same bytes to the same admitted range is safe.

## State and recovery

The controller writes `state.v1.json` atomically. Device directories under `devices/` contain metadata, a sparse `data.bin`, an attachment marker once it has been used, and an `allocation.bitmap` for thin devices (one bit per 4096-byte block, atomically replaced on every allocation or TRIM). The state file stores credentials for live and pending attachments plus the thin block list behind each physical charge. Keep it together with the matching device directory and private controller lock when copying a stopped fixture. An attach marker update or device creation can become durable before its ledger receipt. A restart reads the original v1 intent and completes the corresponding operation against the same device, then reconciles thin charges against the surviving bitmaps.

```sh
./volumekite verify-v1 -file ./state/state.v1.json
./volumekite inspect -state ./state
```

The first command decodes the native v1 file. The second compares the stopped ledger and device tree and distinguishes legal intermediate states from mismatches. It takes a shared lock and fails if a controller owns the workspace.

The server accepts a repeatable fixture control `-fault point:occurrence:error|exit`. For example, `-fault driver.after.create:1:exit` exits with code 86 after the first real device creation. Checkpoints include `driver.before.create`, `driver.after.attach`, `driver.after.delete`, `driver.before.trim`, `driver.after.write` and `ledger.before.attach.publish`. Thin-write faults exercise the reserve-before-write ordering: an injected `driver.before.write` failure triggers a `thin.refund`, proving a failed write nets zero pool bytes. An error action returns a recoverable error and leaves any already durable facts intact. Configure these switches only for isolated fixture workspaces.
