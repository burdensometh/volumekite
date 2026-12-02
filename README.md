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
- The controller serializes lifecycle mutations and waits for admitted I/O to drain before mutation. A workspace has one controller owner. Startup resumes committed pending intents. The recovery route also permits operator-driven retries. Recovery can report an individual device failure while continuing other pending operations.

## Offline expansion

A bound volume can be grown only while detached: an attached volume, an in-flight attachment transition, or a reclaiming volume all reject the request. `POST /v1/volumes/{name}/expand` takes the new total size, which must be larger than the current size and fit in the pool's free capacity.

Expansion is a two-phase durable operation. The controller first commits an `ExpandIntent` that reserves the byte delta against the pool (the volume's existing charge stays in use, so only the difference is added). It then grows the sparse device file with `truncate` and atomically rewrites the device layout, and finally publishes an `Expand` device receipt, the new volume size, and an updated binding receipt. Original bytes are retained and the extended range reads back as zero.

While the intent is pending, new attachments and reclaim requests are refused, and a second expansion with a different target is rejected; repeating the same request resumes the same operation. On restart the recovery loop replays the pending intent. If the device file already reached the target length before the ledger published, the replay recognizes that state, rewrites only the layout, and completes the same expansion with the same key. `inspect` accepts this intermediate state: an expanding device may match either the ledger's current size or the pending target size.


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
| `POST /volumes/{name}/expand` | Offline-grow a detached volume to a new total byte size |
| `GET /volumes/{name}/data?offset=0&length=12` | Read a byte range |
| `PUT /volumes/{name}/data?offset=0` | Write octet-stream bytes |
| `GET /device-receipts/{key}` | Inspect a physical operation receipt |
| `GET /status`, `GET /topology?zone=east`, `GET /events?after=0` | Inspect metrics, topology and bounded event history |
| `POST /tick`, `POST /recover` | Reconcile the queue or resume only durable operations |

Data requests use the `VolumeKite-Node` and `VolumeKite-Epoch` headers and `Authorization: VolumeKite <token>`. Both reads and writes use zero-based, half-open byte ranges and limit each request to 1 MiB. Where the driver reports an I/O failure, a write may have reached the device before the failure. A replay of the same bytes to the same admitted range is safe.

## State and recovery

The controller writes `state.v1.json` atomically. Device directories under `devices/` contain metadata, a sparse `data.bin`, and an attachment marker once it has been used. The state file stores credentials for live and pending attachments. Keep it together with the matching device directory and private controller lock when copying a stopped fixture. An attach marker update or device creation can become durable before its ledger receipt. A restart reads the original v1 intent and completes the corresponding operation against the same device.

```sh
./volumekite verify-v1 -file ./state/state.v1.json
./volumekite inspect -state ./state
```

The first command decodes the native v1 file. The second compares the stopped ledger and device tree and distinguishes legal intermediate states from mismatches. It takes a shared lock and fails if a controller owns the workspace.

The server accepts a repeatable fixture control `-fault point:occurrence:error|exit`. For example, `-fault driver.after.create:1:exit` exits with code 86 after the first real device creation. Checkpoints include `driver.before.create`, `driver.after.attach`, `driver.before.expand`, `driver.after.expand`, `driver.after.delete`, and `ledger.before.attach.publish`. An error action returns a recoverable error and leaves any already durable facts intact. Configure these switches only for isolated fixture workspaces.
