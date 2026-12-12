# Coordinator trace conformance

![R clients send RPCs to a real ducknng service. Observed states and the Tarshare model feed a replay checker. SQL mutants provide negative controls.](../../man/figures/conformance.svg)

## Contract

The gate checks concrete R-client schedules against the transition relation in [`Tarshare.tla`](../spec/Tarshare.tla).

The test client uses the installed tarshare transport, serialization helpers, retention API, and collection API. It sends real RPCs to a ducknng service. The service runs the production SQL methods against a temporary DuckDB database and local blob store.

Each trace must have an execution admitted by the model. The replay module imports the model with `EXTENDS Tarshare`. It does not implement a second transition system in R.

## Abstraction map

| Concrete observation | Model variable |
| --- | --- |
| Run state; an absent row means empty | `run_state` |
| Published artifact ID, mapped by content hash | `actions` |
| Artifact rows whose files exist and pass SHA-256 verification | `committed` |
| Lease pipe mapped to its client, with the lease epoch equal to the run and client tokens | `lease` |
| Run epoch; retain the last observed epoch while the row is absent | `epoch` |
| Owner/key rows | `pins` |
| Read-hold rows, mapped to client and artifact | `read_holds` |
| Upload-hold rows, mapped to client and artifact | `upload_holds` |
| Validity of each client connection | `conn` |
| Tokens, values, and replies held by the test client | `held_epoch`, `result`, `want`, `delivered` |

Snapshots read all metadata tables in one transaction. File verification makes a missing physical object visible to the checker even if an artifact row remains.

One collect RPC implements two model actions: `GCIndex` and `GCSweep`, in that order. Both actions share one implementation transaction. The intermediate model state has no observation. The checker constrains the endpoint to the concrete post-collection snapshot.

After a disconnect, the driver waits for the pipe-close hook to release leases and holds. The snapshot after cleanup checks the quiescent `Blip` transition, not hook latency.

## Fencing lifetime

A durable coordinator-wide sequence supplies fencing tokens. Run collection cannot delete the sequence. A missing sequence starts above all epochs in stored run rows.

Tokens are opaque and can have gaps. Metadata JSON uses 17-digit precision. The maximum token is `2^53 - 1`, which supports exact R and JSON transport. Exhaustion raises an error and rolls back the operation. Tokens do not wrap.

The isolated one-key schedules have no other token consumers, so their concrete epochs directly represent model generations. The regression tests also exercise interleaved keys and restart persistence. The bounded model gate does not cover those multi-key histories.

## Bounded schedules

The first slice uses one key, one retention owner, three clients, two possible artifact values, and zero checkpoints:

- Concurrent claims, publication, a cache hit, pin release, collection during a read, and collection after the read finishes.
- Collection between upload completion and publication.
- Disconnect, reconnect, lease takeover, and rejection of the stale publisher.
- Collection of a published run followed by a fresh claim of the same key.

These schedules cover coordinator operations and their R transport. They do not establish conformance of AST identity, arbitrary user evaluation, checkpoint replay, serializers, timers, cancellation, S3, or all concurrent histories. They do not prove liveness for every production workload.

## Implementation negative controls

The gate changes the registered SQL. The model, observations, and checker stay the same:

| SQL mutation | Required rejection |
| --- | --- |
| Exclude read holds from GC references | `GCSweep` while a client holds a read |
| Exclude upload holds from GC references | `GCSweep` before publication |
| Remove publication's lease/epoch guard and owner-pipe update guard | Stale `Publish` after takeover |
| Allocate epochs from evictable run rows | `Claim` after run collection |

Each mutant trace ends at its required rejection boundary. Every preceding observation must have a model execution. The gate requires that boundary to be the first rejected observation, with no driver errors.

An R error, failed install, TLC parse failure, or unexpected model invariant failure does not count as a killed mutant. Oracle controls inject invalid SQL, an incorrect claim reply, and an inconsistent lease epoch. Each control must fail without mutant credit. The oracle clears its manifest before each subprocess and requires fresh output. A stale-evidence check verifies this requirement.

## Run the gate

Use Linux with R, Java, curl, `sha256sum`, and the package's R dependencies installed:

```sh
sh design/conformance/check.sh /tmp/tarshare-conformance-evidence
```

The wrapper verifies the SHA-256 of the pinned TLC 2.19 release. It installs the candidate package into an isolated library and executes the schedules and controls. Set `TLA2TOOLS` to use a cached copy of that pinned JAR.

The checker compares every top-level R function's formals and body with the loaded namespace. It also checks package constants. A stale installed package is an error. Source hashes are checked before and after the run.

Evidence includes RPC receipts, database snapshots, artifact hashes, registered SQL, replay modules, TLC logs, and the shortest rejected observation prefix. Manifests identify the source revision, exact source hashes, loaded R package paths and versions, package runtime hash, and TLC hash.

TLC searches for an execution that matches the trace. A witness violates the replay module's `NoCompleteTrace` reachability invariant. The gate treats that named witness as acceptance. A model invariant failure or tool error is not acceptance.

A successful gate is bounded executable conformance evidence. It is not a formal refinement proof of the complete R package.
