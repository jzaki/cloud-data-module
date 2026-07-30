# cloud-data-module

A Logos Core module that gives Logos apps a familiar CRUD/local-first data
interface (`put`/`get`/`query`/`subscribe`) backed by CRDT merge semantics,
built on top of `delivery_module` (p2p transport) and `storage_module`
(durable blob storage). See [PLAN.md](PLAN.md) for the full design
rationale, including why the CRDT layer is hand-rolled rather than built on
Automerge/Yrs, and the trade-offs that decision carries.

## Architecture

- **`src/hlc.{h,cpp}`** — a Hybrid Logical Clock: physical time plus a
  logical counter, with `(hlc, peer_id)` as the deterministic tiebreak used
  everywhere two concurrent writes need a total order.
- **`src/crdt.{h,cpp}`** — the three hand-rolled CRDT types (LWW-Register,
  OR-Set, PN-Counter) and `CrdtDocument`, which merges them into a flat
  per-field document. Every op is idempotent by `opId`, so it's safe to
  apply out of order or more than once — there is no stateful per-peer sync
  handshake anywhere in this module.
- **`src/store.{h,cpp}`** — the embedded SQLite-backed local store
  (`oplog`/`documents`/`outbox`/`subscriptions`, plus a `peer_sequence`
  table for restart-safe op/tag ids). Reads are always served from
  `documents.materialized_json`; `oplog` is authoritative and replayable.
- **`src/sync_engine.{h,cpp}`** — pure protocol logic: LIP-23 content-topic
  derivation (bucketed by a stable hash of `doc_id`, per the
  [content-topics privacy guidance](https://docs.logos.co/messaging/concepts/content-topics))
  and the JSON wire format for a `CrdtOp`. Has no dependency on
  `LogosModuleContext`.
- **`src/cloud_data_module_plugin.{h,cpp}`** — `CloudDataModuleImpl`, the
  module's public API and the only place that calls `modules()`. Wires
  `delivery_module`'s `messageReceived` (routing regular ops vs
  snapshot-pointer control messages by topic shape) and `storage_module`'s
  upload/download progress events for the periodic
  snapshot-then-CID-pointer durability bridge.

## Public API

```
init(dataDir, peerId)                       -> bool
declareSchema(collectionId, schemaJson)      -> StdLogosResult
put(collectionId, docId, json)               -> StdLogosResult   // optimistic local write
get(collectionId, docId)                     -> StdLogosResult
query(collectionId, filterJson)               -> StdLogosResult   // field-equality filter over materialized_json
remove(collectionId, docId)                   -> StdLogosResult   // CRDT tombstone, not a hard delete
subscribe(collectionId, docId)                -> StdLogosResult
logos_events:
  documentChanged(collectionId, docId, json, origin)   // origin: "local" | "remote"
```

Per-field CRDT type is inferred at `put()` time from the JSON value's shape
(a JSON array infers OR-Set with put()-based whole-array replace semantics;
a `{"$counterDelta": N}` object infers a PN-Counter delta; anything else
infers LWW-Register) unless pinned ahead of time with `declareSchema()` —
see the Doxygen comments in `src/cloud_data_module_plugin.h` for the full
contract of each method.

## Node lifecycle is out of scope

`delivery_module` and `storage_module` are shared singletons across a
Basecamp install. This module never calls their `createNode`/`start` — only
`subscribe`/`send`/`upload*`/`download*`. Some other module or the hosting
app is expected to have already created and started both nodes; local
`put`/`get`/`query`/`remove` work regardless (they never touch the
network), but sync and durability calls will simply fail until a node is
up.

**As of this writing, no host actually does that bootstrap yet.**
`logos-basecamp` auto-loads only `package_manager` at startup (see its
`docs/spec.md`) — nothing calls `delivery_module`/`storage_module`'s
`createNode`/`start` for you. In practice, whichever consumer currently
wants the network bootstraps it itself: `logos-chat-module`'s
`start_delivery_bootstrap` (`rust-lib/src/actions.rs`) calls
`delivery_module.createNode()` then `.start()` on init, with an explicit
`// TODO: delivery_module's lifecycle should be owned by the host, not the
consumer` — because `createNode` rejects duplicates and `start` isn't
idempotent, so **two self-bootstrapping consumers loaded together can't
coexist**; only one caller's `createNode`/`start` will succeed. Until the
host owns this, an app embedding `cloud_data_module` for real (non-local)
sync needs to either be the one module that bootstraps `delivery_module`/
`storage_module`, or confirm whatever else is loaded alongside it already
has.

## Known limitations (v1)

- **No op authenticity.** Anyone subscribed to a doc's bucket topic can
  publish a forged op for any `doc_id` in that bucket — there is no
  signing yet. This is a real gap distinct from the payload
  *confidentiality* gap already flagged as deferred in PLAN.md.
- **OR-Set tombstones are never garbage-collected.** They must be pruned
  once every peer has observed them (causal stability) or the set grows
  unbounded — flagged in PLAN.md as a real task, not solved here.
- **Snapshots are single-chunk.** The durability bridge uploads a
  document's full op history as one `uploadChunk()` call; a document whose
  history outgrows what a single chunk can carry needs real multi-chunk
  streaming, not implemented yet.
- **No outbox retry loop.** `outbox` rows are recorded on every broadcast,
  but nothing currently re-drives a `pending` row after a failed
  `delivery_module.send()`.

## Build & test

```bash
nix build                    # build the module
nix build .#unit-tests -L    # run unit tests
nix flake check -L           # all checks
```

The CMake build needs `LOGOS_MODULE_BUILDER_ROOT` set (provided by the Nix
build via `logos-module-builder`).
