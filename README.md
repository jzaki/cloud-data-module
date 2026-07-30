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

## Node lifecycle

`delivery_module` and `storage_module` are shared singletons across a
Basecamp install, and the two differ in who's expected to bring their node
up:

- **`storage_module`** (and blockchain modules) are expected to be loaded
  and started by the *user*, via that module's own UI app. This module
  never calls `storage_module`'s `createNode`/`start` — only
  `upload*`/`download*` — and assumes a storage node is already up rather
  than starting one on the user's behalf.
- **`delivery_module`** is different: `init()` calls
  `ensureDeliveryNodeStarted()` (see `cloud_data_module_plugin.cpp`), which
  checks whether a node already exists by attempting `createNode()` itself.
  If `createNode()` succeeds, this module owns the node and also calls
  `start()`. If it fails with `"Context already initialized"`,
  some other already-loaded module owns the node, so `start()` is *not*
  called — starting a node you don't own isn't safe (`start()` has no
  duplicate-start guard the way `createNode()` does). Any other
  `createNode()` failure (bad config, etc.) is otherwise ignored: this
  can't fail `init()`, since sync is best-effort and local
  `put`/`get`/`query`/`remove` never touch the network regardless of
  whether a delivery node is up.

  Note that `logos-chat-module`'s `start_delivery_bootstrap` (in
  `rust-lib/src/actions.rs`) does *not* do this check — it calls
  `createNode`/`start` unconditionally, with its own
  `TODO: delivery_module's lifecycle should be owned by the host, not the
  consumer` acknowledging the gap. If `cloud_data_module` and
  `logos-chat-module` are ever loaded together, whichever one's
  `createNode()` runs first wins; the other's `createNode()` fails
  harmlessly (for this module) or, for chat_module, is not itself
  guarded against that failure.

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
