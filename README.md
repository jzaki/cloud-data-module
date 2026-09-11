# cloud-data-module

A Logos Core module that gives Logos apps a familiar CRUD/local-first data
interface (`put`/`get`/`query`/`subscribe`) backed by CRDT merge semantics,
built on top of `delivery_module` (p2p transport) and `storage_module`
(durable blob storage). See [PLAN.md](PLAN.md) for the full design
rationale, including why the CRDT layer is hand-rolled rather than built on
Automerge/Yrs, and the trade-offs that decision carries.

## Architecture

The tree is split in two: a framework-agnostic engine library under `lib/`,
and the thin Logos module that wraps it under `src/`. The split exists so
another module with the same `delivery_module`/`storage_module` dependencies
can embed the engine under its own identity (see [Reusing the engine](#reusing-the-engine)).

### `lib/` — `cloud_data_core`, the engine

An ordinary internal CMake static library (`lib/CMakeLists.txt`), linking
nothing from the Logos SDK.

- **`hlc.{h,cpp}`** — a Hybrid Logical Clock: physical time plus a
  logical counter, with `(hlc, peer_id)` as the deterministic tiebreak used
  everywhere two concurrent writes need a total order.
- **`crdt.{h,cpp}`** — the three hand-rolled CRDT types (LWW-Register,
  OR-Set, PN-Counter) and `CrdtDocument`, which merges them into a flat
  per-field document. Every op is idempotent by `opId`, so it's safe to
  apply out of order or more than once — there is no stateful per-peer sync
  handshake anywhere in this module.
- **`store.{h,cpp}`** — the embedded SQLite-backed local store
  (`oplog`/`documents`/`outbox`/`subscriptions`, plus a `peer_sequence`
  table for restart-safe op/tag ids). Reads are always served from
  `documents.materialized_json`; `oplog` is authoritative and replayable.
- **`sync_engine.{h,cpp}`** — pure protocol logic: LIP-23 content-topic
  derivation (bucketed by a stable hash of `doc_id`, per the
  [content-topics privacy guidance](https://docs.logos.co/messaging/concepts/content-topics))
  and the JSON wire format for a `CrdtOp`. Free functions only, no state.
- **`transport.h` / `blob_store.h`** — the two abstract interfaces the
  embedding module supplies adapters for. Both are outbound-only and speak
  raw bytes: inbound delivery is not modelled as an interface callback,
  because `delivery_module`'s `messageReceived` and `storage_module`'s
  progress events are node-wide firehoses, not per-call callbacks. The
  embedding module feeds those events straight into `CloudDataEngine`.
- **`engine.{h,cpp}`** — `CloudDataEngine`, which owns the store and the
  clock and orchestrates everything else: CRUD, the outbox and its
  opportunistic flush, cold-start backfill, and the periodic
  snapshot-then-CID-pointer durability bridge. It also owns the
  transport *policy* — publish over a `delivery_module` **reliable
  channel**, using the content topic as the channel id so channel ids agree
  across peers without extra coordination, and latch back to plain
  `send`/`subscribe` once `channelCreate` fails, which is what a kernel-only
  delivery node does. Inbound routing (regular ops vs snapshot-pointer
  control messages, by topic shape) is identical on either path. That policy
  lives here rather than in the adapter because every module embedding this
  library talks to the same `delivery_module` and would otherwise repeat it
  verbatim.

### `src/` — the Logos module wrapper

Exactly the Logos-framework glue, and nothing else.

- **`cloud_data_module_plugin.{h,cpp}`** — `CloudDataModuleImpl`, the
  module's public API: `LogosModuleContext`, `EngineResult` →
  `StdLogosResult` translation, the `documentChanged` `logos_event`, the
  `onContextReady()` event wiring, and delivery-node lifecycle (see below).
  Each public method is a one-line delegation to the engine.
- **`delivery_module_transport.{h,cpp}`** / **`storage_module_blob_store.{h,cpp}`**
  — the two adapters implementing `Transport` / `BlobStore` against
  `modules().delivery_module` and `modules().storage_module`. Each method is
  a 1:1 forwarder; what the adapters *do* own is their dependency's wire
  format — `channelExists()`'s verbatim `"true"`/`"false"` string, the
  `storeQuery` envelope, and the JSON-plus-base64 encoding of
  `storage_module`'s three progress/completion events.
- **`base64.{h,cpp}`** — a minimal RFC 4648 decoder shared by both
  adapters. In `src/` rather than `lib/` deliberately: it exists because
  both dependencies base64-encode payloads on the wire, which is
  module-specific wire-format knowledge, not something the engine carries.

## Public API

```
init(dataDir, peerId)                   -> bool
declareSchema(collectionId, schemaJson) -> StdLogosResult   // pin per-field CRDT types
put(collectionId, docId, json)          -> StdLogosResult   // optimistic local write
get(collectionId, docId)                -> StdLogosResult
query(collectionId, filterJson)         -> StdLogosResult   // field-equality filter over materialized_json
remove(collectionId, docId)             -> StdLogosResult   // CRDT tombstone, not a hard delete
subscribe(collectionId, docId)          -> StdLogosResult
setStorePeer(peerAddr)                  -> StdLogosResult   // store peer for cold-start backfill; off by default
moduleVersion()                         -> string          // as declared in metadata.json
logos_events:
  documentChanged(collectionId, docId, json, origin)   // origin: "local" | "remote"
```

Per-field CRDT type is inferred at `put()` time from the JSON value's shape
(a JSON array infers OR-Set with put()-based whole-array replace semantics;
a `{"$counterDelta": N}` object infers a PN-Counter delta; anything else
infers LWW-Register) unless pinned ahead of time with `declareSchema()` —
see the Doxygen comments in `src/cloud_data_module_plugin.h` for the full
contract of each method.

## Reusing the engine

Everything except the Logos glue lives in `cloud_data_core`, so a different
module with the same `delivery_module`/`storage_module` dependencies can
embed the engine rather than fork it. What it has to supply:

1. A `cloud_data_core::EngineConfig` with its own `appName` — that string is
   the LIP-23 content-topic app segment, so it is what keeps two embedders'
   topics from colliding. This module passes `"cloud-data"`. The remaining
   fields (`topicVersion`, `snapshotOpThreshold`, `storageChunkSize`,
   `storeQueryTimeoutMs`) have working defaults.
2. A `Transport` and a `BlobStore` implementation. Against these same two
   dependencies, `src/delivery_module_transport.*` and
   `src/storage_module_blob_store.*` can be reused as-is; against different
   ones, they are the reference for what an adapter owes the engine.
3. Event wiring: forward the transport's inbound messages to
   `handleIncomingMessage()`, its send outcomes to `onOutboxResolved()`, and
   the blob store's progress/completion events to the three `onBlob*()`
   methods. `CloudDataModuleImpl::onContextReady()` is the worked example.
4. A `setOnDocumentChanged()` callback, which is where the engine reports
   every materialized-state change for the embedder to re-emit as its own
   event.

The engine deliberately does *not* take on node lifecycle — bringing up a
`delivery_module` node is the embedder's call, and stays in the wrapper (see
below).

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
  That call passes `{"mode":"Edge"}` — the *layered* config shape. This
  matters: since delivery v0.2.0 only layered configs get the structured
  defaults (ephemeral p2p ports and the host's per-instance
  `localStoragePath`), and any bare `WakuNodeConf` key at the top level
  (`logLevel`, `tcpPort`, `relay`, …) reclassifies the whole config as the
  legacy flat shape, which binds upstream's fixed default ports instead.
  Tuning belongs inside `messagingOverrides`/`channelsOverrides`/`kernelConf`.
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
- **Snapshot op counter is not persisted.** `snapshotOpCount_` lives in
  memory; a restart resets every doc's count to zero, so a doc closed at
  N-1 ops needs another full `snapshotOpThreshold` ops before its first
  snapshot. Pre-restart ops are still included when a snapshot eventually
  fires (it uploads the full history), they just never trigger one.
- **Snapshots accumulate; nothing is released.** Every snapshot re-uploads
  the document's full op history, every peer snapshots on its own counter,
  and the previous CID is never tracked or dropped (PLAN.md's
  `documents.last_snapshot_cid` is not implemented). Stored bytes for a
  long-lived document therefore grow quadratically in op count. The fix is
  one of: record and release the prior CID, snapshot compacted CRDT state
  instead of raw history, or elect a single snapshotting peer.
- **Outbox retry is opportunistic, not scheduled.** `outbox` rows are now
  resolved by `delivery_module`'s `channelMessageSent`/`channelMessageError`
  (and `messageSent`/`messageError` on the fallback path), and re-issued by
  a flush at the top of `put`/`remove`/`subscribe`. That means an idle
  writer never retries: this module has no event loop of its own, and a
  background thread was judged a bigger change than the gap warrants.
- **Cold-start backfill is off unless a store peer is supplied.**
  `setStorePeer()` has to be told which peer to query, since
  `delivery_module` exposes no store-peer list. It also only does anything
  once the delivery node has real connectivity: the node this module
  bootstraps uses `{"mode":"Edge"}` with no preset, so it joins no network.
  `storeQuery` is additionally flagged upstream as a kernel-backed API that
  may change without a deprecation cycle, so every failure is non-fatal.

## Build & test

```bash
nix build                    # build the module
nix build .#unit-tests -L    # run unit tests   (KNOWN BROKEN, see below)
nix flake check -L           # all checks       (KNOWN BROKEN, see below)
```

`nix build` works. The two test commands do not compile, and did not before
the delivery v0.2.1 / storage v2.1.2 upgrade either — the failure is in the
build harness, not in this module's sources.

`mkLogosModuleTests.nix` does not generate dependency wrappers; it copies
each dependency's own `${dep}/include`, which is Qt-style
(`QString`/`QByteArray`). This module is std-style
(`StdLogosResult`/`std::string`) because `metadata.json` declares
`"interface": "universal"`, so every `modules().delivery_module.*` /
`modules().storage_module.*` call fails to convert. The main build does not
hit this because `logos-plugin-qt`'s `buildPlugin` *generates* the wrappers
(`api-style=lp`) instead of copying them.

The `preConfigure` hook in `flake.nix` cannot bridge it: `--general-only`
suppresses dependency-wrapper generation, and the `logos-cpp-generator` on
the test derivation's PATH has no `--api-style` flag at all. The fix belongs
upstream in `mkLogosModuleTests.nix`, which should generate dependency
wrappers in the consuming module's api style the way `buildPlugin` does.

The CMake build needs `LOGOS_MODULE_BUILDER_ROOT` set (provided by the Nix
build via `logos-module-builder`).

One wrinkle when adding a source file to `lib/src/`: it has to be listed in
**both** `lib/CMakeLists.txt` and `tests/CMakeLists.txt`. The production
build links the `cloud_data_core` library target, but `logos_test()` builds
one flat executable from `MODULE_SOURCES` and does not consume that target,
so the test target names `lib/src`'s files directly.


---

> This is an independent community project intended to demonstrate some of the capabilities and potential uses of the Logos technology stack. It has been developed independently by its contributor(s) and is not built for, on behalf of, or as part of the work of Logos or the Institute of Free Technology. It has not been reviewed, audited, approved, or endorsed by Logos or the Institute of Free Technology. The project, including its code, documentation, views, and functionality, is the sole responsibility of its contributor(s) and should not be attributed to Logos or the Institute of Free Technology.