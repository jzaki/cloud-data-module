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
  module's public API and the only place that calls `modules()`. Publishes
  ops over `delivery_module`'s **reliable channels**, using the channel's
  content topic as its channel id so channel ids agree across peers without
  extra coordination and inbound routing (regular ops vs snapshot-pointer
  control messages, by topic shape) works the same on either path. Falls
  back to plain `send`/`subscribe` when `channelCreate` fails, which is what
  a kernel-only delivery node does. Also wires `storage_module`'s
  upload/download progress events for the periodic snapshot-then-CID-pointer
  durability bridge.

## Public API

```
init(dataDir, peerId)                       -> bool
declareSchema(collectionId, schemaJson)      -> StdLogosResult
put(collectionId, docId, json)               -> StdLogosResult   // optimistic local write
get(collectionId, docId)                     -> StdLogosResult
query(collectionId, filterJson)               -> StdLogosResult   // field-equality filter over materialized_json
remove(collectionId, docId)                   -> StdLogosResult   // CRDT tombstone, not a hard delete
subscribe(collectionId, docId)                -> StdLogosResult
setStorePeer(peerAddr)                        -> StdLogosResult   // store peer for cold-start backfill; off by default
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
