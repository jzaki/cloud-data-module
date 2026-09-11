# Cloud Data Module — design plan

## Goal

A Logos Core module that gives Logos apps a familiar CRUD/local-first data
interface (put/get/query/subscribe) backed by CRDT merge semantics, built on
top of three existing Logos modules:

- `delivery_module` — p2p pub/sub transport, no persistence
- `storage_module` — content-addressed durable blob storage, no mutable keys
- `blockchain_module` — consensus/ledger, used only as a narrow escape hatch

None of the three gives you a mutable per-document address, a query
interface, or conflict resolution. This module fills that gap.

## Why all three: storage/messaging permutations

What each simpler combination of local storage, messaging and remote
storage gives up, and why this module uses all three.

| # | Configuration | Survives app restart | Peers see live changes | Catch up on changes missed while offline | New peer bootstraps when all original peers are offline | Write while offline | Merge needed |
|---|---|---|---|---|---|---|---|
| 1 | No storage (in-memory) | no | no | no | no | n/a | no |
| 2 | Local storage only | yes | no | no | no | yes | no |
| 3 | Messaging, simple pub/sub | no | yes, while both open | no | no | no, lost | yes |
| 4 | Messaging + request/response (`storeQuery` / reliable channel) | no | yes | only what a store node caught, within its retention | only if a store node holds it | no | yes |
| 5 | Messaging + local storage | yes | yes | yes, from any online peer that has it (outbox retry) | no | yes, queued | yes |
| 6 | Messaging + remote storage | remotely only | yes | coarse: latest snapshot, up to N ops stale | yes, if a snapshot exists *and* its pointer can be found | no | yes |
| 7 | Messaging + local + remote storage (**this module**) | yes | yes | live ops + outbox + snapshot | yes | yes | yes |

1. **No storage** — every app instance is an island and forgets everything
   on close.
2. **Local only** — durable but private; two instances of the same app
   never agree.
3. **Simple messaging** — real-time only. A message sent while you're closed
   is gone; no history, no durability; with two writers you already need
   CRDT/merge semantics.
4. **Messaging + request/response** — you can ask a peer or store node for
   what you missed, but only if *it* was online to catch it and still has
   it. History is as durable as the best-connected peer's retention window.
5. **Messaging + local storage** — each peer is its own history. Offline
   writes queue (outbox) and re-broadcast; a returning peer catches up from
   any peer that's online. The gap: if every peer that has the data is
   offline, a new peer gets nothing.
6. **Messaging + remote storage** — durable and bootstrappable, but
   content-addressed storage has no mutable "latest" key, so the *pointer*
   to the newest snapshot has to travel over messaging — and a missed
   pointer message means you can't find the blob. Snapshots are also coarse
   (every N ops), so the freshest tail lives only in messages.
7. **All three** — each layer covers the other two's gap: local store =
   offline writes + own history; messaging = real-time + outbox catch-up
   from live peers; remote storage = cold bootstrap when no peer with
   history is online. Cost: three dependencies, snapshot upload
   bandwidth/accumulation, and the pointer-discovery problem from (6) still
   applies to a peer that missed the pointer.

| Layer | Responsible for | Explicitly *not* asked to do |
|---|---|---|
| Local SQLite | offline reads/writes, own op history, outbox | sharing with anyone |
| `delivery_module` | real-time propagation, catch-up from live peers, snapshot-pointer discovery | durability |
| `storage_module` | durability, cold bootstrap | mutable addressing, real-time |

## Module shape

Scaffolded as a **universal** Logos Core module (`logos-module-builder`,
`default` template — not `with-external-lib`, see CRDT decision below),
depending on `delivery_module` and `storage_module` in `metadata.json`.
`blockchain_module` is *not* a build dependency for v1 — the escape hatch
described below is deferred and would be added later if/when it's needed.

```json
{
  "name": "cloud_data_module",
  "type": "core",
  "interface": "universal",
  "main": "cloud_data_module_plugin",
  "dependencies": ["delivery_module", "storage_module"]
}
```

Internally: `CloudDataModuleImpl : public LogosModuleContext`, same
`StdLogosResult` / `logos_events:` idiom as `delivery_module` and
`storage_module`, so it composes naturally for anyone already using those.

**Amended during implementation:** everything below the Logos glue was
pulled out into `cloud_data_core`, a plain-C++ static library under `lib/`
that links nothing from the Logos SDK. `CloudDataModuleImpl` shrank to
`StdLogosResult` translation, `logos_events`, `modules()` wiring and node
lifecycle, plus two adapters implementing the library's `Transport` and
`BlobStore` interfaces against `delivery_module`/`storage_module`. The
motivation is reuse: a second module over the same two dependencies (a
forum store, say) can embed the engine under its own identity via
`cloud_data_core::EngineConfig` instead of forking it. Everything else in
this document describes the engine and is unaffected by where it lives —
see the README's Architecture section for the as-built file layout.

## CRDT decision: Option 3 — hand-rolled minimal CRDT set

Considered three options: Automerge (via `automerge-c`), Yrs/Y-CRDT (via
`yffi`), and a hand-rolled minimal set. **Decision: hand-rolled**, for v1.

Rationale:
- The stated scope is CRUD records (settings, structured app state,
  todo-like data) — not collaborative rich text or reorderable-list
  editing. A general JSON-CRDT document engine solves a bigger problem
  than the one in front of us.
- Zero FFI/ABI risk. Automerge-c and yffi are both real, live projects, but
  both require a Rust-toolchain build step in the Nix flake graph and a
  vendored C header — a legitimate pattern in this ecosystem (same shape as
  `logos-blockchain`'s `c-bindings`), but an unforced dependency if the
  problem doesn't need it yet.
- Fastest path to a working module: no `nix.external_libraries` entry, no
  cbindgen-generated header to vendor, just the plain C++ header the
  `default` scaffold template already expects.
- Matches `delivery_module`'s transport shape directly: broadcast an op,
  apply it idempotently on every subscriber. No stateful two-party sync
  protocol (like Automerge's `generate_sync_message`/`receive_sync_message`)
  to shoehorn onto a fire-and-forget pub/sub topic.

Trade-off accepted knowingly: no built-in support for concurrent ordered-list
or rich-text merge (RGA/Fugue). If that's ever needed, it's the trigger for
the Automerge upgrade path below — implementing it by hand is the wrong
place to spend engineering effort.

### CRDT types (v1)

- **LWW-Register** (per scalar field): value + Hybrid Logical Clock (HLC)
  timestamp + peer_id as tiebreaker. Concurrent writes resolve
  deterministically by `(hlc, peer_id)` ordering.
- **OR-Set** (for set-valued fields / collection membership): each add
  carries a unique tag `(peer_id, counter)`; remove records the tags it
  observed. An element is present if it has an add tag with no matching
  remove tag.
- **PN-Counter** (for numeric counters): per-peer increment/decrement
  counters, summed for the current value.
- A **document** is a flat-ish map of named fields, each independently typed
  as one of the above per the app's schema declaration. Nested documents are
  modeled as references (separate `doc_id`s), not nested CRDT structures —
  keeps the merge logic per-field and avoids needing a general recursive
  JSON-CRDT.

### Known cost carried by this choice

OR-Set tombstones must be garbage-collected explicitly once the module is
confident every peer has observed them (causal stability), or the set grows
unbounded. This is on us to implement correctly — Automerge/Yrs solve this
upstream. Flagged as a real task, not deferred silently.

## Local store

Embedded SQLite database under the module's own `data-dir` (separate from
`storage_module`'s own block-cache data dir — different concern).

```
oplog(doc_id, field, op_id, hlc, peer_id, crdt_type, op_payload, causal_deps)
documents(doc_id PK, collection, materialized_json, version, last_snapshot_cid)
outbox(request_id, content_topic, payload, status)   -- tracks broadcast results (status: pending|sent|failed)
subscriptions(content_topic, doc_id, cursor)
```

`documents.materialized_json` is the queryable projection; `oplog` is
authoritative and replayable. Reads are always served from
`materialized_json` — instant, offline-capable, no network round-trip.

## Sync engine (delivery_module bridge)

- Local write → append to `oplog` → update `materialized_json` immediately
  (optimistic) → fire local `documentChanged` event → broadcast the op via
  `modules().delivery_module.channelSend(channelId, opBytes)` on the doc's
  reliable channel, falling back to `send(contentTopic, opBytes)` when the
  node has no reliable channel manager.
- Content topic per LIP-23 format, bucketed per the content-topics privacy
  guidance (hash doc/collection id, use first bytes as bucket — don't put
  raw ids in the topic string).
- Join per collection/bucket via `channelCreate(topic, topic, peerId)` —
  the channel id *is* the content topic, so peers agree on it for free and
  inbound routing is identical on both transports — falling back to
  `subscribe(topic)`. Incoming `channelMessageReceived` (or
  `messageReceived`) events decode an op, apply it to the local CRDT state
  (idempotent by `op_id`), update `materialized_json`, fire
  `documentChanged`.
- `channelMessageSent`/`channelMessageError` (and `messageSent`/
  `messageError` on the fallback path) resolve the matching `outbox` row.
  Rows still `pending` or `failed` are re-issued by an opportunistic flush
  at the top of `put`/`remove`/`subscribe`; a re-issued row moves to the new
  request id, since `request_id` is the primary key.
- Cold start can additionally replay history with
  `storeQuery(jsonQuery, peerAddr, timeoutMs)` against a store peer supplied
  via `setStorePeer()`, complementing the snapshot-pointer bootstrap: the
  snapshot path needs some peer to have uploaded a snapshot, whereas
  `storeQuery` reads raw history.
- No stateful per-peer sync handshake — every op is self-contained and
  safe to apply out of order or more than once.
- The delivery send envelope has an `ephemeral` flag
  (`{"contentTopic","payload","ephemeral"}` — confirmed in
  `delivery_module_plugin.h`). Not used in v1 (no presence/awareness
  feature yet), but reserved as the natural place to put any future
  non-durable signal (e.g. live cursors) without polluting the durable op
  stream.

## Durability / bootstrap bridge (storage_module bridge)

- Periodically (op-count or time threshold) serialize the full CRDT state
  for a document and push it via `uploadUrl` / `uploadInit`+`uploadChunk`+
  `uploadFinalize` → CID.
- Publish a small "latest snapshot CID" pointer message on a dedicated
  control topic (`.../snapshot-ptr/proto`).
- A peer coming online (or a peer that missed history) fetches the
  snapshot via `storage_module.fetch`/`downloadToUrl` instead of replaying
  full op history over gossip, then only needs ops broadcast after that
  point.
- This is the piece that makes `delivery_module`'s lack of persistence a
  non-issue — durability lives in `storage_module`, real-time propagation
  lives in `delivery_module`, and neither is asked to do the other's job.

## Public API (v1)

```
init(dataDir, peerId)                   -> bool
declareSchema(collectionId, schemaJson) -> StdLogosResult   // pin per-field CRDT types
put(collectionId, docId, json)          -> StdLogosResult   // optimistic local write
get(collectionId, docId)                -> StdLogosResult
query(collectionId, filterJson)         -> StdLogosResult   // field-equality filter over the materialized view
remove(collectionId, docId)             -> StdLogosResult   // CRDT tombstone, not hard delete
subscribe(collectionId, docId)          -> StdLogosResult
setStorePeer(peerAddr)                  -> StdLogosResult   // store peer for cold-start backfill
logos_events:
  documentChanged(collectionId, docId, json, origin)
```

`declareSchema` was added during implementation: type inference from a JSON
value's shape cannot distinguish "a number" from "a counter", so pinning a
field as PN-Counter needs an explicit declaration. `query` landed as a
field-equality filter rather than arbitrary SQL — enough for the stated
scope, and it keeps a caller-supplied string out of the SQL text. The
README is the reference for the as-built surface; this section records the
intent.

## Deferred / explicitly out of scope for v1

- **Strong-consistency escape hatch** (uniqueness constraints, balances,
  ACL changes) via a LEZ program, not the base `blockchain_module` (whose
  exposed surface is wallet/deposit-oriented, not generic arbitrary state).
  Not building this until a concrete use case needs it.
- **Payload encryption** — delivery/storage give transport/replication, not
  confidentiality. Needs a key-distribution story (candidate: reuse the
  LEZ GMS/sealing-key mechanism already used for shared private accounts)
  before this module handles anything sensitive.
- Concurrent ordered-list / rich-text merge — see upgrade path below.

## Future upgrade path: Automerge

Trigger conditions (any one is sufficient to revisit):
- A feature needs concurrent-safe reorderable lists or rich text
  (chat drafts, collaborative notes) — implementing RGA/Fugue by hand is
  the wrong place to spend effort; Automerge already solves it.
- Time-travel / undo / branching becomes a product requirement — Automerge
  preserves full history natively; the hand-rolled oplog would need
  equivalent machinery built from scratch.
- The per-field flat schema becomes limiting and a general schema-less
  JSON-CRDT document is worth the added dependency.

Migration shape, assuming it's needed:
- Keep CRDT logic behind one internal interface in `CloudDataModuleImpl`
  (op apply / merge / serialize) so swapping the engine doesn't change the
  public `put`/`get`/`query`/`subscribe` surface or the SQLite materialized
  view — only what's stored in `oplog` and how it's merged.
- Vendor `automerge-c` as a `nix.external_libraries` entry (Rust cdylib +
  generated header), same pattern as `logos-blockchain`'s `c-bindings` or
  `storage_module`'s `libstorage.h`. Requires a Rust build step
  (crane/naersk) in the flake graph, which doesn't currently exist in this
  module.
- Existing documents migrate by importing current `materialized_json` as
  the initial state of a new Automerge document per doc_id — the old oplog
  is retained for audit/rollback but isn't required by the new engine.
- Automerge's binary change format still broadcasts fine over the delivery
  bridge unchanged (`channelSend`, or `send` on the fallback path); the
  storage_module snapshot bridge is unaffected (still "serialize full state
  → CID → pointer message").

Not planned as a default swap — only pursued if one of the trigger
conditions above becomes real.
