#pragma once

#include <memory>
#include <string>

#include <logos_module_context.h>
#include <logos_result.h>

#include "cloud_data_core/engine.h"
#include "delivery_module_transport.h"
#include "storage_module_blob_store.h"

/// Logos Cloud Data Module: a CRUD/local-first data interface (put/get/
/// query/subscribe) backed by hand-rolled CRDT merge semantics (see
/// PLAN.md), synced over `delivery_module` and made durable via
/// `storage_module`.
///
/// This class is a thin wrapper. All of the CRUD/CRDT/sync/durability logic
/// lives in `cloud_data_core::CloudDataEngine` (see lib/), which has no
/// dependency on the Logos SDK; what stays here is exactly the
/// Logos-framework glue — `LogosModuleContext`, `StdLogosResult`
/// translation, `logos_events`, `modules()`, and node lifecycle — plus the
/// two adapters (DeliveryModuleTransport, StorageModuleBlobStore) that
/// implement the engine's `Transport` / `BlobStore` interfaces against this
/// module's specific dependencies. The split exists so another module with
/// the same `delivery_module`/`storage_module` dependencies can embed the
/// engine with its own identity via `cloud_data_core::EngineConfig`.
///
/// **Node lifecycle** (see README "Node lifecycle"): `delivery_module` and
/// `storage_module` are shared singletons (see forum-sample-app's
/// use-delivery-module skill), and this module treats the two differently.
/// It never calls `storage_module`'s `createNode`/`start` — only
/// `upload*`/`download*` — since a storage node is something the user
/// brings up via that module's own UI app. For `delivery_module` it does
/// bootstrap a node, but only if no other loaded module already owns one:
/// init() calls ensureDeliveryNodeStarted(), which probes by attempting
/// `createNode()` and only calls `start()` on its own success. Either way
/// this is best-effort — if no node ends up running, sync/durability calls
/// simply fail and local put/get/query/remove still work, since they never
/// touch the network.
///
/// Reads are always served from the local SQLite-backed materialized view
/// (`CloudDataStore`) — instant and offline-capable. Writes are optimistic:
/// applied locally first, then broadcast; remote ops are merged in as they
/// arrive, in any order, more than once if need be (every op is idempotent
/// by its opId).
class CloudDataModuleImpl : public LogosModuleContext {
public:
    CloudDataModuleImpl();
    ~CloudDataModuleImpl();

    /// Opens the local store under `<dataDir>/cloud_data.sqlite3` and sets
    /// this process's peer identity. Call once before put/get/query/remove/
    /// subscribe. Returns false if the store failed to open.
    ///
    /// Also ensures `delivery_module` has a running node: calls its
    /// `createNode`/`start` if no node exists yet, or leaves it alone if
    /// some other already-loaded module already owns one (see
    /// ensureDeliveryNodeStarted()). This can't fail init() — sync is
    /// best-effort and local put/get/query/remove never touch the network.
    ///
    /// storage_module is not started here: per the module's own lifecycle
    /// expectations, a storage node is something the user brings up via
    /// storage_module's own UI app, not something an embedding module
    /// starts on their behalf (see README "Node lifecycle").
    ///
    /// The method is synchronous.
    bool init(const std::string& dataDir, const std::string& peerId);

    /// Declares the CRDT type for one or more fields of `collectionId`,
    /// ahead of the first put() that touches them.
    ///
    /// `schemaJson` is a flat JSON object mapping field name to type name:
    /// @code{.json}
    /// { "title": "lww", "tags": "orset", "viewCount": "pncounter" }
    /// @endcode
    ///
    /// Fields never declared are inferred at put() time: a JSON array
    /// infers OR-Set, a `{"$counterDelta": N}` object infers a PN-Counter
    /// delta, anything else infers LWW-Register — so declareSchema() is
    /// only required to pin a field as PN-Counter (inference can't tell "a
    /// number" from "a counter") or to pre-empt inference for a field an
    /// app knows will need a specific type.
    ///
    /// Returns StdLogosResult::success = true on success.
    /// The method is synchronous.
    StdLogosResult declareSchema(const std::string& collectionId, const std::string& schemaJson);

    /// Optimistic local write. Merges `json` (a flat JSON object of
    /// fields) into (collectionId, docId): applies it to local CRDT state
    /// immediately, persists the generated ops to the oplog, updates the
    /// materialized view, fires documentChanged(origin="local"), then
    /// broadcasts each op on the doc's bucketed content topic (see
    /// sync_engine.h) — over a delivery_module reliable channel when the
    /// node has one, and via plain send() otherwise. The broadcast is
    /// best-effort: put() does not wait for it, and a send failure does not
    /// undo the local write (the outbox tracks it for retry bookkeeping;
    /// see PLAN.md "Local store").
    ///
    /// Returns StdLogosResult::success = true once the local write and
    /// persist succeed (independent of whether the broadcast went out).
    /// The method is synchronous.
    StdLogosResult put(const std::string& collectionId, const std::string& docId, const std::string& json);

    /// Reads the materialized JSON for (collectionId, docId) from local
    /// state — no network round-trip.
    ///
    /// Returns StdLogosResult::value as the JSON object string on success.
    /// Fails if the document has never been written locally or via sync,
    /// or if it's tombstoned (see remove()).
    /// The method is synchronous.
    StdLogosResult get(const std::string& collectionId, const std::string& docId);

    /// Runs a simple field-equality filter against `collectionId`'s
    /// materialized view.
    ///
    /// `filterJson` is a flat JSON object of required field values, ANDed;
    /// `{}` matches every non-deleted document. `{"includeDeleted": true}`
    /// includes tombstoned documents.
    ///
    /// Returns StdLogosResult::value as a JSON array of matching documents
    /// (each with a `"docId"` field added) on success.
    /// The method is synchronous.
    StdLogosResult query(const std::string& collectionId, const std::string& filterJson);

    /// Tombstones (collectionId, docId): a CRDT delete, not a hard row
    /// delete, so the delete itself merges deterministically with
    /// concurrent remote writes instead of one peer's delete silently
    /// losing to another peer's concurrent put(). Broadcasts the tombstone
    /// op the same way put() broadcasts writes.
    ///
    /// Returns StdLogosResult::success = true once the local tombstone and
    /// persist succeed.
    /// The method is synchronous.
    StdLogosResult remove(const std::string& collectionId, const std::string& docId);

    /// Subscribes to future changes for (collectionId, docId): joins the
    /// delivery_module content topic for the doc's bucket (see
    /// sync_engine.h) and the collection's snapshot-pointer topic so a peer
    /// with no local history can bootstrap from the latest storage_module
    /// snapshot instead of waiting for a full op replay over gossip.
    /// Delivers future changes via documentChanged(origin="remote"); does
    /// not replay past changes (use get()/query() for current state).
    ///
    /// If a store peer has been configured with setStorePeer(), this also
    /// backfills missed ops for the document from that peer inline, before
    /// returning. Best-effort and non-fatal in every failure mode.
    ///
    /// Returns StdLogosResult::success = true once both subscriptions are
    /// requested. The method is synchronous; completion of the underlying
    /// delivery_module subscriptions is not separately observable.
    StdLogosResult subscribe(const std::string& collectionId, const std::string& docId);

    /// Sets the delivery_module store service peer used to backfill missed
    /// ops on a cold start (see subscribe()). `peerAddr` is a multiaddress
    /// such as `/ip4/127.0.0.1/tcp/60000/p2p/16Uiu2...`; passing an empty
    /// string disables backfill, which is the default.
    ///
    /// This has to be supplied rather than discovered: delivery_module's
    /// `getNodeInfo`/`getAvailableNodeInfoIDs` expose no store-peer list.
    /// Note also that the node this module bootstraps joins no network (see
    /// ensureDeliveryNodeStarted()), so backfill only does anything when the
    /// host has given the delivery node real connectivity.
    ///
    /// The method is synchronous.
    StdLogosResult setStorePeer(const std::string& peerAddr);

    /// This module's version, as declared in metadata.json.
    /// The method is synchronous.
    std::string moduleVersion() const;

    std::string name() const { return "cloud_data_module"; }

logos_events:
    /// Emitted whenever a document's materialized state changes, whether
    /// from a local put()/remove() or a merged remote op.
    /// `origin` is `"local"` or `"remote"`.
    void documentChanged(const std::string& collectionId, const std::string& docId,
                          const std::string& json, const std::string& origin);

protected:
    /// Wires delivery_module / storage_module event handlers. Framework-
    /// provided modules() is only live from here onward — see
    /// use-another-module skill ("Where you get modules()").
    void onContextReady() override;

private:
    static constexpr const char* kAppName = "cloud-data";
    static constexpr int kTopicVersion = 1;
    static constexpr int kSnapshotOpThreshold = 50;
    static constexpr int64_t kStorageChunkSize = 65536;
    static constexpr int64_t kStoreQueryTimeoutMs = 10000;

    DeliveryModuleTransport transport_;
    StorageModuleBlobStore blobStore_;
    std::unique_ptr<cloud_data_core::CloudDataEngine> engine_;

    // Brings up a delivery_module node if (and only if) none exists yet.
    // createNode() rejects duplicates with success=false, error="Context
    // already initialized" (see delivery_module_plugin.cpp) when some other
    // already-loaded module owns the node — that specific failure means
    // "not our node to start", so start() is only called on our own
    // successful createNode(). Any other createNode failure (bad config,
    // etc.) is logged and otherwise ignored: sync is best-effort and this
    // must never fail init().
    //
    // Stays in the wrapper rather than moving to cloud_data_core: node
    // lifecycle is explicitly out of the library's scope.
    void ensureDeliveryNodeStarted();
};
