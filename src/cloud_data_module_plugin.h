#pragma once

#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <vector>

#include <logos_module_context.h>
#include <logos_result.h>

#include "crdt.h"
#include "hlc.h"
#include "store.h"

/// Logos Cloud Data Module: a CRUD/local-first data interface (put/get/
/// query/subscribe) backed by hand-rolled CRDT merge semantics (see
/// PLAN.md), synced over `delivery_module` and made durable via
/// `storage_module`.
///
/// **Node lifecycle is out of scope for this module.** `delivery_module`
/// and `storage_module` are shared singletons (see
/// forum-sample-app's use-delivery-module skill): this module never calls
/// their `createNode`/`start`, only `subscribe`/`send`/`upload*`/
/// `download*`. Some other module or the hosting app is expected to have
/// already created and started both nodes; if neither has, sync/durability
/// calls made by this module simply fail (local put/get/query/remove still
/// work — they never touch the network).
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
    /// starts on their behalf (see README "Node lifecycle is out of
    /// scope").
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
    /// broadcasts each op via delivery_module.send() on the doc's bucketed
    /// content topic (see sync_engine.h). The broadcast is best-effort —
    /// put() does not wait for it, and a delivery_module send failure does
    /// not undo the local write (outbox tracks it for retry bookkeeping;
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

    std::unique_ptr<CloudDataStore> store_;
    // clock_ is mutated by put()/remove() (called synchronously by this
    // module's own caller) and by handleIncomingOp()/applySnapshotOps()
    // (invoked from delivery_module/storage_module's event-delivery
    // thread(s)). HybridLogicalClock has no internal locking (see hlc.h),
    // so every call site that touches it takes clockMutex_ for the whole
    // store_ call that ticks/updates it.
    HybridLogicalClock clock_;
    std::mutex clockMutex_;
    std::string peerId_;
    std::string dataDir_;
    bool initialized_ = false;

    std::mutex snapshotOpCountMutex_;
    std::map<std::string, int> snapshotOpCount_; // key: collectionId + "\x1f" + docId

    // Pending storage_module upload/download sessions this module started,
    // keyed by sessionId, so the storageUploadProgress/storageDownloadDone
    // handlers know which (collectionId, docId) a completion belongs to.
    std::mutex pendingSessionsMutex_;
    std::map<std::string, std::pair<std::string, std::string>> pendingUploads_;
    std::map<std::string, std::pair<std::string, std::string>> pendingDownloads_;
    std::map<std::string, std::string> downloadBuffers_; // sessionId -> accumulated raw bytes (each base64 chunk is decoded before appending)

    // Brings up a delivery_module node if (and only if) none exists yet.
    // createNode() rejects duplicates with success=false, error="Context
    // already initialized" (see delivery_module_plugin.cpp) when some other
    // already-loaded module owns the node — that specific failure means
    // "not our node to start", so start() is only called on our own
    // successful createNode(). Any other createNode failure (bad config,
    // etc.) is logged and otherwise ignored: sync is best-effort and this
    // must never fail init().
    void ensureDeliveryNodeStarted();

    // Reliable-channel bookkeeping. channelId is deliberately the content
    // topic string itself: channel ids then agree across peers for free
    // (they already agree on bucket topics, see sync_engine.h), and
    // channelMessageReceived reports the channelId exactly where
    // messageReceived reported the contentTopic, so inbound routing stays
    // identical on both paths.
    std::mutex channelsMutex_;
    std::set<std::string> channels_;
    // Latched false the first time channelCreate() fails, after which the
    // module falls back to plain send()/subscribe(). Not hypothetical: this
    // module tolerates a foreign-owned node, and on a kernel-only node every
    // channel* call fails with "no reliable channel manager".
    bool channelsAvailable_ = true;

    std::mutex storePeerMutex_;
    std::string storePeerAddr_;

    // Creates (or re-opens) the reliable channel for `topic` unless one is
    // already known. Returns false when channels are unavailable, which
    // means the caller should use the send()/subscribe() fallback.
    bool ensureChannel(const std::string& topic);

    // Publishes one already-encoded payload on `topic`, over the topic's
    // channel when available and plain send() otherwise. Returns the request
    // id delivery_module issued, or "" if the publish call itself failed.
    std::string publish(const std::string& topic, const std::vector<uint8_t>& payload);

    // publish() + outbox bookkeeping. Never fails the caller: a broadcast
    // failure only means the op waits for the next flushOutbox().
    void broadcastOp(const std::string& topic, const std::vector<uint8_t>& payload);

    // Joins `topic` for inbound messages, via a channel when available and
    // subscribe() otherwise.
    bool joinTopic(const std::string& topic);

    // Re-sends every outbox row still pending/failed. Driven opportunistically
    // from put()/remove()/subscribe() rather than by a background thread:
    // this module has no event loop of its own, and the retry gap does not
    // justify introducing one.
    void flushOutbox();

    // Replays historical ops for (collectionId, docId) from the configured
    // store peer. Best-effort and non-fatal in every failure mode; storeQuery
    // is flagged upstream as a kernel-backed API that may change without a
    // deprecation cycle.
    void backfillFromStore(const std::string& collectionId, const std::string& docId,
                            const std::string& topic);

    void handleIncomingOp(const std::vector<uint8_t>& payload);
    void handleSnapshotPointer(const std::vector<uint8_t>& payload);
    void maybeSnapshot(const std::string& collectionId, const std::string& docId);
    void beginSnapshotUpload(const std::string& collectionId, const std::string& docId);
    void onUploadProgress(const std::string& payload);
    void onDownloadProgress(const std::string& payload);
    void onDownloadDone(const std::string& payload);
    void applySnapshotOps(const std::string& collectionId, const std::string& snapshotJson);
};
