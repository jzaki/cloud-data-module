#include <logos_test.h>
#include "cloud_data_core/store.h"

#include <algorithm>
#include <cstdlib>
#include <nlohmann/json.hpp>

using namespace cloud_data_core;

using json = nlohmann::json;

namespace {
std::string makeTempDir() {
    char tmpl[] = "/tmp/cloud_data_test_XXXXXX";
    char* dir = mkdtemp(tmpl);
    return std::string(dir ? dir : "/tmp/cloud_data_test_fallback");
}
} // namespace

LOGOS_TEST(put_then_get_roundtrips_a_document) {
    CloudDataStore store(makeTempDir());
    LOGOS_ASSERT_TRUE(store.open());

    HybridLogicalClock clock;
    auto ops = store.put("notes", "doc1", "{\"title\":\"Hello\"}", "peerA", clock);
    LOGOS_ASSERT_EQ(ops.size(), static_cast<size_t>(1));

    auto materialized = store.get("notes", "doc1");
    LOGOS_ASSERT_TRUE(materialized.has_value());
    json parsed = json::parse(*materialized);
    LOGOS_ASSERT_EQ(parsed["title"].get<std::string>(), std::string("Hello"));
}

LOGOS_TEST(get_returns_nullopt_for_unknown_doc) {
    CloudDataStore store(makeTempDir());
    LOGOS_ASSERT_TRUE(store.open());
    LOGOS_ASSERT_FALSE(store.get("notes", "missing").has_value());
}

LOGOS_TEST(remove_tombstones_without_erasing_the_row) {
    CloudDataStore store(makeTempDir());
    LOGOS_ASSERT_TRUE(store.open());
    HybridLogicalClock clock;

    store.put("notes", "doc1", "{\"title\":\"Hello\"}", "peerA", clock);
    store.remove("notes", "doc1", "peerA", clock);

    auto materialized = store.get("notes", "doc1");
    LOGOS_ASSERT_TRUE(materialized.has_value()); // still present, just tombstoned
    json parsed = json::parse(*materialized);
    LOGOS_ASSERT_TRUE(parsed[CrdtDocument::kDeletedField].get<bool>());
}

LOGOS_TEST(query_excludes_deleted_documents_by_default) {
    CloudDataStore store(makeTempDir());
    LOGOS_ASSERT_TRUE(store.open());
    HybridLogicalClock clock;

    store.put("notes", "doc1", "{\"title\":\"Hello\"}", "peerA", clock);
    store.put("notes", "doc2", "{\"title\":\"World\"}", "peerA", clock);
    store.remove("notes", "doc1", "peerA", clock);

    json results = json::parse(store.query("notes", "{}"));
    LOGOS_ASSERT_EQ(results.size(), static_cast<size_t>(1));
    LOGOS_ASSERT_EQ(results[0]["docId"].get<std::string>(), std::string("doc2"));
}

LOGOS_TEST(query_includes_deleted_documents_when_requested) {
    CloudDataStore store(makeTempDir());
    LOGOS_ASSERT_TRUE(store.open());
    HybridLogicalClock clock;

    store.put("notes", "doc1", "{\"title\":\"Hello\"}", "peerA", clock);
    store.remove("notes", "doc1", "peerA", clock);

    json results = json::parse(store.query("notes", "{\"includeDeleted\":true}"));
    LOGOS_ASSERT_EQ(results.size(), static_cast<size_t>(1));
}

LOGOS_TEST(query_filters_by_field_equality) {
    CloudDataStore store(makeTempDir());
    LOGOS_ASSERT_TRUE(store.open());
    HybridLogicalClock clock;

    store.put("notes", "doc1", "{\"status\":\"open\"}", "peerA", clock);
    store.put("notes", "doc2", "{\"status\":\"closed\"}", "peerA", clock);

    json results = json::parse(store.query("notes", "{\"status\":\"open\"}"));
    LOGOS_ASSERT_EQ(results.size(), static_cast<size_t>(1));
    LOGOS_ASSERT_EQ(results[0]["docId"].get<std::string>(), std::string("doc1"));
}

LOGOS_TEST(apply_remote_op_is_idempotent) {
    CloudDataStore remote(makeTempDir());
    LOGOS_ASSERT_TRUE(remote.open());
    HybridLogicalClock remoteClock;
    auto ops = remote.put("notes", "doc1", "{\"title\":\"Hello\"}", "peerB", remoteClock);
    LOGOS_ASSERT_EQ(ops.size(), static_cast<size_t>(1));

    CloudDataStore local(makeTempDir());
    LOGOS_ASSERT_TRUE(local.open());
    HybridLogicalClock localClock;

    ApplyResult r1 = local.applyRemoteOp("notes", ops[0], localClock);
    LOGOS_ASSERT_TRUE(r1.changed);

    ApplyResult r2 = local.applyRemoteOp("notes", ops[0], localClock); // duplicate delivery
    LOGOS_ASSERT_FALSE(r2.changed);

    LOGOS_ASSERT_TRUE(local.get("notes", "doc1").has_value());
}

LOGOS_TEST(concurrent_writes_converge_regardless_of_apply_order) {
    // Two independent stores write to the "same" logical document
    // concurrently, then cross-apply each other's ops. The LWW-Register
    // (hlc, peer_id) tiebreak must make both stores converge to the same
    // materialized state regardless of application order.
    CloudDataStore storeA(makeTempDir());
    LOGOS_ASSERT_TRUE(storeA.open());
    HybridLogicalClock clockA;

    CloudDataStore storeB(makeTempDir());
    LOGOS_ASSERT_TRUE(storeB.open());
    HybridLogicalClock clockB;

    auto opsA = storeA.put("notes", "doc1", "{\"title\":\"FromA\"}", "peerA", clockA);
    auto opsB = storeB.put("notes", "doc1", "{\"title\":\"FromB\"}", "peerB", clockB);

    for (auto& op : opsB) storeA.applyRemoteOp("notes", op, clockA);
    for (auto& op : opsA) storeB.applyRemoteOp("notes", op, clockB);

    auto a = storeA.get("notes", "doc1");
    auto b = storeB.get("notes", "doc1");
    LOGOS_ASSERT_TRUE(a.has_value());
    LOGOS_ASSERT_TRUE(b.has_value());
    LOGOS_ASSERT_EQ(*a, *b);
}

LOGOS_TEST(orset_field_put_replaces_the_whole_array) {
    CloudDataStore store(makeTempDir());
    LOGOS_ASSERT_TRUE(store.open());
    HybridLogicalClock clock;

    store.put("notes", "doc1", "{\"tags\":[\"a\",\"b\"]}", "peerA", clock);
    store.put("notes", "doc1", "{\"tags\":[\"b\",\"c\"]}", "peerA", clock);

    json parsed = json::parse(*store.get("notes", "doc1"));
    std::vector<std::string> tags;
    for (auto& t : parsed["tags"]) tags.push_back(t.get<std::string>());
    std::sort(tags.begin(), tags.end());

    LOGOS_ASSERT_EQ(tags.size(), static_cast<size_t>(2));
    LOGOS_ASSERT_EQ(tags[0], std::string("b"));
    LOGOS_ASSERT_EQ(tags[1], std::string("c"));
}

LOGOS_TEST(pncounter_delta_accumulates_via_put) {
    CloudDataStore store(makeTempDir());
    LOGOS_ASSERT_TRUE(store.open());
    store.declareSchema("notes", {{"views", CrdtType::PnCounter}});
    HybridLogicalClock clock;

    store.put("notes", "doc1", "{\"views\":{\"$counterDelta\":3}}", "peerA", clock);
    store.put("notes", "doc1", "{\"views\":{\"$counterDelta\":4}}", "peerA", clock);

    json parsed = json::parse(*store.get("notes", "doc1"));
    LOGOS_ASSERT_EQ(parsed["views"].get<int64_t>(), static_cast<int64_t>(7));
}

LOGOS_TEST(restart_reloads_materialized_state_from_the_oplog) {
    std::string dir = makeTempDir();
    {
        CloudDataStore store(dir);
        LOGOS_ASSERT_TRUE(store.open());
        HybridLogicalClock clock;
        store.put("notes", "doc1", "{\"title\":\"Persisted\"}", "peerA", clock);
    }
    {
        CloudDataStore store(dir);
        LOGOS_ASSERT_TRUE(store.open());
        auto materialized = store.get("notes", "doc1");
        LOGOS_ASSERT_TRUE(materialized.has_value());
        json parsed = json::parse(*materialized);
        LOGOS_ASSERT_EQ(parsed["title"].get<std::string>(), std::string("Persisted"));
    }
}

LOGOS_TEST(peer_counter_survives_restart_without_reusing_values) {
    std::string dir = makeTempDir();
    uint64_t first;
    {
        CloudDataStore store(dir);
        LOGOS_ASSERT_TRUE(store.open());
        first = store.nextPeerCounter("peerA");
        store.nextPeerCounter("peerA");
    }
    {
        CloudDataStore store(dir);
        LOGOS_ASSERT_TRUE(store.open());
        uint64_t third = store.nextPeerCounter("peerA");
        LOGOS_ASSERT_GT(third, first + 1);
    }
}
