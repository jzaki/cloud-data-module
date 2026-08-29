#include <logos_test.h>
#include "cloud_data_core/crdt.h"

#include <nlohmann/json.hpp>

using namespace cloud_data_core;
using json = nlohmann::json;

LOGOS_TEST(lww_register_later_hlc_wins) {
    LwwRegister reg;
    reg.apply("\"first\"", HlcTimestamp{100, 0}, "peerA");
    reg.apply("\"second\"", HlcTimestamp{200, 0}, "peerA");
    LOGOS_ASSERT_EQ(reg.valueJson(), std::string("\"second\""));
}

LOGOS_TEST(lww_register_out_of_order_application_converges) {
    LwwRegister forwardOrder;
    forwardOrder.apply("\"first\"", HlcTimestamp{100, 0}, "peerA");
    forwardOrder.apply("\"second\"", HlcTimestamp{200, 0}, "peerA");

    LwwRegister reverseOrder;
    reverseOrder.apply("\"second\"", HlcTimestamp{200, 0}, "peerA");
    reverseOrder.apply("\"first\"", HlcTimestamp{100, 0}, "peerA");

    LOGOS_ASSERT_EQ(forwardOrder.valueJson(), reverseOrder.valueJson());
}

LOGOS_TEST(lww_register_tie_breaks_by_peer_id) {
    LwwRegister reg;
    HlcTimestamp t{100, 0};
    reg.apply("\"fromA\"", t, "peerA");
    reg.apply("\"fromB\"", t, "peerB"); // "peerB" > "peerA" lexicographically
    LOGOS_ASSERT_EQ(reg.valueJson(), std::string("\"fromB\""));
}

LOGOS_TEST(orset_add_then_remove_removes_element) {
    OrSet s;
    OrSetTag tag{"peerA", 1};
    s.applyAdd(tag, "\"x\"");
    LOGOS_ASSERT_EQ(s.values().size(), static_cast<size_t>(1));

    s.applyRemove(tag);
    LOGOS_ASSERT_EQ(s.values().size(), static_cast<size_t>(0));
}

LOGOS_TEST(orset_remove_before_add_still_suppresses_the_element) {
    // Simulates out-of-order delivery: the remove for a tag arrives before
    // its add.
    OrSet s;
    OrSetTag tag{"peerA", 1};
    s.applyRemove(tag);
    s.applyAdd(tag, "\"x\"");
    LOGOS_ASSERT_EQ(s.values().size(), static_cast<size_t>(0));
}

LOGOS_TEST(orset_distinct_tags_are_independent) {
    OrSet s;
    s.applyAdd(OrSetTag{"peerA", 1}, "\"x\"");
    s.applyAdd(OrSetTag{"peerA", 2}, "\"y\"");
    s.applyRemove(OrSetTag{"peerA", 1});

    auto values = s.values();
    LOGOS_ASSERT_EQ(values.size(), static_cast<size_t>(1));
    LOGOS_ASSERT_EQ(values[0], std::string("\"y\""));
}

LOGOS_TEST(pncounter_sums_increments_and_decrements_across_peers) {
    PnCounter c;
    c.applyDelta("peerA", 5);
    c.applyDelta("peerB", 3);
    c.applyDelta("peerA", -2);
    LOGOS_ASSERT_EQ(c.value(), static_cast<int64_t>(6));
}

LOGOS_TEST(crdt_document_applies_op_exactly_once) {
    CrdtDocument doc;
    CrdtOp op;
    op.opId = "peerA#1";
    op.docId = "doc1";
    op.field = "title";
    op.type = CrdtType::LwwRegister;
    op.hlc = HlcTimestamp{100, 0};
    op.peerId = "peerA";
    op.valueJson = "\"Hello\"";

    doc.applyOp(op);
    LOGOS_ASSERT_TRUE(doc.hasAppliedOp("peerA#1"));
    doc.applyOp(op); // duplicate delivery must be a no-op

    json materialized = json::parse(doc.materializeJson());
    LOGOS_ASSERT_EQ(materialized["title"].get<std::string>(), std::string("Hello"));
}

LOGOS_TEST(crdt_document_tombstone_field_marks_deleted) {
    CrdtDocument doc;
    LOGOS_ASSERT_FALSE(doc.isDeleted());

    CrdtOp op;
    op.opId = "peerA#1";
    op.docId = "doc1";
    op.field = CrdtDocument::kDeletedField;
    op.type = CrdtType::LwwRegister;
    op.hlc = HlcTimestamp{100, 0};
    op.peerId = "peerA";
    op.valueJson = "true";
    doc.applyOp(op);

    LOGOS_ASSERT_TRUE(doc.isDeleted());
}

LOGOS_TEST(crdt_document_materializes_orset_and_pncounter_fields) {
    CrdtDocument doc;

    CrdtOp addOp;
    addOp.opId = "peerA#1";
    addOp.field = "tags";
    addOp.type = CrdtType::OrSet;
    addOp.tag = OrSetTag{"peerA", 1};
    addOp.valueJson = "\"red\"";
    addOp.hlc = HlcTimestamp{100, 0};
    addOp.peerId = "peerA";
    doc.applyOp(addOp);

    CrdtOp counterOp;
    counterOp.opId = "peerA#2";
    counterOp.field = "views";
    counterOp.type = CrdtType::PnCounter;
    counterOp.delta = 7;
    counterOp.hlc = HlcTimestamp{101, 0};
    counterOp.peerId = "peerA";
    doc.applyOp(counterOp);

    json materialized = json::parse(doc.materializeJson());
    LOGOS_ASSERT_TRUE(materialized["tags"].is_array());
    LOGOS_ASSERT_EQ(materialized["tags"].size(), static_cast<size_t>(1));
    LOGOS_ASSERT_EQ(materialized["views"].get<int64_t>(), static_cast<int64_t>(7));
    LOGOS_ASSERT_FALSE(materialized[CrdtDocument::kDeletedField].get<bool>());
}
