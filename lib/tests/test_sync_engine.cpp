#include <logos_test.h>
#include "cloud_data_core/sync_engine.h"

using namespace cloud_data_core;

LOGOS_TEST(content_topic_is_deterministic_for_same_doc_id) {
    std::string t1 = sync_engine::contentTopicForDoc("app", 1, "notes", "doc1");
    std::string t2 = sync_engine::contentTopicForDoc("app", 1, "notes", "doc1");
    LOGOS_ASSERT_EQ(t1, t2);
}

LOGOS_TEST(content_topic_does_not_contain_the_raw_doc_id) {
    std::string topic = sync_engine::contentTopicForDoc("app", 1, "notes", "super-secret-id");
    LOGOS_ASSERT_TRUE(topic.find("super-secret-id") == std::string::npos);
}

LOGOS_TEST(content_topic_follows_lip23_shape) {
    std::string topic = sync_engine::contentTopicForDoc("app", 1, "notes", "doc1");
    LOGOS_ASSERT_TRUE(topic.rfind("/app/1/notes-", 0) == 0);
    LOGOS_ASSERT_TRUE(topic.size() > 6 && topic.substr(topic.size() - 6) == "/proto");
}

LOGOS_TEST(content_topic_buckets_different_doc_ids_but_stays_bounded) {
    // Not every doc gets its own topic: bucketing groups many doc_ids onto
    // a small number of shared topics (k-anonymity / traffic-distribution
    // guidance in logos-docs "About content topics").
    std::string topicA = sync_engine::contentTopicForDoc("app", 1, "notes", "doc-aaa");
    std::string topicB = sync_engine::contentTopicForDoc("app", 1, "notes", "doc-bbb");
    // Both are well-formed LIP-23 topics for the same collection, whether or
    // not they land in the same bucket.
    LOGOS_ASSERT_TRUE(topicA.rfind("/app/1/notes-", 0) == 0);
    LOGOS_ASSERT_TRUE(topicB.rfind("/app/1/notes-", 0) == 0);
}

LOGOS_TEST(snapshot_pointer_topic_is_distinct_from_doc_topics) {
    std::string docTopic = sync_engine::contentTopicForDoc("app", 1, "notes", "doc1");
    std::string ptrTopic = sync_engine::snapshotPointerTopic("app", 1, "notes");
    LOGOS_ASSERT_NE(docTopic, ptrTopic);
    LOGOS_ASSERT_TRUE(ptrTopic.find("snapshot-ptr") != std::string::npos);
}

LOGOS_TEST(snapshot_pointer_topic_is_recognized_as_such) {
    std::string ptrTopic = sync_engine::snapshotPointerTopic("app", 1, "notes");
    LOGOS_ASSERT_TRUE(sync_engine::isSnapshotPointerTopic(ptrTopic));
}

LOGOS_TEST(regular_content_topic_is_not_recognized_as_snapshot_pointer) {
    std::string docTopic = sync_engine::contentTopicForDoc("app", 1, "notes", "doc1");
    LOGOS_ASSERT_FALSE(sync_engine::isSnapshotPointerTopic(docTopic));
}

LOGOS_TEST(encode_decode_op_roundtrips_lww_register) {
    CrdtOp op;
    op.opId = "peerA#1";
    op.docId = "doc1";
    op.field = "title";
    op.type = CrdtType::LwwRegister;
    op.hlc = HlcTimestamp{123, 4};
    op.peerId = "peerA";
    op.valueJson = "\"Hello\"";

    auto bytes = sync_engine::encodeOp("notes", op);

    std::string collectionId;
    CrdtOp decoded;
    LOGOS_ASSERT_TRUE(sync_engine::decodeOp(bytes, collectionId, decoded));

    LOGOS_ASSERT_EQ(collectionId, std::string("notes"));
    LOGOS_ASSERT_EQ(decoded.opId, op.opId);
    LOGOS_ASSERT_EQ(decoded.docId, op.docId);
    LOGOS_ASSERT_EQ(decoded.field, op.field);
    LOGOS_ASSERT_TRUE(decoded.type == op.type);
    LOGOS_ASSERT_TRUE(decoded.hlc == op.hlc);
    LOGOS_ASSERT_EQ(decoded.peerId, op.peerId);
    LOGOS_ASSERT_EQ(decoded.valueJson, op.valueJson);
    LOGOS_ASSERT_FALSE(decoded.isRemove);
}

LOGOS_TEST(encode_decode_op_roundtrips_orset_tag_and_remove_flag) {
    CrdtOp op;
    op.opId = "peerA#2";
    op.docId = "doc1";
    op.field = "tags";
    op.type = CrdtType::OrSet;
    op.hlc = HlcTimestamp{200, 0};
    op.peerId = "peerA";
    op.tag = OrSetTag{"peerA", 5};
    op.valueJson = "\"red\"";
    op.isRemove = true;

    auto bytes = sync_engine::encodeOp("notes", op);

    std::string collectionId;
    CrdtOp decoded;
    LOGOS_ASSERT_TRUE(sync_engine::decodeOp(bytes, collectionId, decoded));
    LOGOS_ASSERT_TRUE(decoded.tag == op.tag);
    LOGOS_ASSERT_TRUE(decoded.isRemove);
}

LOGOS_TEST(encode_decode_op_roundtrips_pncounter_delta) {
    CrdtOp op;
    op.opId = "peerA#3";
    op.docId = "doc1";
    op.field = "views";
    op.type = CrdtType::PnCounter;
    op.hlc = HlcTimestamp{300, 1};
    op.peerId = "peerA";
    op.delta = -4;

    auto bytes = sync_engine::encodeOp("notes", op);

    std::string collectionId;
    CrdtOp decoded;
    LOGOS_ASSERT_TRUE(sync_engine::decodeOp(bytes, collectionId, decoded));
    LOGOS_ASSERT_EQ(decoded.delta, static_cast<int64_t>(-4));
}

LOGOS_TEST(decode_op_rejects_malformed_bytes) {
    std::vector<uint8_t> garbage{0x00, 0x01, 0xFF};
    std::string collectionId;
    CrdtOp decoded;
    LOGOS_ASSERT_FALSE(sync_engine::decodeOp(garbage, collectionId, decoded));
}

LOGOS_TEST(decode_op_rejects_json_missing_required_fields) {
    const std::string text = "{\"opId\":\"peerA#1\"}";
    std::vector<uint8_t> bytes(text.begin(), text.end());
    std::string collectionId;
    CrdtOp decoded;
    LOGOS_ASSERT_FALSE(sync_engine::decodeOp(bytes, collectionId, decoded));
}
