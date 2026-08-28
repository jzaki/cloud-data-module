#include <logos_test.h>
#include "cloud_data_core/hlc.h"

using namespace cloud_data_core;

namespace {
uint64_t g_fakeNow = 1000;
uint64_t fakeNowNanos() { return g_fakeNow; }
} // namespace

LOGOS_TEST(tick_advances_logical_when_physical_unchanged) {
    g_fakeNow = 1000;
    HybridLogicalClock clock(fakeNowNanos);

    HlcTimestamp t1 = clock.tick();
    HlcTimestamp t2 = clock.tick();

    LOGOS_ASSERT_EQ(t1.physical, t2.physical);
    LOGOS_ASSERT_GT(t2.logical, t1.logical);
}

LOGOS_TEST(tick_resets_logical_when_physical_advances) {
    g_fakeNow = 1000;
    HybridLogicalClock clock(fakeNowNanos);
    clock.tick();

    g_fakeNow = 2000;
    HlcTimestamp t2 = clock.tick();

    LOGOS_ASSERT_EQ(t2.physical, static_cast<uint64_t>(2000));
    LOGOS_ASSERT_EQ(t2.logical, static_cast<uint32_t>(0));
}

LOGOS_TEST(update_advances_clock_past_remote_timestamp) {
    g_fakeNow = 1000;
    HybridLogicalClock clock(fakeNowNanos);

    HlcTimestamp remote{5000, 3};
    HlcTimestamp merged = clock.update(remote);

    LOGOS_ASSERT_EQ(merged.physical, static_cast<uint64_t>(5000));
    LOGOS_ASSERT_EQ(merged.logical, static_cast<uint32_t>(4));

    // A subsequent local tick (physical clock still behind) must still
    // happen-after the merged remote timestamp.
    HlcTimestamp t2 = clock.tick();
    LOGOS_ASSERT_TRUE(t2 > merged);
}

LOGOS_TEST(ordering_is_by_physical_then_logical) {
    HlcTimestamp a{100, 5};
    HlcTimestamp b{101, 0};
    LOGOS_ASSERT_TRUE(a < b);

    HlcTimestamp c{100, 4};
    HlcTimestamp d{100, 5};
    LOGOS_ASSERT_TRUE(c < d);
}

LOGOS_TEST(hlc_wins_over_breaks_ties_by_peer_id) {
    HlcTimestamp same{100, 1};
    LOGOS_ASSERT_TRUE(hlcWinsOver(same, "peerB", same, "peerA"));
    LOGOS_ASSERT_FALSE(hlcWinsOver(same, "peerA", same, "peerB"));
}

LOGOS_TEST(hlc_wins_over_prefers_later_timestamp_regardless_of_peer_id) {
    HlcTimestamp earlier{100, 0};
    HlcTimestamp later{200, 0};
    LOGOS_ASSERT_TRUE(hlcWinsOver(later, "aaa", earlier, "zzz"));
    LOGOS_ASSERT_FALSE(hlcWinsOver(earlier, "zzz", later, "aaa"));
}

LOGOS_TEST(to_string_from_string_roundtrips) {
    HlcTimestamp t{123456789, 42};
    HlcTimestamp t2 = HlcTimestamp::fromString(t.toString());
    LOGOS_ASSERT_TRUE(t == t2);
}

LOGOS_TEST(to_string_is_lexicographically_sortable) {
    HlcTimestamp a{100, 9};
    HlcTimestamp b{100, 10};
    LOGOS_ASSERT_TRUE(a < b);
    LOGOS_ASSERT_TRUE(a.toString() < b.toString());
}
