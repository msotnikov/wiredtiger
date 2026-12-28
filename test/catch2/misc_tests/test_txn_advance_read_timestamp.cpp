/*-
 * Copyright (c) 2014-present MongoDB, Inc.
 * Copyright (c) 2008-2014 WiredTiger, Inc.
 *	All rights reserved.
 *
 * See the file LICENSE for redistribution information.
 */

/*
 * Moving a running transaction to a later read timestamp keeps its modifications and shows it the
 * commits up to that timestamp. It cannot write over a version of a transaction with a later ID.
 */

#include <catch2/catch.hpp>
#include <filesystem>
#include <map>
#include <string>
#include <tuple>

#include "wt_internal.h"

#include "wrappers/connection_wrapper.h"

namespace {
using rows_t = std::map<std::string, std::string>;

const char *const uri = "table:t";

/* The connection wrapper leaves table and log files behind: remove the directory around each test.
 */
struct test_home {
    test_home()
    {
        std::filesystem::remove_all(path);
    }
    ~test_home()
    {
        std::filesystem::remove_all(path);
    }

    const std::string path = "WT_TEST.txn_advance_read_ts";
};

/* A session with helpers for a string table. */
struct test_session {
    explicit test_session(connection_wrapper &conn)
        : session((WT_SESSION *)conn.create_session("isolation=snapshot"))
    {
        REQUIRE(
          session->create(session, uri, "key_format=S,value_format=S,log=(enabled=false)") == 0);
    }

    void
    begin(const char *cfg = nullptr)
    {
        REQUIRE(session->begin_transaction(session, cfg) == 0);
    }

    void
    commit(const char *cfg = nullptr)
    {
        REQUIRE(session->commit_transaction(session, cfg) == 0);
    }

    int
    put(const std::string &key, const std::string &value, const char *table = uri)
    {
        WT_CURSOR *cursor;
        REQUIRE(session->open_cursor(session, table, nullptr, nullptr, &cursor) == 0);
        cursor->set_key(cursor, key.c_str());
        cursor->set_value(cursor, value.c_str());
        int ret = cursor->insert(cursor);
        REQUIRE(cursor->close(cursor) == 0);
        return (ret);
    }

    int
    del(const std::string &key)
    {
        WT_CURSOR *cursor;
        REQUIRE(session->open_cursor(session, uri, nullptr, nullptr, &cursor) == 0);
        cursor->set_key(cursor, key.c_str());
        int ret = cursor->remove(cursor);
        REQUIRE(cursor->close(cursor) == 0);
        return (ret);
    }

    rows_t
    rows()
    {
        WT_CURSOR *cursor;
        const char *key, *value;
        rows_t result;
        int ret;

        REQUIRE(session->open_cursor(session, uri, nullptr, nullptr, &cursor) == 0);
        while ((ret = cursor->next(cursor)) == 0) {
            REQUIRE(cursor->get_key(cursor, &key) == 0);
            REQUIRE(cursor->get_value(cursor, &value) == 0);
            result[key] = value;
        }
        REQUIRE(ret == WT_NOTFOUND);
        REQUIRE(cursor->close(cursor) == 0);
        return (result);
    }

    /* Write the table out and evict the page that holds the key. */
    void
    evict(const std::string &key)
    {
        WT_CURSOR *cursor;
        REQUIRE(session->checkpoint(session, nullptr) == 0);
        REQUIRE(
          session->open_cursor(session, uri, nullptr, "debug=(release_evict=true)", &cursor) == 0);
        cursor->set_key(cursor, key.c_str());
        int ret = cursor->search(cursor);
        REQUIRE((ret == 0 || ret == WT_NOTFOUND));
        REQUIRE(cursor->reset(cursor) == 0);
        REQUIRE(cursor->close(cursor) == 0);
    }

    WT_SESSION *session;
};
} // namespace

TEST_CASE("txn advance read timestamp: visibility", "[txn][txn_advance_read_timestamp]")
{
    test_home home;
    connection_wrapper conn(home.path);
    test_session other(conn), s(conn);

    other.begin();
    for (const char *key : {"a", "b", "c"})
        REQUIRE(other.put(key, "old") == 0);
    other.commit("commit_timestamp=10");

    s.begin("read_timestamp=10");
    REQUIRE(s.put("a", "own") == 0);
    REQUIRE(s.del("c") == 0);
    for (const auto &[key, value, cfg] : {std::make_tuple("b", "new", "commit_timestamp=20"),
           std::make_tuple("d", "new", "commit_timestamp=21"),
           std::make_tuple("d", "later", "commit_timestamp=30")}) {
        other.begin();
        REQUIRE(other.put(key, value) == 0);
        other.commit(cfg);
    }
    CHECK(s.rows() == rows_t{{"a", "own"}, {"b", "old"}});

    REQUIRE(wiredtiger_txn_advance_read_timestamp(s.session, 0x21) == 0);
    const rows_t moved = {{"a", "own"}, {"b", "new"}, {"d", "new"}};
    CHECK(s.rows() == moved);

    /* An earlier timestamp is refused and changes nothing. */
    CHECK(wiredtiger_txn_advance_read_timestamp(s.session, 0x20) == ENOTSUP);
    CHECK(s.rows() == moved);

    REQUIRE(s.put("e", "own") == 0);
    s.commit("commit_timestamp=40");
    CHECK(s.rows() == rows_t{{"a", "own"}, {"b", "new"}, {"d", "later"}, {"e", "own"}});
}

TEST_CASE("txn advance read timestamp: refused calls", "[txn][txn_advance_read_timestamp]")
{
    test_home home;
    connection_wrapper conn(home.path);
    test_session s(conn);

    CHECK(wiredtiger_txn_advance_read_timestamp(s.session, 0x10) == ENOTSUP);

    /* A transaction without a read timestamp. */
    s.begin();
    CHECK(wiredtiger_txn_advance_read_timestamp(s.session, 0x10) == ENOTSUP);
    REQUIRE(s.put("k", "own") == 0);
    s.commit();
    CHECK(s.rows() == rows_t{{"k", "own"}});
}

/*
 * The write of the other transaction is on the update chain or on the page, is an update or a
 * remove, and belongs to a transaction whose ID is before or after that of the moved one.
 */
TEST_CASE(
  "txn advance read timestamp: writes over newer versions", "[txn][txn_advance_read_timestamp]")
{
    const bool evicted = GENERATE(false, true);
    const bool removed = GENERATE(false, true);
    const bool other_first = GENERATE(false, true);
    CAPTURE(evicted, removed, other_first);

    test_home home;
    connection_wrapper conn(home.path);
    test_session aux(conn), other(conn), s(conn);

    aux.begin();
    REQUIRE(aux.put("k", "old") == 0);
    aux.commit("commit_timestamp=10");

    auto change = [&] { REQUIRE((removed ? other.del("k") : other.put("k", "new")) == 0); };
    other.begin();
    s.begin("read_timestamp=10");
    if (other_first)
        change();
    REQUIRE(s.put("own", "own") == 0);
    if (!other_first)
        change();
    other.commit("commit_timestamp=20");

    REQUIRE(wiredtiger_txn_advance_read_timestamp(s.session, 0x20) == 0);
    if (evicted)
        aux.evict("k");

    rows_t expected = {{"own", "own"}};
    if (!removed)
        expected["k"] = "new";
    CHECK(s.rows() == expected);

    if (other_first) {
        REQUIRE(s.put("k", "over") == 0);
        s.commit("commit_timestamp=30");
        expected["k"] = "over";
    } else {
        REQUIRE(s.put("k", "over") == WT_ROLLBACK);
        REQUIRE(s.session->rollback_transaction(s.session, nullptr) == 0);
        expected.erase("own");
    }
    aux.evict("k");
    CHECK(aux.rows() == expected);
}
