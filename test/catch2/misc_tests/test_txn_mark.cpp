/*-
 * Copyright (c) 2014-present MongoDB, Inc.
 * Copyright (c) 2008-2014 WiredTiger, Inc.
 *	All rights reserved.
 *
 * See the file LICENSE for redistribution information.
 */

/*
 * Rolling a running transaction back to a mark undoes the modifications after the mark, keeps the
 * earlier ones, and leaves a transaction that can write and commit.
 */

#include <catch2/catch.hpp>
#include <filesystem>
#include <map>
#include <string>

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

    const std::string path = "WT_TEST.txn_mark";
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

TEST_CASE("txn mark: undo inserts, updates and removes", "[txn][txn_mark]")
{
    test_home home;
    connection_wrapper conn(home.path);
    test_session s(conn);
    uint64_t again, mark;

    for (const char *key : {"a", "b", "c"})
        REQUIRE(s.put(key, "old") == 0);

    s.begin();
    REQUIRE(s.put("a", "own") == 0);
    REQUIRE(s.put("n", "own") == 0);
    const rows_t before = {{"a", "own"}, {"b", "old"}, {"c", "old"}, {"n", "own"}};

    REQUIRE(wiredtiger_txn_mark(s.session, &mark) == 0);
    REQUIRE(s.put("a", "undone 1") == 0);
    REQUIRE(s.put("a", "undone 2") == 0);
    REQUIRE(s.put("b", "undone") == 0);
    REQUIRE(s.put("m", "undone") == 0);
    REQUIRE(s.del("c") == 0);
    REQUIRE(s.del("n") == 0);
    CHECK(s.rows() == rows_t{{"a", "undone 2"}, {"b", "undone"}, {"m", "undone"}});

    REQUIRE(wiredtiger_txn_rollback_to_mark(s.session, mark) == 0);
    CHECK(s.rows() == before);

    /* Nothing is left to undo. */
    REQUIRE(wiredtiger_txn_mark(s.session, &again) == 0);
    CHECK(again == mark);
    REQUIRE(wiredtiger_txn_rollback_to_mark(s.session, mark) == 0);
    CHECK(s.rows() == before);

    /* The transaction goes on, also with an undone key. */
    REQUIRE(s.put("b", "after") == 0);
    s.commit();
    CHECK(s.rows() == rows_t{{"a", "own"}, {"b", "after"}, {"c", "old"}, {"n", "own"}});
}

TEST_CASE("txn mark: nested marks", "[txn][txn_mark]")
{
    test_home home;
    connection_wrapper conn(home.path);
    test_session s(conn);
    uint64_t inner, outer;

    s.begin();
    REQUIRE(s.put("k", "0") == 0);
    REQUIRE(wiredtiger_txn_mark(s.session, &outer) == 0);
    REQUIRE(s.put("k", "1") == 0);
    REQUIRE(wiredtiger_txn_mark(s.session, &inner) == 0);
    REQUIRE(s.put("k", "2") == 0);
    REQUIRE(wiredtiger_txn_rollback_to_mark(s.session, inner) == 0);
    CHECK(s.rows() == rows_t{{"k", "1"}});
    REQUIRE(s.put("k", "3") == 0);
    REQUIRE(wiredtiger_txn_rollback_to_mark(s.session, outer) == 0);
    CHECK(s.rows() == rows_t{{"k", "0"}});

    /* The inner mark is now after the last modification. */
    CHECK(wiredtiger_txn_rollback_to_mark(s.session, inner) == ENOTSUP);
    s.commit();
    CHECK(s.rows() == rows_t{{"k", "0"}});
}

TEST_CASE("txn mark: an undone key is free for other transactions", "[txn][txn_mark]")
{
    test_home home;
    connection_wrapper conn(home.path);
    test_session a(conn), b(conn);
    uint64_t mark;

    REQUIRE(a.put("k", "old") == 0);
    REQUIRE(a.put("kept", "old") == 0);

    a.begin();
    REQUIRE(a.put("kept", "a") == 0);
    REQUIRE(wiredtiger_txn_mark(a.session, &mark) == 0);
    REQUIRE(a.put("k", "undone") == 0);
    REQUIRE(wiredtiger_txn_rollback_to_mark(a.session, mark) == 0);

    REQUIRE(b.put("k", "b") == 0);
    b.begin();
    CHECK(b.put("kept", "b") == WT_ROLLBACK);
    REQUIRE(b.session->rollback_transaction(b.session, nullptr) == 0);

    /* The open transaction keeps its snapshot. */
    CHECK(a.rows() == rows_t{{"k", "old"}, {"kept", "a"}});
    a.commit();
    CHECK(b.rows() == rows_t{{"k", "b"}, {"kept", "a"}});
}

TEST_CASE("txn mark: eviction before and after the rollback", "[txn][txn_mark]")
{
    test_home home;
    connection_wrapper conn(home.path);
    test_session other(conn), s(conn);
    uint64_t mark;

    for (const char *key : {"a", "b", "c", "z"})
        REQUIRE(other.put(key, "old") == 0);

    s.begin();
    REQUIRE(s.put("a", "own") == 0);
    REQUIRE(wiredtiger_txn_mark(s.session, &mark) == 0);
    REQUIRE(s.put("a", "undone") == 0);
    REQUIRE(s.put("b", "undone") == 0);
    REQUIRE(s.del("c") == 0);
    REQUIRE(other.put("z", "1") == 0);
    other.evict("z");
    CHECK(s.rows() == rows_t{{"a", "undone"}, {"b", "undone"}, {"z", "old"}});

    REQUIRE(wiredtiger_txn_rollback_to_mark(s.session, mark) == 0);
    const rows_t kept = {{"a", "own"}, {"b", "old"}, {"c", "old"}, {"z", "old"}};
    CHECK(s.rows() == kept);
    REQUIRE(other.put("z", "2") == 0);
    other.evict("z");
    CHECK(s.rows() == kept);
    s.commit();
    CHECK(other.rows() == rows_t{{"a", "own"}, {"b", "old"}, {"c", "old"}, {"z", "2"}});
}

TEST_CASE("txn mark: refused calls change nothing", "[txn][txn_mark]")
{
    test_home home;
    connection_wrapper conn(home.path, "create,log=(enabled=true)");
    test_session s(conn);
    uint64_t mark;

    SECTION("no running transaction")
    {
        CHECK(wiredtiger_txn_mark(s.session, &mark) == ENOTSUP);
        CHECK(wiredtiger_txn_rollback_to_mark(s.session, 0) == ENOTSUP);
    }

    SECTION("failed transaction")
    {
        test_session other(conn);
        s.begin();
        REQUIRE(s.put("j", "own") == 0);
        REQUIRE(wiredtiger_txn_mark(s.session, &mark) == 0);
        REQUIRE(other.put("k", "other") == 0);
        REQUIRE(s.put("k", "own") == WT_ROLLBACK);
        CHECK(wiredtiger_txn_mark(s.session, &mark) == ENOTSUP);
        CHECK(wiredtiger_txn_rollback_to_mark(s.session, 0) == ENOTSUP);
        REQUIRE(s.session->rollback_transaction(s.session, nullptr) == 0);
        CHECK(s.rows() == rows_t{{"k", "other"}});
    }

    SECTION("log records")
    {
        REQUIRE(s.session->create(s.session, "table:logged",
                  "key_format=S,value_format=S,log=(enabled=true)") == 0);
        s.begin();
        REQUIRE(s.put("l", "own", "table:logged") == 0);
        REQUIRE(wiredtiger_txn_mark(s.session, &mark) == 0);
        REQUIRE(s.put("k", "own") == 0);
        CHECK(wiredtiger_txn_rollback_to_mark(s.session, mark) == ENOTSUP);
        CHECK(s.rows() == rows_t{{"k", "own"}});
        s.commit();
        CHECK(s.rows() == rows_t{{"k", "own"}});
    }
}
