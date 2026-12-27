/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.test.db;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

import org.h2.api.ErrorCode;
import org.h2.test.TestBase;
import org.h2.test.TestDb;

/**
 * Tests for MATERIALIZED VIEW.
 */
public class TestMaterializedView extends TestDb {

    /**
     * Run just this test.
     *
     * @param a ignored
     */
    public static void main(String... a) throws Exception {
        TestBase.createCaller().init().testFromMain();
    }

    @Override
    public void test() throws SQLException {
        deleteDb("materializedview");
        test1();
        testRefreshChecksSelectRight();
        testOrReplace();
        deleteDb("materializedview");
    }

    private void test1() throws SQLException {
        Connection conn = getConnection("materializedview");
        Statement stat = conn.createStatement();
        stat.execute("create table test(a int, b int)");
        stat.execute("insert into test values(1, 1)");
        stat.execute("create materialized view test_view as select a, b from test");
        ResultSet rs = stat.executeQuery("select * from test_view");
        assertTrue(rs.next());
        assertEquals(rs.getInt(1), 1);
        assertEquals(rs.getInt(2), 1);
        assertFalse(rs.next());
        stat.execute("insert into test values(2, 2)");
        stat.execute("refresh materialized view test_view");
        rs = stat.executeQuery("select * from test_view");
        assertTrue(rs.next());
        assertEquals(rs.getInt(1), 1);
        assertEquals(rs.getInt(2), 1);
        assertTrue(rs.next());
        assertEquals(rs.getInt(1), 2);
        assertEquals(rs.getInt(2), 2);
        assertFalse(rs.next());
        // cannot drop table until the materialized view is dropped
        assertThrows(ErrorCode.CANNOT_DROP_2, () -> {
            stat.execute("drop table test");
        });
        stat.execute("drop materialized view test_view");
        stat.execute("drop table test");
        conn.close();
    }

    private void testRefreshChecksSelectRight() throws SQLException {
        Connection conn = getConnection("materializedview");
        Statement stat = conn.createStatement();
        stat.execute("create user bob password 'bob'");
        stat.execute("create table secret(id int, data varchar)");
        stat.execute("insert into secret values(1, 'old')");
        stat.execute("grant select on secret to bob");
        stat.execute("create schema bobs authorization bob");

        Connection bobConn = getConnection("materializedview", "bob", getPassword("bob"));
        Statement bob = bobConn.createStatement();
        bob.execute("create materialized view bobs.mv as select data from secret");

        // admin revokes bob's access and changes the underlying data
        stat.execute("revoke select on secret from bob");
        stat.execute("update secret set data = 'new' where id = 1");

        // refresh must not re-read a table bob can no longer select
        assertThrows(ErrorCode.NOT_ENOUGH_RIGHTS_FOR_1, () -> {
            bob.execute("refresh materialized view bobs.mv");
        });
        // the stale snapshot is kept, the forbidden current value is not exposed
        ResultSet rs = bob.executeQuery("select data from bobs.mv");
        assertTrue(rs.next());
        assertEquals("old", rs.getString(1));

        // granting the right back lets bob refresh again
        stat.execute("grant select on secret to bob");
        bob.execute("refresh materialized view bobs.mv");
        rs = bob.executeQuery("select data from bobs.mv");
        assertTrue(rs.next());
        assertEquals("new", rs.getString(1));

        // an admin may always refresh
        stat.execute("update secret set data = 'newest' where id = 1");
        stat.execute("refresh materialized view bobs.mv");

        bobConn.close();
        stat.execute("drop materialized view bobs.mv");
        stat.execute("drop schema bobs");
        stat.execute("drop table secret");
        stat.execute("drop user bob");
        conn.close();
    }

    private void testOrReplace() throws SQLException {
        Connection conn = getConnection("materializedview");
        Statement stat = conn.createStatement();
        stat.execute("create table t1(a int, b int)");
        stat.execute("create table t2(c int)");
        stat.execute("insert into t1 values(1, 10)");
        stat.execute("insert into t2 values(2)");

        // replacing an existing materialized view must succeed
        stat.execute("create materialized view mv as select a from t1");
        stat.execute("create or replace materialized view mv as select a from t1");
        ResultSet rs = stat.executeQuery("select * from mv");
        assertTrue(rs.next());
        assertEquals(rs.getInt(1), 1);
        assertFalse(rs.next());

        // the replacing query may produce different columns
        stat.execute("create or replace materialized view mv as select b, a from t1");
        rs = stat.executeQuery("select * from mv");
        assertTrue(rs.next());
        assertEquals(rs.getInt(1), 10);
        assertEquals(rs.getInt(2), 1);
        assertFalse(rs.next());

        // refresh still works after a replace
        stat.execute("insert into t1 values(3, 30)");
        stat.execute("refresh materialized view mv");
        rs = stat.executeQuery("select * from mv");
        assertTrue(rs.next());
        assertEquals(rs.getInt(1), 10);
        assertTrue(rs.next());
        assertEquals(rs.getInt(1), 30);
        assertFalse(rs.next());

        // a regular view over the materialized view is removed by the
        // replace, because the replace removes the old view (and the
        // queries resolve a materialized view to its underlying table, so
        // the regular view is dropped together with it); the same happens
        // on a plain DROP MATERIALIZED VIEW
        stat.execute("create view v as select * from mv");
        stat.execute("create or replace materialized view mv as select a from t1");
        assertThrows(ErrorCode.TABLE_OR_VIEW_NOT_FOUND_1, stat, "select * from v");

        // dependencies of the replaced definition are removed, so the table
        // that only the old definition used can be dropped
        stat.execute("create materialized view mv_dep as select c from t2");
        stat.execute("create or replace materialized view mv_dep as select a from t1");
        stat.execute("drop table t2");

        // IF NOT EXISTS does not replace the existing view
        stat.execute("create materialized view if not exists mv as select b from t1");
        rs = stat.executeQuery("select * from mv");
        assertEquals(rs.getMetaData().getColumnCount(), 1);

        // OR REPLACE may not replace an object of another type
        stat.execute("create table mv_other(id int)");
        assertThrows(ErrorCode.VIEW_ALREADY_EXISTS_1, stat,
                "create or replace materialized view mv_other as select id from t1");
        stat.execute("drop table mv_other");

        stat.execute("drop materialized view mv_dep");
        stat.execute("drop materialized view mv");
        stat.execute("drop table t1");
        conn.close();
    }

}
