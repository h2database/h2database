/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.test.db;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;

import org.h2.api.ErrorCode;
import org.h2.api.Trigger;
import org.h2.store.fs.FileUtils;
import org.h2.test.TestBase;
import org.h2.test.TestDb;

/**
 * Access rights tests.
 */
public class TestRights extends TestDb {

    private Statement stat;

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
        testNullPassword();
        testLinkedTableMeta();
        testQueryStatisticsAdminOnly();
        testGrantMore();
        testGrantSchema();
        testRevokeSchema();
        testOpenNonAdminWithMode();
        testLegacyMetaSourceHidden();
        testEstimatedEnvelopeRights();
        testPgRelationSizeRights();
        testDiskSpaceUsedRights();
        testDuplicateKeyInsertOnly();
        testForceViewOwnerRights();
        testRevokeViewOwnerRights();
        testAdminFunctionsInSchemaObjects();
        testDisallowedTables();
        testDropOwnUser();
        testGetTables();
        testDropTempTables();
        // testLowerCaseUser();
        testSchemaRenameUser();
        testAccessRights();
        testSchemaAdminRole();
        testTableRename();
        testSchemaRename();
        testSchemaDrop();
        testDropTable();
        testSchemaOwner();
        deleteDb("rights");
    }

    private void testNullPassword() throws SQLException {
        deleteDb("rights");
        Connection conn = getConnection("rights");
        stat = conn.createStatement();
        stat.execute("create user test password null");
        stat.execute("alter user test set password null");
        stat.execute("create user test2 salt null hash null");
        stat.execute("alter user test set salt null hash null");
        conn.close();
    }

    private void testLinkedTableMeta() throws SQLException {
        deleteDb("rights");
        try (Connection conn = getConnection("rights;OLD_INFORMATION_SCHEMA=TRUE")) {
            stat = conn.createStatement();
            stat.execute("create user test password 'test'");
            stat.execute("create linked table test" +
                    "(null, 'jdbc:h2:mem:', 'sa', 'sa', 'DUAL')");
            // password is invisible to non-admin
            Connection conn2 = getConnection(
                    "rights", "test", getPassword("test"));
            Statement stat2 = conn2.createStatement();
            ResultSet rs = stat2.executeQuery(
                    "select * from information_schema.tables " +
                    "where table_name = 'TEST'");
            assertTrue(rs.next());
            ResultSetMetaData meta = rs.getMetaData();
            for (int i = 1; i <= meta.getColumnCount(); i++) {
                String s = rs.getString(i);
                assertFalse(s != null && s.contains("'sa'"));
            }
            conn2.close();
            // password is visible to admin
            rs = stat.executeQuery(
                    "select * from information_schema.tables " +
                    "where table_name = 'TEST'");
            assertTrue(rs.next());
            meta = rs.getMetaData();
            boolean foundPassword = false;
            for (int i = 1; i <= meta.getColumnCount(); i++) {
                String s = rs.getString(i);
                if (s != null && s.contains("'sa'")) {
                    foundPassword = true;
                }
            }
            assertTrue(foundPassword);
            conn2.close();

            stat.execute("drop table test");
        }
    }

    private void testQueryStatisticsAdminOnly() throws SQLException {
        deleteDb("rights");
        try (Connection conn = getConnection("rights")) {
            stat = conn.createStatement();
            stat.execute("create user test password 'test'");
            stat.execute("set query_statistics true");
            stat.execute("create table secret(v varchar)");
            stat.execute("insert into secret values ('secret value')");
            // statements of other sessions are invisible to non-admin
            for (String url : new String[] { "rights", "rights;OLD_INFORMATION_SCHEMA=TRUE" }) {
                try (Connection conn2 = getConnection(url, "test", getPassword("test"))) {
                    ResultSet rs = conn2.createStatement().executeQuery(
                            "select sql_statement from information_schema.query_statistics");
                    assertFalse(rs.next());
                }
            }
            // and visible to admin
            ResultSet rs = stat.executeQuery("select sql_statement from information_schema.query_statistics "
                    + "where sql_statement like 'insert into secret%'");
            assertTrue(rs.next());
            stat.execute("set query_statistics false");
        }
    }

    private void testGrantMore() throws SQLException {
        deleteDb("rights");
        Connection conn = getConnection("rights");
        stat = conn.createStatement();
        stat.execute("create role new_role");
        stat.execute("create table test(id int)");
        stat.execute("grant select on test to new_role");
        ResultSet rs = stat.executeQuery(
                "select * from information_schema.table_privileges");
        assertTrue(rs.next());
        assertFalse(rs.next());
        stat.execute("grant insert on test to new_role");
        rs = stat.executeQuery(
                "select * from information_schema.table_privileges");
        assertTrue(rs.next());
        assertTrue(rs.next());
        assertFalse(rs.next());
        stat.execute("drop table test");
        stat.execute("drop role new_role");
        conn.close();
    }

    private void testGrantSchema() throws SQLException {
        deleteDb("rights");
        Connection connAdmin = getConnection("rights");
        // Test with user
        Statement statAdmin = connAdmin.createStatement();
        statAdmin.execute("create user test_user password 'test'");
        statAdmin.execute("create table test1(id int)");
        statAdmin.execute("create table test2(id int)");
        statAdmin.execute("create table test3(id int)");
        statAdmin.execute("grant insert on schema public to test_user");
        statAdmin.execute("create table test4(id int)");

        Connection conn = getConnection("rights", "test_user", getPassword("test"));
        Statement stat = conn.createStatement();
        // Must proceed
        stat.execute("insert into test1 values (1)");
        stat.execute("insert into test2 values (1)");
        stat.execute("insert into test3 values (1)");
        stat.execute("insert into test4 values (1)");
        // Must not proceed
        assertThrows(ErrorCode.NOT_ENOUGH_RIGHTS_FOR_1, stat, "select * from test1");
        assertThrows(ErrorCode.NOT_ENOUGH_RIGHTS_FOR_1, stat, "select * from test2");
        assertThrows(ErrorCode.NOT_ENOUGH_RIGHTS_FOR_1, stat, "select * from test3");
        assertThrows(ErrorCode.NOT_ENOUGH_RIGHTS_FOR_1, stat, "select * from test4");

        // Test with role
        statAdmin.execute("create role test_role");
        statAdmin.execute("grant test_role to test_user");
        statAdmin.execute("grant select on schema public to test_role");
        // create the table after grant
        statAdmin.execute("create table test5(id int)");

        // Must proceed
        stat.execute("insert into test1 values (2)");
        stat.execute("insert into test2 values (2)");
        stat.execute("insert into test3 values (2)");
        stat.execute("insert into test4 values (2)");
        stat.execute("insert into test5 values (1)");
        stat.execute("select * from test1");
        stat.execute("select * from test2");
        stat.execute("select * from test3");
        stat.execute("select * from test4");
        stat.execute("select * from test5");

        conn.close();

        connAdmin.close();
        deleteDb("rights");
    }

    private void testRevokeSchema() throws SQLException {
        deleteDb("rights");
        Connection connAdmin = getConnection("rights");
        Statement statAdmin = connAdmin.createStatement();

        // Test with user
        statAdmin = connAdmin.createStatement();
        statAdmin.execute("create user test_user password 'test'");
        statAdmin.execute("create table test1(id int)");
        statAdmin.execute("create table test2(id int)");
        statAdmin.execute("create table test3(id int)");
        statAdmin.execute("grant insert on schema public to test_user");

        Connection conn = getConnection("rights", "test_user", getPassword("test"));
        Statement stat = conn.createStatement();
        // Must proceed
        stat.execute("insert into test1 values (1)");
        stat.execute("insert into test2 values (1)");
        stat.execute("insert into test3 values (1)");

        statAdmin.execute("revoke insert on schema public from test_user");
        statAdmin.execute("create table test4(id int)");

        // Must not proceed
        assertThrows(ErrorCode.NOT_ENOUGH_RIGHTS_FOR_1,
                stat, "insert into test1 values (2)");
        assertThrows(ErrorCode.NOT_ENOUGH_RIGHTS_FOR_1,
                stat, "insert into test2 values (2)");
        assertThrows(ErrorCode.NOT_ENOUGH_RIGHTS_FOR_1,
                stat, "insert into test3 values (2)");
        assertThrows(ErrorCode.NOT_ENOUGH_RIGHTS_FOR_1,
                stat, "insert into test4 values (2)");

        // Test with role
        statAdmin.execute("create role test_role");
        statAdmin.execute("grant test_role to test_user");
        statAdmin.execute("grant select on schema public to test_role");

        // Must proceed
        stat.execute("select * from test1");
        stat.execute("select * from test2");
        stat.execute("select * from test3");
        stat.execute("select * from test4");

        statAdmin.execute("revoke select on schema public from test_role");
        statAdmin.execute("create table test5(id int)");

        // Must not proceed
        assertThrows(ErrorCode.NOT_ENOUGH_RIGHTS_FOR_1,
                stat, "select * from test1");
        assertThrows(ErrorCode.NOT_ENOUGH_RIGHTS_FOR_1,
                stat, "select * from test2");
        assertThrows(ErrorCode.NOT_ENOUGH_RIGHTS_FOR_1,
                stat, "select * from test3");
        assertThrows(ErrorCode.NOT_ENOUGH_RIGHTS_FOR_1,
                stat, "select * from test4");
        assertThrows(ErrorCode.NOT_ENOUGH_RIGHTS_FOR_1,
                stat, "select * from test5");

        conn.close();
        connAdmin.close();
        deleteDb("rights");
    }

    private void testOpenNonAdminWithMode() throws SQLException {
        if (config.memory) {
            return;
        }
        deleteDb("rights");
        Connection conn = getConnection(
                    "rights;MODE=MYSQL");
        stat = conn.createStatement();
        stat.execute("create user test password 'test'");
        Connection conn2 = getConnection(
                    "rights;MODE=MYSQL", "test", getPassword("test"));
        conn2.close();
        conn.close();
        if (config.memory) {
            return;
        }
        // if opening alone
        conn2 = getConnection("rights;MODE=MYSQL", "test", getPassword("test"));
        conn2.close();
        // if opening as the second connection
        conn = getConnection("rights;MODE=MYSQL");
        conn2 = getConnection("rights;MODE=MYSQL", "test", getPassword("test"));
        conn2.close();
        stat = conn.createStatement();
        stat.execute("drop user test");
        conn.close();
    }

    private void testLegacyMetaSourceHidden() throws SQLException {
        deleteDb("rights");
        Connection conn = getConnection("rights;OLD_INFORMATION_SCHEMA=TRUE");
        stat = conn.createStatement();
        stat.execute("create table test(id int)");
        stat.execute("create alias secret_fn as 'String f() { return \"secret\"; }'");
        stat.execute("create trigger secret_trigger before insert on test as 'org.h2.api.Trigger create() {"
                + " return new org.h2.api.Trigger() {"
                + " public void fire(Connection conn, Object[] oldRow, Object[] newRow) {} }; }'");
        stat.execute("create user test password 'test'");
        ResultSet rs = stat.executeQuery(
                "select source from information_schema.function_aliases where alias_name = 'SECRET_FN'");
        assertTrue(rs.next());
        assertContains(rs.getString(1), "secret");
        rs = stat.executeQuery("select sql from information_schema.triggers where trigger_name = 'SECRET_TRIGGER'");
        assertTrue(rs.next());
        assertContains(rs.getString(1), "org.h2.api.Trigger");
        Connection conn2 = getConnection("rights;OLD_INFORMATION_SCHEMA=TRUE", "test", getPassword("test"));
        Statement stat2 = conn2.createStatement();
        rs = stat2.executeQuery(
                "select source from information_schema.function_aliases where alias_name = 'SECRET_FN'");
        assertTrue(rs.next());
        assertNull(rs.getString(1));
        rs = stat2.executeQuery("select sql from information_schema.triggers where trigger_name = 'SECRET_TRIGGER'");
        assertTrue(rs.next());
        assertNull(rs.getString(1));
        conn2.close();
        conn.close();
    }

    private void testEstimatedEnvelopeRights() throws SQLException {
        deleteDb("rights");
        Connection conn = getConnection("rights");
        stat = conn.createStatement();
        stat.execute("create table test(id int, g geometry)");
        stat.execute("create spatial index test_g on test(g)");
        stat.execute("insert into test values (1, 'POINT (12.5 41.75)')");
        stat.execute("create user test password 'test'");
        ResultSet rs = stat.executeQuery("call estimated_envelope('TEST', 'G')");
        assertTrue(rs.next());
        assertEquals("POINT (12.5 41.75)", rs.getString(1));
        Connection conn2 = getConnection("rights", "test", getPassword("test"));
        Statement stat2 = conn2.createStatement();
        assertThrows(ErrorCode.NOT_ENOUGH_RIGHTS_FOR_1, stat2, "call estimated_envelope('PUBLIC.TEST', 'G')");
        stat.execute("grant select on test to test");
        rs = stat2.executeQuery("call estimated_envelope('PUBLIC.TEST', 'G')");
        assertTrue(rs.next());
        assertEquals("POINT (12.5 41.75)", rs.getString(1));
        conn2.close();
        conn.close();
    }

    private void testPgRelationSizeRights() throws SQLException {
        deleteDb("rights-pg");
        Connection conn = getConnection("rights-pg;MODE=PostgreSQL");
        stat = conn.createStatement();
        stat.execute("create table test(id int primary key)");
        stat.execute("insert into test values (1)");
        stat.execute("create user test password 'test'");
        ResultSet rs = stat.executeQuery("call pg_relation_size('TEST')");
        assertTrue(rs.next());
        assertTrue(rs.getLong(1) >= 0);
        Connection conn2 = getConnection("rights-pg;MODE=PostgreSQL", "test", getPassword("test"));
        Statement stat2 = conn2.createStatement();
        assertThrows(ErrorCode.NOT_ENOUGH_RIGHTS_FOR_1, stat2,
                "call pg_relation_size('PUBLIC.TEST')");
        assertThrows(ErrorCode.NOT_ENOUGH_RIGHTS_FOR_1, stat2,
                "call pg_total_relation_size('PUBLIC.TEST')");
        // resolve the table OID to test the by-OID resolution path as well
        stat.execute("set mode regular");
        rs = stat.executeQuery("call db_object_id('TABLE', 'PUBLIC', 'TEST')");
        rs.next();
        int oid = rs.getInt(1);
        stat.execute("set mode postgresql");
        assertThrows(ErrorCode.NOT_ENOUGH_RIGHTS_FOR_1, stat2,
                "call pg_relation_size(" + oid + ")");
        stat.execute("grant select on test to test");
        rs = stat2.executeQuery("call pg_relation_size('PUBLIC.TEST')");
        assertTrue(rs.next());
        assertTrue(rs.getLong(1) >= 0);
        rs = stat2.executeQuery("call pg_total_relation_size('PUBLIC.TEST')");
        assertTrue(rs.next());
        assertTrue(rs.getLong(1) >= 0);
        conn2.close();
        conn.close();
    }

    private void testDiskSpaceUsedRights() throws SQLException {
        deleteDb("rights");
        Connection conn = getConnection("rights");
        stat = conn.createStatement();
        stat.execute("create table test(id int primary key)");
        stat.execute("insert into test values (1)");
        stat.execute("create user test password 'test'");
        ResultSet rs = stat.executeQuery("call disk_space_used('TEST')");
        assertTrue(rs.next());
        assertTrue(rs.getLong(1) >= 0);
        Connection conn2 = getConnection("rights", "test", getPassword("test"));
        Statement stat2 = conn2.createStatement();
        assertThrows(ErrorCode.NOT_ENOUGH_RIGHTS_FOR_1, stat2, "call disk_space_used('PUBLIC.TEST')");
        stat.execute("grant select on test to test");
        rs = stat2.executeQuery("call disk_space_used('PUBLIC.TEST')");
        assertTrue(rs.next());
        assertTrue(rs.getLong(1) >= 0);
        conn2.close();
        conn.close();
    }

    private void testDuplicateKeyInsertOnly() throws SQLException {
        deleteDb("rights");
        try (Connection conn = getConnection("rights")) {
            stat = conn.createStatement();
            stat.execute("create table secret(id int primary key, v varchar)");
            stat.execute("insert into secret values (1, 'secret value')");
            stat.execute("create user test password 'test'");
            stat.execute("grant insert on secret to test");
            try (Connection conn2 = getConnection("rights", "test", getPassword("test"))) {
                Statement stat2 = conn2.createStatement();
                assertThrows(ErrorCode.NOT_ENOUGH_RIGHTS_FOR_1, stat2, "select * from secret");
                try {
                    stat2.execute("insert into secret(id) values 1");
                    fail();
                } catch (SQLException e) {
                    assertEquals(ErrorCode.DUPLICATE_KEY_1, e.getErrorCode());
                    assertFalse(e.getMessage(), e.getMessage().contains("secret value"));
                }
            }
        }
    }

    private void testRevokeViewOwnerRights() throws SQLException {
        deleteDb("rights");
        try (Connection conn = getConnection("rights")) {
            stat = conn.createStatement();
            stat.execute("create table secret(id int primary key, ssn varchar)");
            stat.execute("insert into secret values (1, '123-45-6789')");
            stat.execute("create user low password 'low'");
            stat.execute("create schema lows authorization low");
            stat.execute("create role reader");
            stat.execute("grant select on secret to low");
            try (Connection connLow = getConnection("rights", "low", getPassword("low"))) {
                Statement statLow = connLow.createStatement();
                statLow.execute("create view lows.v as select id from public.secret");
                assertSingleValue(statLow, "select id from lows.v", 1);
                // the view must not keep exposing the table after the owner
                // loses the right on it
                stat.execute("revoke select on secret from low");
                assertThrows(ErrorCode.NOT_ENOUGH_RIGHTS_FOR_1, statLow, "select * from public.secret");
                assertThrows(ErrorCode.VIEW_IS_INVALID_2, statLow, "select * from lows.v");
                // the same for a right held through a role
                stat.execute("grant select on secret to reader");
                stat.execute("grant reader to low");
                statLow.execute("alter view lows.v recompile");
                assertSingleValue(statLow, "select id from lows.v", 1);
                stat.execute("revoke reader from low");
                assertThrows(ErrorCode.VIEW_IS_INVALID_2, statLow, "select * from lows.v");
                stat.execute("grant reader to low");
                statLow.execute("alter view lows.v recompile");
                assertSingleValue(statLow, "select id from lows.v", 1);
                stat.execute("drop role reader");
                assertThrows(ErrorCode.VIEW_IS_INVALID_2, statLow, "select * from lows.v");
                // and for an owner that is no longer an admin
                stat.execute("alter user low admin true");
                statLow.execute("alter view lows.v recompile");
                assertSingleValue(statLow, "select id from lows.v", 1);
                stat.execute("alter user low admin false");
                assertThrows(ErrorCode.VIEW_IS_INVALID_2, statLow, "select * from lows.v");
            }
        }
        deleteDb("rights");
    }

    private void testAdminFunctionsInSchemaObjects() throws SQLException {
        deleteDb("rights");
        String fileName = getBaseDir() + "/rights_file_write.txt";
        FileUtils.delete(fileName);
        String fileWrite = "file_write(X'41', '" + fileName + "')";
        try (Connection conn = getConnection("rights")) {
            stat = conn.createStatement();
            stat.execute("create user low password 'low'");
            stat.execute("create schema lows authorization low");
            try (Connection connLow = getConnection("rights", "low", getPassword("low"))) {
                Statement statLow = connLow.createStatement();
                // these objects are evaluated in the session of whoever reads
                // or writes them, so an admin would run the function
                assertThrows(ErrorCode.ADMIN_RIGHTS_REQUIRED, statLow,
                        "create view lows.v as select " + fileWrite + " w");
                assertThrows(ErrorCode.ADMIN_RIGHTS_REQUIRED, statLow,
                        "create table lows.t(id int, w bigint default " + fileWrite + ')');
                assertThrows(ErrorCode.ADMIN_RIGHTS_REQUIRED, statLow,
                        "create table lows.t(id int check (" + fileWrite + " > 0))");
                assertThrows(ErrorCode.ADMIN_RIGHTS_REQUIRED, statLow,
                        "create table lows.t(id int, w bigint generated always as (" + fileWrite + "))");
                assertThrows(ErrorCode.ADMIN_RIGHTS_REQUIRED, statLow,
                        "create view lows.v as select csvwrite('" + fileName + "', 'select 1') w");
                assertThrows(ErrorCode.ADMIN_RIGHTS_REQUIRED, statLow,
                        "create view lows.v as select * " +
                        "from link_schema('X', '', 'jdbc:h2:mem:', 'sa', 'sa', 'PUBLIC')");
                assertThrows(ErrorCode.ADMIN_RIGHTS_REQUIRED, statLow,
                        "create table lows.t(id int, s varchar default db_object_sql('USER', 'SA'))");
                assertThrows(ErrorCode.ADMIN_RIGHTS_REQUIRED, statLow,
                        "create view lows.v as select abort_session(0) a");
                statLow.execute("create force view lows.f as select " + fileWrite + " w");
                assertThrows(ErrorCode.VIEW_IS_INVALID_2, stat, "select * from lows.f");
            }
            assertSingleValue(stat, "select " + fileWrite, 1);
            assertTrue(FileUtils.exists(fileName));
            FileUtils.delete(fileName);
        }
        if (!config.memory) {
            // reopening compiles the force view with the system session
            try (Connection conn = getConnection("rights")) {
                assertThrows(ErrorCode.VIEW_IS_INVALID_2, conn.createStatement(), "select * from lows.f");
            }
        }
        assertFalse(FileUtils.exists(fileName));
        deleteDb("rights");
    }

    private void testForceViewOwnerRights() throws SQLException {
        if (config.memory) {
            // the view is recompiled when the database is reopened
            return;
        }
        deleteDb("rights");
        try (Connection conn = getConnection("rights")) {
            stat = conn.createStatement();
            stat.execute("create table secret(id int primary key, ssn varchar)");
            stat.execute("insert into secret values (1, '123-45-6789')");
            stat.execute("create user low password 'low'");
            stat.execute("create schema lows authorization low");
            try (Connection connLow = getConnection("rights", "low", getPassword("low"))) {
                Statement statLow = connLow.createStatement();
                assertThrows(ErrorCode.NOT_ENOUGH_RIGHTS_FOR_1, statLow, "select * from public.secret");
                // FORCE stores the create SQL although LOW has no right on the table
                statLow.execute("create force view lows.v as select * from public.secret");
                assertThrows(ErrorCode.VIEW_IS_INVALID_2, statLow, "select * from lows.v");
            }
        }
        // reopening recompiles the view with the system session; it must stay
        // invalid instead of becoming readable to its owner
        try (Connection connLow = getConnection("rights", "low", getPassword("low"))) {
            Statement statLow = connLow.createStatement();
            assertThrows(ErrorCode.NOT_ENOUGH_RIGHTS_FOR_1, statLow, "select * from public.secret");
            assertThrows(ErrorCode.VIEW_IS_INVALID_2, statLow, "select * from lows.v");
        }
        // once the owner is granted the right the view is valid again after a reopen
        try (Connection conn = getConnection("rights")) {
            conn.createStatement().execute("grant select on public.secret to low");
        }
        try (Connection connLow = getConnection("rights", "low", getPassword("low"))) {
            ResultSet rs = connLow.createStatement().executeQuery("select ssn from lows.v");
            assertTrue(rs.next());
            assertEquals("123-45-6789", rs.getString(1));
        }
        deleteDb("rights");
    }

    private void testDisallowedTables() throws SQLException {
        deleteDb("rights");
        Connection conn = getConnection("rights");
        stat = conn.createStatement();

        stat.execute("CREATE USER IF NOT EXISTS TEST PASSWORD 'TEST'");
        stat.execute("CREATE ROLE TEST_ROLE");
        stat.execute("CREATE TABLE ADMIN_ONLY(ID INT)");
        stat.execute("CREATE TABLE TEST(ID INT)");
        stat.execute("GRANT ALL ON TEST TO TEST");
        Connection conn2 = getConnection("rights", "TEST", getPassword("TEST"));
        Statement stat2 = conn2.createStatement();

        String sql = "select * from admin_only where 1=0";
        stat.execute(sql);
        assertThrows(ErrorCode.NOT_ENOUGH_RIGHTS_FOR_1, stat2).execute(sql);

        DatabaseMetaData meta = conn2.getMetaData();
        ResultSet rs;
        rs = meta.getTables(null, "PUBLIC", "%", new String[]{"TABLE", "VIEW", "SEQUENCE"});
        assertTrue(rs.next());
        assertTrue(rs.next());
        assertFalse(rs.next());
        for (String s : new String[] {
                "information_schema.settings where setting_name='property.java.runtime.version'",
                "information_schema.users where user_name='SA'",
                "information_schema.roles",
                "information_schema.rights",
                "information_schema.sessions where user_name='SA'"
                }) {
            rs = stat2.executeQuery("select * from " + s);
            assertFalse(rs.next());
            rs = stat.executeQuery("select * from " + s);
            assertTrue(rs.next());
        }
        conn2.close();
        conn.close();
    }
    private void testDropOwnUser() throws SQLException {
        deleteDb("rights");
        String user = getUser().toUpperCase();
        Connection conn = getConnection("rights");
        stat = conn.createStatement();
        assertThrows(ErrorCode.CANNOT_DROP_CURRENT_USER, stat).
                execute("DROP USER " + user);
        stat.execute("CREATE USER TEST PASSWORD 'TEST' ADMIN");
        stat.execute("DROP USER " + user);
        conn.close();
        if (!config.memory) {
            assertThrows(ErrorCode.WRONG_USER_OR_PASSWORD, () -> getConnection("rights"));
        }
    }

//    public void testLowerCaseUser() throws SQLException {
    // Documentation: for compatibility,
    // only unquoted or uppercase user names are allowed.
//        deleteDb("rights");
//        Connection conn = getConnection("rights");
//        stat = conn.createStatement();
//        stat.execute("CREATE USER \"TEST1\" PASSWORD 'abc'");
//        stat.execute("CREATE USER \"Test2\" PASSWORD 'abc'");
//        conn.close();
//        conn = getConnection("rights", "TEST1", "abc");
//        conn.close();
//        conn = getConnection("rights", "Test2", "abc");
//        conn.close();
//    }

    private void testGetTables() throws SQLException {
        deleteDb("rights");
        Connection conn = getConnection("rights");
        stat = conn.createStatement();

        stat.execute("CREATE USER IF NOT EXISTS TEST PASSWORD 'TEST'");
        stat.execute("CREATE TABLE TEST(ID INT)");
        stat.execute("GRANT ALL ON TABLE TEST TO TEST");
        Connection conn2 = getConnection("rights", "TEST", getPassword("TEST"));
        DatabaseMetaData meta = conn2.getMetaData();
        meta.getTables(null, null, "%", new String[]{"TABLE", "VIEW", "SEQUENCE"});
        conn2.close();
        conn.close();
    }

    private void testDropTempTables() throws SQLException {
        deleteDb("rights");
        Connection conn = getConnection("rights");
        stat = conn.createStatement();
        stat.execute("CREATE USER IF NOT EXISTS READER PASSWORD 'READER'");
        stat.execute("CREATE TABLE TEST(ID INT)");
        Connection conn2 = getConnection("rights", "READER", getPassword("READER"));
        Statement stat2 = conn2.createStatement();
        assertThrows(ErrorCode.NOT_ENOUGH_RIGHTS_FOR_1, stat2).
                execute("SELECT * FROM TEST");
        stat2.execute("CREATE LOCAL TEMPORARY TABLE IF NOT EXISTS MY_TEST(ID INT)");
        stat2.execute("INSERT INTO MY_TEST VALUES(1)");
        stat2.execute("SELECT * FROM MY_TEST");
        stat2.execute("DROP TABLE MY_TEST");
        conn2.close();
        conn.close();
    }

    private void testSchemaRenameUser() throws SQLException {
        if (config.memory) {
            return;
        }
        deleteDb("rights");
        Connection conn = getConnection("rights");
        stat = conn.createStatement();
        stat.execute("create user test password ''");
        stat.execute("create schema b authorization test");
        stat.execute("create table b.test(id int)");
        stat.execute("alter user test rename to test1");
        conn.close();
        conn = getConnection("rights");
        stat = conn.createStatement();
        stat.execute("select * from b.test");
        assertThrows(ErrorCode.CANNOT_DROP_2, stat).
                execute("drop user test1");
        stat.execute("drop schema b cascade");
        stat.execute("drop user test1");
        conn.close();
    }

    private void testSchemaAdminRole() throws SQLException {
        if (config.memory) {
            return;
        }

        deleteDb("rights");
        Connection conn = getConnection("rights");
        stat = conn.createStatement();
        // default table type
        testTableType(conn, "MEMORY");
        testTableType(conn, "CACHED");

        /* make sure admin can still do it. */

        executeSuccess("CREATE USER SCHEMA_CREATOR PASSWORD 'xyz'");

        executeSuccess("CREATE SCHEMA SCHEMA_RIGHT_TEST");
        executeSuccess("ALTER SCHEMA SCHEMA_RIGHT_TEST " +
                "RENAME TO SCHEMA_RIGHT_TEST_RENAMED");
        executeSuccess("DROP SCHEMA SCHEMA_RIGHT_TEST_RENAMED");

        /* create this for tests below */
        executeSuccess("CREATE SCHEMA SCHEMA_RIGHT_TEST_EXISTS");
        executeSuccess("CREATE TABLE SCHEMA_RIGHT_TEST_EXISTS.TEST_EXISTS" +
                "(ID INT PRIMARY KEY, NAME VARCHAR)");
        conn.close();

        String url = "rights";

        // try and fail (no rights yet)
        conn = getConnection(url, "SCHEMA_CREATOR", getPassword("xyz"));
        stat = conn.createStatement();
        assertThrows(ErrorCode.ADMIN_RIGHTS_REQUIRED, stat).execute(
                "CREATE SCHEMA SCHEMA_RIGHT_TEST_WILL_FAIL");
        assertThrows(ErrorCode.ADMIN_RIGHTS_REQUIRED, stat).execute(
                "ALTER SCHEMA SCHEMA_RIGHT_TEST_EXISTS RENAME TO SCHEMA_RIGHT_TEST_WILL_FAIL");
        assertThrows(ErrorCode.NOT_ENOUGH_RIGHTS_FOR_1, stat).execute(
                "DROP SCHEMA SCHEMA_RIGHT_TEST_EXISTS");
        conn.close();

        // grant the right
        conn = getConnection("rights");
        stat = conn.createStatement();
        executeSuccess("GRANT ALTER ANY SCHEMA TO SCHEMA_CREATOR");
        conn.close();

        // try and succeed
        conn = getConnection(url, "SCHEMA_CREATOR", getPassword("xyz"));
        stat = conn.createStatement();

        // should be able to create a schema and manipulate tables on that
        // schema...
        executeSuccess("CREATE SCHEMA SCHEMA_RIGHT_TEST");
        executeSuccess("ALTER SCHEMA SCHEMA_RIGHT_TEST RENAME TO S");
        executeSuccess("CREATE TABLE S.TEST(ID INT PRIMARY KEY, NAME VARCHAR)");
        executeSuccess("ALTER TABLE S.TEST ADD COLUMN QUESTION VARCHAR");
        executeSuccess("INSERT INTO  S.TEST (ID, NAME) VALUES (42, 'Adams')");
        executeSuccess("UPDATE S.TEST Set NAME = 'Douglas'");
        executeSuccess("DELETE FROM S.TEST");
        executeSuccess("DROP SCHEMA S CASCADE");

        // ...and on other schemata
        executeSuccess("CREATE TABLE TEST(ID INT PRIMARY KEY, NAME VARCHAR)");
        executeSuccess("ALTER TABLE TEST ADD COLUMN QUESTION VARCHAR");
        executeSuccess("INSERT INTO  TEST (ID, NAME) VALUES (42, 'Adams')");
        executeSuccess("UPDATE TEST Set NAME = 'Douglas'");
        executeSuccess("DELETE FROM TEST");

        conn.close();

        // revoke the right
        conn = getConnection("rights");
        stat = conn.createStatement();
        executeSuccess("REVOKE ALTER ANY SCHEMA FROM SCHEMA_CREATOR");
        conn.close();

        // try again and fail
        conn = getConnection(url, "SCHEMA_CREATOR", getPassword("xyz"));
        stat = conn.createStatement();
        assertThrows(ErrorCode.ADMIN_RIGHTS_REQUIRED, stat).
            execute("CREATE SCHEMA SCHEMA_RIGHT_TEST");
        assertThrows(ErrorCode.ADMIN_RIGHTS_REQUIRED, stat).
            execute("ALTER SCHEMA SCHEMA_RIGHT_TEST_EXISTS " +
                    "RENAME TO SCHEMA_RIGHT_TEST_RENAMED");
        assertThrows(ErrorCode.NOT_ENOUGH_RIGHTS_FOR_1, stat).
            execute("DROP SCHEMA SCHEMA_RIGHT_TEST_EXISTS");
        assertThrows(ErrorCode.NOT_ENOUGH_RIGHTS_FOR_1, stat).
        execute("CREATE TABLE SCHEMA_RIGHT_TEST_EXISTS.TEST" +
                "(ID INT PRIMARY KEY, NAME VARCHAR)");
        assertThrows(ErrorCode.NOT_ENOUGH_RIGHTS_FOR_1, stat).
        execute("INSERT INTO  SCHEMA_RIGHT_TEST_EXISTS.TEST_EXISTS " +
                "(ID, NAME) VALUES (42, 'Adams')");
        assertThrows(ErrorCode.NOT_ENOUGH_RIGHTS_FOR_1, stat).
        execute("UPDATE SCHEMA_RIGHT_TEST_EXISTS.TEST_EXISTS Set NAME = 'Douglas'");
        assertThrows(ErrorCode.NOT_ENOUGH_RIGHTS_FOR_1, stat).
        execute("DELETE FROM SCHEMA_RIGHT_TEST_EXISTS.TEST_EXISTS");
        conn.close();
    }

    private void testTableRename() throws SQLException {
        if (config.memory) {
            return;
        }
        deleteDb("rights");
        Connection conn = getConnection("rights");
        stat = conn.createStatement();
        stat.execute("create user test password '' admin");
        stat.execute("create schema b");
        stat.execute("create table b.t1(id int)");
        stat.execute("grant select on b.t1 to test");
        stat.execute("alter table b.t1 rename to b.t2");
        conn.close();
        conn = getConnection("rights");
        stat = conn.createStatement();
        stat.execute("drop user test");
        conn.close();
    }

    private void testSchemaRename() throws SQLException {
        if (config.memory) {
            return;
        }
        deleteDb("rights");
        Connection conn = getConnection("rights");
        stat = conn.createStatement();
        stat.execute("create user test password '' admin");
        stat.execute("create schema b");
        stat.execute("grant select on schema b to test");
        stat.execute("alter schema b rename to c");
        conn.close();
        conn = getConnection("rights");
        stat = conn.createStatement();
        stat.execute("drop user test");
        conn.close();
    }

    private void testSchemaDrop() throws SQLException {
        if (config.memory) {
            return;
        }
        deleteDb("rights");
        Connection conn = getConnection("rights");
        stat = conn.createStatement();
        stat.execute("create user test password '' admin");
        stat.execute("create schema b");
        stat.execute("grant select on schema b to test");
        stat.execute("drop schema b cascade");
        conn.close();
        conn = getConnection("rights");
        stat = conn.createStatement();
        stat.execute("drop user test");
        conn.close();
    }

    private void testAccessRights() throws SQLException {
        if (config.memory) {
            return;
        }

        deleteDb("rights");
        Connection conn = getConnection("rights");
        stat = conn.createStatement();
        // default table type
        testTableType(conn, "MEMORY");
        testTableType(conn, "CACHED");

        // rights on tables and views
        executeSuccess("CREATE USER PASS_READER PASSWORD 'abc'");
        executeSuccess("CREATE TABLE TEST(ID INT PRIMARY KEY, NAME VARCHAR)");
        executeSuccess("CREATE TABLE PASS(ID INT PRIMARY KEY, " +
                "NAME VARCHAR, PASSWORD VARCHAR)");
        executeSuccess("CREATE VIEW PASS_NAME AS SELECT ID, NAME FROM PASS");
        executeSuccess("GRANT SELECT ON PASS_NAME TO PASS_READER");
        executeSuccess("GRANT SELECT, INSERT, UPDATE ON TEST TO PASS_READER");
        conn.close();

        String url = "rights";
        conn = getConnection(url, "PASS_READER", getPassword("abc"));
        stat = conn.createStatement();
        executeSuccess("SELECT * FROM PASS_NAME");
        executeSuccess("SELECT * FROM (SELECT * FROM PASS_NAME)");
        executeSuccess("SELECT (SELECT NAME FROM PASS_NAME) P FROM PASS_NAME");
        executeError("SELECT (SELECT PASSWORD FROM PASS) P FROM PASS_NAME");
        executeError("SELECT * FROM PASS");
        executeError("INSERT INTO TEST SELECT 1, PASSWORD FROM PASS");
        executeError("INSERT INTO TEST VALUES(SELECT PASSWORD FROM PASS)");
        executeError("UPDATE TEST SET NAME=(SELECT PASSWORD FROM PASS)");
        executeError("DELETE FROM TEST WHERE NAME=(SELECT PASSWORD FROM PASS)");
        executeError("SELECT * FROM (SELECT * FROM PASS)");
        assertThrows(ErrorCode.TABLE_OR_VIEW_NOT_FOUND_1, stat).
                execute("CREATE VIEW X AS SELECT * FROM PASS_READER");
        assertThrows(ErrorCode.NOT_ENOUGH_RIGHTS_FOR_1, stat).
                execute("CREATE VIEW X AS SELECT * FROM PASS_NAME");
        conn.close();

        conn = getConnection("rights");
        stat = conn.createStatement();

        executeSuccess("DROP TABLE TEST");
        executeSuccess("CREATE USER TEST PASSWORD 'abc'");
        executeSuccess("ALTER USER TEST ADMIN TRUE");
        executeSuccess("CREATE TABLE TEST(ID INT)");
        executeSuccess("CREATE SCHEMA SCHEMA_A AUTHORIZATION SA");
        executeSuccess("CREATE TABLE SCHEMA_A.TABLE_B(ID INT)");
        executeSuccess("GRANT ALL ON SCHEMA_A.TABLE_B TO TEST");
        executeSuccess("CREATE TABLE HIDDEN(ID INT)");
        executeSuccess("CREATE TABLE PUB_TABLE(ID INT)");
        executeSuccess("CREATE TABLE ROLE_TABLE(ID INT)");
        executeSuccess("CREATE ROLE TEST_ROLE");
        executeSuccess("GRANT SELECT ON ROLE_TABLE TO TEST_ROLE");
        executeSuccess("GRANT UPDATE ON ROLE_TABLE TO TEST_ROLE");
        executeSuccess("REVOKE UPDATE ON ROLE_TABLE FROM TEST_ROLE");
        assertThrows(ErrorCode.ROLES_AND_RIGHT_CANNOT_BE_MIXED, stat).
                execute("REVOKE SELECT, SUB1 ON ROLE_TABLE FROM TEST_ROLE");
        executeSuccess("GRANT TEST_ROLE TO TEST");
        executeSuccess("GRANT SELECT ON PUB_TABLE TO PUBLIC");
        executeSuccess("GRANT SELECT ON TEST TO TEST");
        executeSuccess("CREATE ROLE SUB1");
        executeSuccess("CREATE ROLE SUB2");
        executeSuccess("CREATE TABLE SUB_TABLE(ID INT)");
        executeSuccess("GRANT ALL ON SUB_TABLE TO SUB2");
        executeSuccess("REVOKE UPDATE, DELETE ON SUB_TABLE FROM SUB2");
        executeSuccess("GRANT SUB2 TO SUB1");
        executeSuccess("GRANT SUB1 TO TEST");

        executeSuccess("ALTER USER TEST SET PASSWORD 'def'");
        executeSuccess("CREATE USER TEST2 PASSWORD 'def' ADMIN");
        executeSuccess("ALTER USER TEST ADMIN FALSE");
        executeSuccess("SCRIPT TO '" + getBaseDir() +
                    "/rights.sql' CIPHER AES PASSWORD 'test'");
        conn.close();

        try {
            getConnection("rights", "Test", getPassword("abc"));
            fail("mixed case user name");
        } catch (SQLException e) {
            assertKnownException(e);
        }
        try {
            getConnection("rights", "TEST", getPassword("abc"));
            fail("wrong password");
        } catch (SQLException e) {
            assertKnownException(e);
        }
        try {
            getConnection("rights", "TEST", getPassword(""));
            fail("wrong password");
        } catch (SQLException e) {
            assertKnownException(e);
        }
        conn = getConnection(url, "TEST", getPassword("def"));
        stat = conn.createStatement();

        assertThrows(ErrorCode.ADMIN_RIGHTS_REQUIRED, stat).
                execute("SET DEFAULT_TABLE_TYPE MEMORY");

        executeSuccess("SELECT * FROM TEST");
        executeSuccess("SELECT * FROM SYSTEM_RANGE(1,2)");
        executeSuccess("SELECT * FROM SCHEMA_A.TABLE_B");
        executeSuccess("SELECT * FROM PUB_TABLE");
        executeSuccess("SELECT * FROM ROLE_TABLE");
        executeError("UPDATE ROLE_TABLE SET ID=0");
        executeError("DELETE FROM ROLE_TABLE");
        executeError("SELECT * FROM HIDDEN");
        executeError("UPDATE TEST SET ID=0");
        executeError("CALL SELECT MIN(PASSWORD) FROM PASS");
        executeSuccess("SELECT * FROM SUB_TABLE");
        executeSuccess("INSERT INTO SUB_TABLE VALUES(1)");
        executeError("DELETE FROM SUB_TABLE");
        executeError("UPDATE SUB_TABLE SET ID=0");

        assertThrows(ErrorCode.ADMIN_RIGHTS_REQUIRED, stat).
                execute("CREATE USER TEST3 PASSWORD 'def'");
        assertThrows(ErrorCode.ADMIN_RIGHTS_REQUIRED, stat).
                execute("ALTER USER TEST2 ADMIN FALSE");
        assertThrows(ErrorCode.ADMIN_RIGHTS_REQUIRED, stat).
                execute("ALTER USER TEST2 SET PASSWORD 'ghi'");
        assertThrows(ErrorCode.ADMIN_RIGHTS_REQUIRED, stat).
                execute("ALTER USER TEST2 RENAME TO TEST_X");
        assertThrows(ErrorCode.ADMIN_RIGHTS_REQUIRED, stat).
                execute("ALTER USER TEST RENAME TO TEST_X");
        executeSuccess("ALTER USER TEST SET PASSWORD 'ghi'");
        assertThrows(ErrorCode.ADMIN_RIGHTS_REQUIRED, stat).
                execute("DROP USER TEST2");

        conn.close();
        conn = getConnection("rights");
        stat = conn.createStatement();
        executeSuccess("DROP ROLE SUB1");
        executeSuccess("DROP TABLE ROLE_TABLE");
        executeSuccess("DROP USER TEST");

        conn.close();
        conn = getConnection("rights");
        stat = conn.createStatement();

        executeSuccess("DROP TABLE IF EXISTS TEST");
        executeSuccess("CREATE TABLE TEST(ID INT PRIMARY KEY, NAME VARCHAR(255))");
        executeSuccess("CREATE USER GUEST PASSWORD 'abc'");
        executeSuccess("GRANT SELECT ON TEST TO GUEST");
        executeSuccess("ALTER USER GUEST RENAME TO GAST");
        conn.close();
        conn = getConnection("rights");
        conn.close();
        FileUtils.delete(getBaseDir() + "/rights.sql");
    }

    private void testTableType(Connection conn, String type) throws SQLException {
        executeSuccess("SET DEFAULT_TABLE_TYPE " + type);
        executeSuccess("CREATE TABLE TEST(ID INT)");
        ResultSet rs = conn.createStatement().executeQuery(
                "SELECT STORAGE_TYPE FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_NAME='TEST'");
        rs.next();
        assertEquals(type, rs.getString(1));
        executeSuccess("DROP TABLE TEST");
    }

    private void testDropTable() throws SQLException {
        deleteDb("rights");
        Connection conn = getConnection("rights");
        stat = conn.createStatement();
        stat.execute("CREATE TABLE TEST(ID INT)");
        stat.execute("CREATE USER U PASSWORD '1'");
        stat.execute("GRANT ALL PRIVILEGES ON TEST TO U");
        Connection conn2 = getConnection("rights", "U", getPassword("1"));
        conn.close();
        stat = conn2.createStatement();
        assertEquals(1, stat.executeUpdate("INSERT INTO TEST VALUES 1"));
        assertEquals(1, stat.executeUpdate("UPDATE TEST SET ID = 2 WHERE ID = 1"));
        assertEquals(1, stat.executeUpdate("DELETE FROM TEST WHERE ID = 2"));
        executeError("DROP TABLE TEST");
        conn2.close();
    }

    private void testSchemaOwner() throws SQLException {
        deleteDb("rights");
        Connection connAdmin = getConnection("rights");
        Statement statAdmin = connAdmin.createStatement();
        statAdmin.execute("CREATE USER SCHEMA_ADMIN PASSWORD '1'");
        statAdmin.execute("GRANT ALTER ANY SCHEMA TO SCHEMA_ADMIN");
        Connection connSchemaAdmin = getConnection("rights", "SCHEMA_ADMIN", getPassword("1"));
        Statement statSchemaAdmin = connSchemaAdmin.createStatement();
        statAdmin.execute("CREATE USER SCHEMA_OWNER PASSWORD '1'");
        Connection connSchemaOwner = getConnection("rights", "SCHEMA_OWNER", getPassword("1"));
        Statement statSchemaOwner = connSchemaOwner.createStatement();
        statAdmin.execute("CREATE USER OTHER PASSWORD '1'");
        Connection connOther = getConnection("rights", "OTHER", getPassword("1"));
        Statement statOther = connOther.createStatement();
        testSchemaOwner(statAdmin, statSchemaAdmin, statSchemaOwner, statOther, "SCHEMA_OWNER");
        statAdmin.execute("CREATE ROLE SCHEMA_OWNER_ROLE");
        statAdmin.execute("GRANT SCHEMA_OWNER_ROLE TO SCHEMA_OWNER");
        testSchemaOwner(statAdmin, statSchemaAdmin, statSchemaOwner, statOther, "SCHEMA_OWNER_ROLE");
        testAdminAndSchemaOwner(statAdmin, statSchemaAdmin);
        statAdmin.close();
        statSchemaAdmin.close();
        statSchemaOwner.close();
    }

    private void testSchemaOwner(Statement statAdmin, Statement statSchemaAdmin, Statement statSchemaOwner,
            Statement statOther, String authorization) throws SQLException {
        executeSuccessErrorAdmin(statSchemaAdmin, statSchemaOwner, "CREATE SCHEMA S AUTHORIZATION " + authorization);
        executeSuccessError(statSchemaOwner, statOther, "CREATE DOMAIN S.D INT");
        executeSuccessError(statSchemaOwner, statOther, "ALTER DOMAIN S.D ADD CONSTRAINT S.D_C CHECK (VALUE > 0)");
        executeSuccessError(statSchemaOwner, statOther, "ALTER DOMAIN S.D DROP CONSTRAINT S.D_C");
        executeSuccessError(statSchemaOwner, statOther, "ALTER DOMAIN S.D RENAME TO S.D2");
        executeSuccessError(statSchemaOwner, statOther, "DROP DOMAIN S.D2");
        executeSuccessError(statSchemaOwner, statOther, "CREATE CONSTANT S.C VALUE 1");
        executeSuccessError(statSchemaOwner, statOther, "DROP CONSTANT S.C");
        executeSuccessErrorAdmin(statAdmin, statSchemaAdmin, "CREATE ALIAS S.F FOR 'java.lang.Math.max(long,long)'");
        executeSuccessError(statSchemaOwner, statOther, "DROP ALIAS S.F");
        executeSuccessErrorAdmin(statAdmin, statSchemaAdmin,
                "CREATE AGGREGATE S.A FOR \'" + TestFunctions.MedianStringType.class.getName() + '\'');
        executeSuccessError(statSchemaOwner, statOther, "DROP AGGREGATE S.A");
        executeSuccessError(statSchemaOwner, statOther, "CREATE SEQUENCE S.S");
        executeSuccessError(statSchemaOwner, statOther, "ALTER SEQUENCE S.S RESTART WITH 2");
        executeSuccessError(statSchemaOwner, statOther, "DROP SEQUENCE S.S");
        executeSuccessError(statSchemaOwner, statOther, "CREATE VIEW S.V AS SELECT 1");
        executeSuccessError(statSchemaOwner, statOther, "ALTER VIEW S.V RECOMPILE");
        executeSuccessError(statSchemaOwner, statOther, "ALTER VIEW S.V RENAME TO S.V2");
        executeSuccessError(statSchemaOwner, statOther, "DROP VIEW S.V2");
        executeSuccessError(statSchemaOwner, statOther, "CREATE TABLE S.T(ID INT)");
        executeSuccessError(statSchemaOwner, statOther, "ALTER TABLE S.T ADD V INT");
        executeSuccessError(statSchemaOwner, statOther, "ALTER TABLE S.T ADD CONSTRAINT S.T_C UNIQUE(V)");
        executeSuccessError(statSchemaOwner, statOther, "ALTER TABLE S.T DROP CONSTRAINT S.T_C");
        executeSuccessError(statSchemaOwner, statOther, "CREATE UNIQUE INDEX S.I ON S.T(V)");
        executeSuccessError(statSchemaOwner, statOther, "ALTER INDEX S.I RENAME TO S.I2");
        executeSuccessError(statSchemaOwner, statOther, "DROP INDEX S.I2");
        executeSuccessErrorAdmin(statAdmin, statSchemaAdmin,
                "CREATE TRIGGER S.G BEFORE INSERT ON S.T FOR EACH ROW CALL \'" + TestTrigger.class.getName() + '\'');
        executeSuccessError(statSchemaOwner, statOther, "DROP TRIGGER S.G");
        executeSuccessError(statSchemaOwner, statOther, "GRANT SELECT ON S.T TO OTHER");
        executeSuccessError(statSchemaOwner, statOther, "REVOKE SELECT ON S.T FROM OTHER");
        executeSuccessError(statSchemaOwner, statOther, "ALTER TABLE S.T RENAME TO S.T2");
        executeSuccessError(statSchemaOwner, statOther, "DROP TABLE S.T2");
        executeSuccessError(statSchemaOwner, statOther, "DROP SCHEMA S");
    }

    private void testAdminAndSchemaOwner(Statement statAdmin, Statement statSchemaAdmin) throws SQLException {
        executeSuccessErrorAdmin(statAdmin, statSchemaAdmin, "GRANT ALTER ANY SCHEMA TO OTHER");
        executeSuccessErrorAdmin(statAdmin, statSchemaAdmin, "REVOKE ALTER ANY SCHEMA FROM OTHER");
        executeSuccessErrorAdmin(statAdmin, statSchemaAdmin, "CREATE USER U PASSWORD '1'");
        executeSuccessErrorAdmin(statAdmin, statSchemaAdmin, "CREATE ROLE R");
        executeSuccessErrorAdmin(statAdmin, statSchemaAdmin, "GRANT R TO U");
        executeSuccessErrorAdmin(statAdmin, statSchemaAdmin, "REVOKE R FROM U");
        executeSuccessErrorAdmin(statAdmin, statSchemaAdmin, "DROP USER U");
        executeSuccessErrorAdmin(statAdmin, statSchemaAdmin, "DROP ROLE R");
    }

    public static class TestTrigger implements Trigger {

        @Override
        public void fire(Connection conn, Object[] oldRow, Object[] newRow) throws SQLException {
        }

    }

    private void executeSuccessErrorAdmin(Statement success, Statement error, String sql) throws SQLException {
        assertThrows(ErrorCode.ADMIN_RIGHTS_REQUIRED, error).execute(sql);
        success.execute(sql);
    }

    private void executeSuccessError(Statement success, Statement error, String sql) throws SQLException {
        assertThrows(ErrorCode.NOT_ENOUGH_RIGHTS_FOR_1, error).execute(sql);
        success.execute(sql);
    }

    private void executeError(String sql) throws SQLException {
        assertThrows(ErrorCode.NOT_ENOUGH_RIGHTS_FOR_1, stat).execute(sql);
    }

    private void executeSuccess(String sql) throws SQLException {
        if (stat.execute(sql)) {
            ResultSet rs = stat.getResultSet();

            // this will check if the result set is updatable
            rs.getConcurrency();

            ResultSetMetaData meta = rs.getMetaData();
            int columnCount = meta.getColumnCount();
            for (int i = 0; i < columnCount; i++) {
                meta.getCatalogName(i + 1);
                meta.getColumnClassName(i + 1);
                meta.getColumnDisplaySize(i + 1);
                meta.getColumnLabel(i + 1);
                meta.getColumnName(i + 1);
                meta.getColumnType(i + 1);
                meta.getColumnTypeName(i + 1);
                meta.getPrecision(i + 1);
                meta.getScale(i + 1);
                meta.getSchemaName(i + 1);
                meta.getTableName(i + 1);
            }
            while (rs.next()) {
                for (int i = 0; i < columnCount; i++) {
                    rs.getObject(i + 1);
                }
            }
        }
    }

}
