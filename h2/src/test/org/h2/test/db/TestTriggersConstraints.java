/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.test.db;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Arrays;
import java.util.HashSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;

import javax.script.ScriptEngineManager;

import org.h2.api.ErrorCode;
import org.h2.api.Trigger;
import org.h2.engine.IsolationLevel;
import org.h2.message.DbException;
import org.h2.test.TestBase;
import org.h2.test.TestDb;
import org.h2.tools.TriggerAdapter;
import org.h2.util.StringUtils;
import org.h2.util.Task;
import org.h2.value.ValueBigint;

/**
 * Tests for trigger and constraints.
 */
public class TestTriggersConstraints extends TestDb implements Trigger {

    private static boolean mustNotCallTrigger;
    private String triggerName;

    /**
     * Run just this test.
     *
     * @param a ignored
     */
    public static void main(String... a) throws Exception {
        TestBase.createCaller().init().testFromMain();
    }

    @Override
    public void test() throws Exception {
        deleteDb("trigger");
        testReferentialDeleteSetDefault();
        testReferentialActionIsolation();
        testReferentialActionWithLazySource();
        testReferentialActionWithTrigger();
        testSelfReferentialUpdate();
        testWrongDataType();
        testTriggerDeadlock();
        testTriggerAdapter();
        testTriggerSelectEachRow();
        testViewTrigger();
        testViewTriggerGeneratedKeys();
        testTriggerBeforeSelect();
        testTriggerAlterTable();
        testTriggerAsSource();
        testTriggerAsJavascript();
        testTriggers();
        testConstraints();
        testCheckConstraints();
        testUniqueConstraintViolationMessage();
        testCheckConstraintErrorMessage();
        testMultiPartForeignKeys();
        testConcurrent();
        deleteDb("trigger");
    }

    private void testSelfReferentialUpdate() throws SQLException {
        for (IsolationLevel isolation : IsolationLevel.values()) {
            for (String type : new String[] { "INTEGER", "BIGINT" }) {
                for (String action : new String[] { "CASCADE", "SET NULL" }) {
                    deleteDb("selfReference");
                    String[][] expected = { { "11", null },
                            { "12", action.equals("CASCADE") ? "11" : null } };
                    try (Connection conn = getConnection("selfReference")) {
                        Statement stat = conn.createStatement();
                        stat.execute("CREATE TABLE TEST(ID " + type + " PRIMARY KEY, PARENT " + type
                                + " REFERENCES TEST(ID) ON UPDATE " + action + ")");
                        stat.execute("INSERT INTO TEST VALUES(1, NULL)");
                        stat.execute("INSERT INTO TEST VALUES(2, 1)");
                        conn.setTransactionIsolation(isolation.getJdbc());
                        conn.setAutoCommit(false);
                        assertEquals(2, stat.executeUpdate("UPDATE TEST SET ID = ID + 10"));
                        assertResultSetOrdered(stat.executeQuery("SELECT * FROM TEST ORDER BY ID"), expected);
                        conn.rollback();
                        assertResultSetOrdered(stat.executeQuery("SELECT * FROM TEST ORDER BY ID"),
                                new String[][] { { "1", null }, { "2", "1" } });
                        assertEquals(2, stat.executeUpdate("UPDATE TEST SET ID = ID + 10"));
                        conn.commit();
                        assertThrows(ErrorCode.REFERENTIAL_INTEGRITY_VIOLATED_PARENT_MISSING_1, stat)
                                .execute("INSERT INTO TEST VALUES(13, 1)");
                        conn.rollback();
                    }
                    if (!config.memory) {
                        try (Connection conn = getConnection("selfReference")) {
                            Statement stat = conn.createStatement();
                            assertResultSetOrdered(stat.executeQuery("SELECT * FROM TEST ORDER BY ID"), expected);
                        }
                    }
                }
            }
        }
        deleteDb("selfReference");
    }

    private void testReferentialActionWithLazySource() throws SQLException {
        try (Connection conn = getConnection("trigger")) {
            Statement stat = conn.createStatement();
            stat.execute("SET LAZY_QUERY_EXECUTION TRUE");
            stat.execute("CREATE TABLE TEST(ID INT PRIMARY KEY, PARENT INT REFERENCES TEST(ID) ON UPDATE CASCADE, "
                    + "N INT, COPIED INT)");
            stat.execute("CREATE INDEX I_N ON TEST(N)");
            stat.execute("INSERT INTO TEST VALUES(1, NULL, 1, NULL), (2, 1, 2, NULL), (3, 1, 3, NULL)");
            assertEquals(3, stat.executeUpdate("MERGE INTO TEST D USING "
                    + "(SELECT ID, PARENT FROM TEST USE INDEX(I_N) WHERE N > 0) S ON D.ID = S.ID "
                    + "WHEN MATCHED THEN UPDATE SET D.ID = D.ID + 10, D.COPIED = S.PARENT"));
            assertResultSetOrdered(stat.executeQuery("SELECT ID, PARENT, COPIED FROM TEST ORDER BY ID"),
                    new String[][] { { "11", null, null }, { "12", "11", "1" }, { "13", "11", "1" } });
            stat.execute("DROP TABLE TEST");
        }
    }

    private void testReferentialActionWithTrigger() throws SQLException {
        try (Connection conn = getConnection("trigger")) {
            Statement stat = conn.createStatement();
            stat.execute("CREATE TABLE P(ID INT PRIMARY KEY, N BIGINT)");
            stat.execute("CREATE TABLE C(ID INT PRIMARY KEY, P INT REFERENCES P(ID) ON UPDATE CASCADE)");
            stat.execute("CREATE TABLE TEST(ID INT PRIMARY KEY) AS SELECT X FROM SYSTEM_RANGE(1, 100)");
            stat.execute("INSERT INTO P VALUES(1, NULL), (2, NULL)");
            stat.execute("INSERT INTO C VALUES(1, 1), (2, 2)");
            stat.execute("CREATE TRIGGER T AFTER UPDATE ON C FOR EACH ROW CALL '"
                    + DeleteTrigger.class.getName() + '\'');
            conn.setAutoCommit(false);
            assertEquals(2, stat.executeUpdate("MERGE INTO P D USING (VALUES 1, 2) S(ID) ON D.ID = S.ID "
                    + "WHEN MATCHED THEN UPDATE SET D.ID = D.ID + 10, D.N = (SELECT COUNT(*) FROM TEST)"));
            assertResultSetOrdered(stat.executeQuery("SELECT * FROM P ORDER BY ID"),
                    new String[][] { { "11", "100" }, { "12", "0" } });
            assertResultSetOrdered(stat.executeQuery("SELECT * FROM C ORDER BY ID"),
                    new String[][] { { "1", "11" }, { "2", "12" } });
            stat.execute("DROP TABLE C, P, TEST");
        }
    }

    private void testReferentialDeleteSetDefault() throws SQLException {
        try (Connection conn = getConnection("trigger")) {
            Statement stat = conn.createStatement();
            stat.execute("CREATE TABLE P(ID INT PRIMARY KEY)");
            stat.execute("CREATE TABLE C(ID INT PRIMARY KEY, P INT DEFAULT 0 UNIQUE "
                    + "REFERENCES P(ID) ON DELETE SET DEFAULT)");
            stat.execute("CREATE TABLE G(ID INT PRIMARY KEY, P INT REFERENCES C(P) ON UPDATE CASCADE)");
            stat.execute("INSERT INTO P VALUES(0), (1), (2)");
            stat.execute("INSERT INTO C VALUES(10, 1), (20, 2)");
            stat.execute("INSERT INTO G VALUES(100, 1), (200, 2)");
            conn.setAutoCommit(false);
            assertEquals(1, stat.executeUpdate("DELETE FROM P WHERE ID = 1"));
            assertResultSetOrdered(stat.executeQuery("SELECT * FROM P ORDER BY ID"),
                    new String[][] { { "0" }, { "2" } });
            assertResultSetOrdered(stat.executeQuery("SELECT * FROM C ORDER BY ID"),
                    new String[][] { { "10", "0" }, { "20", "2" } });
            assertResultSetOrdered(stat.executeQuery("SELECT * FROM G ORDER BY ID"),
                    new String[][] { { "100", "0" }, { "200", "2" } });
            conn.rollback();
            assertResultSetOrdered(stat.executeQuery("SELECT * FROM P ORDER BY ID"),
                    new String[][] { { "0" }, { "1" }, { "2" } });
            assertResultSetOrdered(stat.executeQuery("SELECT * FROM C ORDER BY ID"),
                    new String[][] { { "10", "1" }, { "20", "2" } });
            assertResultSetOrdered(stat.executeQuery("SELECT * FROM G ORDER BY ID"),
                    new String[][] { { "100", "1" }, { "200", "2" } });
            stat.execute("DROP TABLE G, C, P");
        }
    }

    private void testReferentialActionIsolation() throws SQLException {
        for (IsolationLevel isolation : new IsolationLevel[] { IsolationLevel.REPEATABLE_READ,
                IsolationLevel.SNAPSHOT, IsolationLevel.SERIALIZABLE }) {
            try (Connection conn = getConnection("trigger"); Connection other = getConnection("trigger")) {
                Statement stat = conn.createStatement();
                stat.execute("CREATE TABLE P(ID INT PRIMARY KEY)");
                stat.execute("CREATE TABLE C(ID INT PRIMARY KEY, P INT REFERENCES P(ID) ON UPDATE CASCADE, N INT)");
                stat.execute("INSERT INTO P VALUES(1), (2)");
                stat.execute("INSERT INTO C VALUES(1, 1, 20), (2, 2, 20)");
                stat.execute("ALTER TABLE C ADD CHECK(ID <> 1 OR N = (SELECT N FROM C WHERE ID = 2))");
                conn.setTransactionIsolation(isolation.getJdbc());
                conn.setAutoCommit(false);
                assertResultSetOrdered(stat.executeQuery("SELECT * FROM C ORDER BY ID"),
                        new String[][] { { "1", "1", "20" }, { "2", "2", "20" } });
                assertEquals(1, other.createStatement().executeUpdate("UPDATE C SET N = 200 WHERE ID = 2"));
                assertEquals(1, stat.executeUpdate("UPDATE P SET ID = 11 WHERE ID = 1"));
                assertResultSetOrdered(stat.executeQuery("SELECT * FROM C ORDER BY ID"),
                        new String[][] { { "1", "11", "20" }, { "2", "2", "20" } });
                conn.rollback();
                assertResultSetOrdered(stat.executeQuery("SELECT * FROM P ORDER BY ID"),
                        new String[][] { { "1" }, { "2" } });
                assertResultSetOrdered(stat.executeQuery("SELECT * FROM C ORDER BY ID"),
                        new String[][] { { "1", "1", "20" }, { "2", "2", "200" } });
                stat.execute("DROP TABLE C, P");
            }
        }
    }

    /**
     * A trigger that deletes all rows in the test table.
     */
    public static class DeleteTrigger extends TriggerAdapter {
        @Override
        public void fire(Connection conn, ResultSet oldRow, ResultSet newRow)
                throws SQLException {
            conn.createStatement().execute("delete from test");
        }
    }

    /**
     * Trigger that sets value of the wrong data type.
     */
    public static class WrongTrigger implements Trigger {
        @Override
        public void fire(Connection conn, Object[] oldRow, Object[] newRow) throws SQLException {
            newRow[1] = "Wrong value";
        }
    }

    /**
     * Trigger that sets value of the wrong data type.
     */
    public static class WrongTriggerAdapter extends TriggerAdapter {
        @Override
        public void fire(Connection conn, ResultSet oldRow, ResultSet newRow) throws SQLException {
            newRow.updateString(2, "Wrong value");
        }
    }

    /**
     * Trigger that sets null value.
     */
    public static class NullTrigger implements Trigger {
        @Override
        public void fire(Connection conn, Object[] oldRow, Object[] newRow) throws SQLException {
            newRow[1] = null;
        }
    }

    /**
     * Trigger that sets null value.
     */
    public static class NullTriggerAdapter extends TriggerAdapter {
        @Override
        public void fire(Connection conn, ResultSet oldRow, ResultSet newRow) throws SQLException {
            newRow.updateNull(2);
        }
    }

    private void testWrongDataType() throws Exception {
        try (Connection conn = getConnection("trigger")) {
            Statement stat = conn.createStatement();
            stat.executeUpdate("CREATE TABLE TEST(A INTEGER, B INTEGER NOT NULL)");
            PreparedStatement prep = conn.prepareStatement("INSERT INTO TEST VALUES (1, 2)");

            stat.executeUpdate("CREATE TRIGGER TEST_TRIGGER BEFORE INSERT ON TEST FOR EACH ROW CALL '"
                    + WrongTrigger.class.getName() + '\'');
            assertThrows(ErrorCode.DATA_CONVERSION_ERROR_1, prep).executeUpdate();
            stat.executeUpdate("DROP TRIGGER TEST_TRIGGER");

            stat.executeUpdate("CREATE TRIGGER TEST_TRIGGER BEFORE INSERT ON TEST FOR EACH ROW CALL '"
                    + WrongTriggerAdapter.class.getName() + '\'');
            assertThrows(ErrorCode.DATA_CONVERSION_ERROR_1, prep).executeUpdate();
            stat.executeUpdate("DROP TRIGGER TEST_TRIGGER");

            stat.executeUpdate("CREATE TRIGGER TEST_TRIGGER BEFORE INSERT ON TEST FOR EACH ROW CALL '"
                    + NullTrigger.class.getName() + '\'');
            assertThrows(ErrorCode.NULL_NOT_ALLOWED, prep).executeUpdate();
            stat.executeUpdate("DROP TRIGGER TEST_TRIGGER");

            stat.executeUpdate("CREATE TRIGGER TEST_TRIGGER BEFORE INSERT ON TEST FOR EACH ROW CALL '"
                    + NullTriggerAdapter.class.getName() + '\'');
            assertThrows(ErrorCode.NULL_NOT_ALLOWED, prep).executeUpdate();
            stat.executeUpdate("DROP TRIGGER TEST_TRIGGER");

            stat.executeUpdate("DROP TABLE TEST");
        }
    }

    private void testTriggerDeadlock() throws Exception {
        final CountDownLatch latch = new CountDownLatch(2);
        try (Connection conn = getConnection("trigger")) {
            Statement stat = conn.createStatement();
            stat.execute("create table test(id int) as select 1");
            stat.execute("create table test2(id int) as select 1");
            stat.execute("create trigger test_u before update on test2 " +
                    "for each row call \"" + DeleteTrigger.class.getName() + "\"");
            conn.setAutoCommit(false);
            stat.execute("update test set id = 2");
            Task task = new Task() {
                @Override
                public void call() throws Exception {
                    try (Connection conn2 = getConnection("trigger")) {
                        conn2.setAutoCommit(false);
                        try (Statement stat2 = conn2.createStatement()) {
                            latch.countDown();
                            latch.await();
                            stat2.execute("update test2 set id = 4");
                        }
                        conn2.rollback();
                    } catch (SQLException e) {
                        int errorCode = e.getErrorCode();
                        assertTrue(String.valueOf(errorCode),
                                ErrorCode.LOCK_TIMEOUT_1 == errorCode ||
                                ErrorCode.DEADLOCK_1 == errorCode);
                    }
                }
            };
            task.execute();
            latch.countDown();
            latch.await();
            try {
                stat.execute("update test2 set id = 3");
            } catch (SQLException e) {
                int errorCode = e.getErrorCode();
                assertTrue(String.valueOf(errorCode),
                        ErrorCode.LOCK_TIMEOUT_1 == errorCode ||
                        ErrorCode.DEADLOCK_1 == errorCode);
            }
            task.get();
            conn.rollback();
            stat.execute("drop table test");
            stat.execute("drop table test2");
        }
    }

    private void testTriggerAdapter() throws SQLException {
        Connection conn;
        Statement stat;
        conn = getConnection("trigger");
        stat = conn.createStatement();
        stat.execute("drop table if exists test");
        stat.execute("create table test(id int, c clob, b blob)");
        stat.execute("create table message(name varchar)");
        stat.execute(
                "create trigger test_insert before insert, update, delete on test " +
                "for each row call \"" + TestTriggerAdapter.class.getName() + "\"");
        stat.execute("insert into test values(1, 'hello', 'abcd')");
        ResultSet rs;
        rs = stat.executeQuery("select * from test");
        rs.next();
        assertEquals(10, rs.getInt(1));
        stat.execute("update test set id = 2");
        rs = stat.executeQuery("select * from test");
        rs.next();
        assertEquals(20, rs.getInt(1));
        stat.execute("delete from test");
        rs = stat.executeQuery("select * from message");
        assertTrue(rs.next());
        assertEquals("+1;", rs.getString(1));
        assertTrue(rs.next());
        assertEquals("-10;+2;", rs.getString(1));
        assertTrue(rs.next());
        assertEquals("-20;", rs.getString(1));
        assertFalse(rs.next());
        stat.execute("drop table test, message");
        conn.close();
    }

    private void testTriggerSelectEachRow() throws SQLException {
        Connection conn;
        Statement stat;
        conn = getConnection("trigger");
        stat = conn.createStatement();
        stat.execute("drop table if exists test");
        stat.execute("create table test(id int)");
        assertThrows(ErrorCode.INVALID_TRIGGER_FLAGS_1, stat)
                .execute("create trigger test_insert before select on test " +
                    "for each row call \"" + TestTriggerAdapter.class.getName() + "\"");
        conn.close();
    }

    private void testViewTrigger() throws SQLException {
        Connection conn;
        Statement stat;
        conn = getConnection("trigger");
        stat = conn.createStatement();
        stat.execute("drop table if exists test");
        stat.execute("create table test(id int)");
        stat.execute("create view test_view as select * from test");
        stat.execute("create trigger test_view_insert " +
                "instead of insert on test_view for each row call \"" +
                TestView.class.getName() + "\"");
        stat.execute("create trigger test_view_delete " +
                "instead of delete on test_view for each row call \"" +
                TestView.class.getName() + "\"");
        if (!config.memory) {
            conn.close();
            conn = getConnection("trigger");
            stat = conn.createStatement();
        }
        int count = stat.executeUpdate("insert into test_view values(1)");
        assertEquals(1, count);
        ResultSet rs;
        rs = stat.executeQuery("select * from test");
        assertTrue(rs.next());
        assertFalse(rs.next());
        count = stat.executeUpdate("delete from test_view");
        assertEquals(1, count);
        stat.execute("drop view test_view");
        stat.execute("drop table test");
        conn.close();
    }

    private void testViewTriggerGeneratedKeys() throws SQLException {
        Connection conn;
        Statement stat;
        conn = getConnection("trigger");
        stat = conn.createStatement();
        stat.execute("drop table if exists test");
        stat.execute("create table test(id int generated by default as identity)");
        stat.execute("create view test_view as select * from test");
        stat.execute("create trigger test_view_insert " +
                "instead of insert on test_view for each row call \"" +
                TestViewGeneratedKeys.class.getName() + "\"");
        if (!config.memory) {
            conn.close();
            conn = getConnection("trigger");
            stat = conn.createStatement();
        }

        PreparedStatement pstat;
        pstat = conn.prepareStatement(
                "insert into test_view values()", new int[] { 1 });
        int count = pstat.executeUpdate();
        assertEquals(1, count);

        ResultSet gkRs;
        gkRs = pstat.getGeneratedKeys();

        assertTrue(gkRs.next());
        assertEquals(1, gkRs.getInt(1));
        assertFalse(gkRs.next());

        ResultSet rs;
        rs = stat.executeQuery("select * from test");
        assertTrue(rs.next());
        assertFalse(rs.next());
        stat.execute("drop view test_view");
        stat.execute("drop table test");
        conn.close();
    }

    /**
     * A test trigger adapter implementation.
     */
    public static class TestTriggerAdapter extends TriggerAdapter {

        @Override
        public void fire(Connection conn, ResultSet oldRow, ResultSet newRow)
                throws SQLException {
            StringBuilder buff = new StringBuilder();
            if (oldRow != null) {
                buff.append("-").append(oldRow.getString("id")).append(';');
            }
            if (newRow != null) {
                buff.append("+").append(newRow.getString("id")).append(';');
            }
            if (!"TEST_INSERT".equals(triggerName)) {
                throw new RuntimeException("Wrong trigger name: " + triggerName);
            }
            if (!"TEST".equals(tableName)) {
                throw new RuntimeException("Wrong table name: " + tableName);
            }
            if (!"PUBLIC".equals(schemaName)) {
                throw new RuntimeException("Wrong schema name: " + schemaName);
            }
            if (type != (Trigger.INSERT | Trigger.UPDATE | Trigger.DELETE)) {
                throw new RuntimeException("Wrong type: " + type);
            }
            if (newRow != null) {
                if (oldRow == null) {
                    if (newRow.getInt(1) != 1) {
                        throw new RuntimeException("Expected: 1 got: " +
                                newRow.getString(1));
                    }
                } else {
                    if (newRow.getInt(1) != 2) {
                        throw new RuntimeException("Expected: 2 got: " +
                                newRow.getString(1));
                    }
                }
                newRow.getCharacterStream(2);
                newRow.getBinaryStream(3);
                newRow.updateInt(1, newRow.getInt(1) * 10);
            }
            conn.createStatement().execute("insert into message values('" +
                    buff.toString() + "')");
        }

    }

    /**
     * A test trigger implementation.
     */
    public static class TestView implements Trigger {

        PreparedStatement prepInsert;

        @Override
        public void init(Connection conn, String schemaName,
                String triggerName, String tableName, boolean before, int type)
                throws SQLException {
            prepInsert = conn.prepareStatement("insert into test values(?)");
        }

        @Override
        public void fire(Connection conn, Object[] oldRow, Object[] newRow)
                throws SQLException {
            if (newRow != null) {
                prepInsert.setInt(1, (Integer) newRow[0]);
                prepInsert.execute();
            }
        }

    }

    /**
     *
     */
    public static class TestViewGeneratedKeys implements Trigger {

        PreparedStatement prepInsert;

        @Override
        public void init(Connection conn, String schemaName,
                String triggerName, String tableName, boolean before, int type)
                throws SQLException {
            prepInsert = conn.prepareStatement(
                    "insert into test values()", Statement.RETURN_GENERATED_KEYS);
        }

        @Override
        public void fire(Connection conn, Object[] oldRow, Object[] newRow)
                throws SQLException {
            if (newRow != null) {
                prepInsert.execute();
                ResultSet rs = prepInsert.getGeneratedKeys();
                if (rs.next()) {
                    newRow[0] = ValueBigint.get(rs.getLong(1));
                }
            }
        }

    }

    private void testTriggerBeforeSelect() throws SQLException {
        Connection conn;
        Statement stat;
        conn = getConnection("trigger");
        stat = conn.createStatement();
        stat.execute("drop table if exists meta_tables");
        stat.execute("create table meta_tables(name varchar)");
        stat.execute("create trigger meta_tables_select " +
                "before select on meta_tables call \"" + TestSelect.class.getName() + "\"");
        ResultSet rs;
        rs = stat.executeQuery("select * from meta_tables");
        assertTrue(rs.next());
        assertFalse(rs.next());
        stat.execute("create table test(id int)");
        rs = stat.executeQuery("select * from meta_tables");
        assertTrue(rs.next());
        assertTrue(rs.next());
        assertFalse(rs.next());
        conn.close();
        if (!config.memory) {
            conn = getConnection("trigger");
            stat = conn.createStatement();
            stat.execute("create table test2(id int)");
            rs = stat.executeQuery("select * from meta_tables");
            assertTrue(rs.next());
            assertTrue(rs.next());
            assertTrue(rs.next());
            assertFalse(rs.next());
            conn.close();
        }
    }

    /**
     * A test trigger implementation.
     */
    public static class TestSelect implements Trigger {

        PreparedStatement prepMeta;

        @Override
        public void init(Connection conn, String schemaName,
                String triggerName, String tableName, boolean before, int type)
                throws SQLException {
            prepMeta = conn.prepareStatement("insert into meta_tables " +
                    "select table_name from information_schema.tables " +
                    "where table_schema='PUBLIC'");
        }

        @Override
        public void fire(Connection conn, Object[] oldRow, Object[] newRow)
                throws SQLException {
            if (oldRow != null || newRow != null) {
                throw new SQLException("old and new must be null");
            }
            conn.createStatement().execute("delete from meta_tables");
            prepMeta.execute();
        }

    }

    /**
     * A test trigger implementation.
     */
    public static class TestTriggerAlterTable implements Trigger {

        @Override
        public void fire(Connection conn, Object[] oldRow, Object[] newRow)
                throws SQLException {
            conn.createStatement().execute("call next value for seq");
        }

        @Override
        public void close() {
            // ignore
        }

        @Override
        public void remove() {
            // ignore
        }

    }

    private void testTriggerAlterTable() throws SQLException {
        deleteDb("trigger");
        testTrigger(null);
    }

    private void testTriggerAsSource() throws SQLException {
        deleteDb("trigger");
        testTrigger("java");
    }

    private void testTriggerAsJavascript() throws SQLException {
        ScriptEngineManager scriptEngineManager = new ScriptEngineManager();
        if (scriptEngineManager.getEngineByName("javascript") == null) {
            return;
        }
        deleteDb("trigger");
        testTrigger("javascript");
    }

    private void testTrigger(final String sourceLang) throws SQLException {
        final String callSeq = "call next value for seq";
        Connection conn = getConnection("trigger");
        Statement stat = conn.createStatement();
        stat.execute("DROP TABLE IF EXISTS TEST");
        stat.execute("create sequence seq");
        stat.execute("create table test(id int primary key)");
        assertSingleValue(stat, callSeq, 1);
        conn.setAutoCommit(false);
        Trigger t = new org.h2.test.db.TestTriggersConstraints.TestTriggerAlterTable();
        t.close();
        if ("java".equals(sourceLang)) {
            String triggerClassName = this.getClass().getName() + "."
                    + TestTriggerAlterTable.class.getSimpleName();
            stat.execute("create trigger test_upd before insert on test "
                    + "as $$org.h2.api.Trigger create() " + "{ return new "
                    + triggerClassName + "(); } $$");
        } else if ("javascript".equals(sourceLang)) {
            String triggerClassName = this.getClass().getName() + "."
                    + TestTriggerAlterTable.class.getSimpleName();
            final String body = "//javascript\n"
                    + "new (Java.type(\"" + triggerClassName + "\"))();";
            stat.execute("create trigger test_upd before insert on test as $$"
                    + body + " $$");
        } else {
            stat.execute("create trigger test_upd before insert on test call \""
                    + TestTriggerAlterTable.class.getName() + "\"");
        }
        stat.execute("insert into test values(1)");
        assertSingleValue(stat, callSeq, 3);
        stat.execute("alter table test add column name varchar");
        assertSingleValue(stat, callSeq, 4);
        stat.execute("drop sequence seq");
        stat.execute("drop table test");
        conn.close();
    }

    private void testConstraints() throws SQLException {
        Connection conn = getConnection("trigger");
        Statement stat = conn.createStatement();
        stat.execute("DROP TABLE IF EXISTS TEST");
        stat.execute("create table test(id int primary key, parent int)");
        stat.execute("alter table test add constraint test_parent_id " +
                "foreign key(parent) references test (id) on delete cascade");
        stat.execute("insert into test select x, x/2 from system_range(0, 100)");
        stat.execute("delete from test");
        assertSingleValue(stat, "select count(*) from test", 0);
        stat.execute("drop table test");
        conn.close();
    }

    private void testCheckConstraints() throws SQLException {
        Connection conn = getConnection("trigger");
        Statement stat = conn.createStatement();
        stat.execute("DROP TABLE IF EXISTS TEST");
        stat.execute("CREATE TABLE TEST(ID BIGINT PRIMARY KEY, A INT, B INT, CHECK (B IN (2, 3, 5)))");
        Connection otherConnection = getConnection("trigger");
        conn.close();
        stat = otherConnection.createStatement();
        stat.execute("INSERT INTO TEST VALUES (2, 3, 2)");
        stat.execute("DROP TABLE TEST");
        otherConnection.close();

        // Issue #4063: check constraint with subqueries evaluated after creating session closes
        testCheckConstraintSubqueriesAcrossSessions();
    }

    private void testCheckConstraintSubqueriesAcrossSessions() throws SQLException {
        // Aggregate subquery (issue #4063) + violation enforcement must remain intact
        Connection conn = getConnection("trigger");
        Statement stat = conn.createStatement();
        stat.execute("DROP TABLE IF EXISTS FOO");
        stat.execute("CREATE TABLE FOO(NAME VARCHAR NOT NULL PRIMARY KEY)");
        stat.execute("ALTER TABLE FOO ADD CONSTRAINT MY_CONSTRAINT CHECK ("
                + "(SELECT COUNT(*) FROM FOO WHERE NAME = 'somethingElse') = 0)");
        stat.execute("INSERT INTO FOO VALUES ('lorem')");
        Connection otherConnection = getConnection("trigger");
        conn.close();
        stat = otherConnection.createStatement();
        stat.executeUpdate("UPDATE FOO SET NAME = 'ipsum'");
        assertResult("ipsum", stat, "SELECT NAME FROM FOO");
        // Verify constraint still detects violations on the second connection
        stat.execute("INSERT INTO FOO VALUES ('somethingElse')");
        assertThrows(ErrorCode.CHECK_CONSTRAINT_VIOLATED_1, stat)
                .execute("INSERT INTO FOO VALUES ('another')");
        stat.execute("DROP TABLE FOO");
        otherConnection.close();

        // GROUP BY / HAVING subquery
        conn = getConnection("trigger");
        stat = conn.createStatement();
        stat.execute("CREATE TABLE FOO(NAME VARCHAR NOT NULL PRIMARY KEY, GRP INT)");
        stat.execute("ALTER TABLE FOO ADD CONSTRAINT C_GRP CHECK ("
                + "NOT EXISTS (SELECT GRP FROM FOO GROUP BY GRP HAVING COUNT(*) > 2))");
        stat.execute("INSERT INTO FOO VALUES ('a', 1), ('b', 1)");
        otherConnection = getConnection("trigger");
        conn.close();
        stat = otherConnection.createStatement();
        stat.executeUpdate("UPDATE FOO SET NAME = 'c' WHERE NAME = 'a'");
        assertThrows(ErrorCode.CHECK_CONSTRAINT_VIOLATED_1, stat)
                .execute("INSERT INTO FOO VALUES ('d', 1), ('e', 1)");
        stat.execute("DROP TABLE FOO");
        otherConnection.close();

        // ORDER BY subquery on non-indexed column
        conn = getConnection("trigger");
        stat = conn.createStatement();
        stat.execute("CREATE TABLE FOO(NAME VARCHAR NOT NULL PRIMARY KEY, VAL VARCHAR)");
        stat.execute("ALTER TABLE FOO ADD CONSTRAINT C_ORD CHECK ("
                + "COALESCE((SELECT VAL FROM FOO ORDER BY VAL DESC FETCH FIRST 1 ROW ONLY), '') <> 'zzz')");
        stat.execute("INSERT INTO FOO VALUES ('a', 'x'), ('b', 'y')");
        otherConnection = getConnection("trigger");
        conn.close();
        stat = otherConnection.createStatement();
        stat.executeUpdate("UPDATE FOO SET VAL = 'w' WHERE NAME = 'a'");
        stat.execute("INSERT INTO FOO VALUES ('z', 'zzz')");
        assertThrows(ErrorCode.CHECK_CONSTRAINT_VIOLATED_1, stat)
                .execute("INSERT INTO FOO VALUES ('q', 'a')");
        stat.execute("DROP TABLE FOO");
        otherConnection.close();

        // UNION subquery
        conn = getConnection("trigger");
        stat = conn.createStatement();
        stat.execute("CREATE TABLE FOO(NAME VARCHAR NOT NULL PRIMARY KEY)");
        stat.execute("ALTER TABLE FOO ADD CONSTRAINT C_UNION CHECK ("
                + "NOT EXISTS (SELECT NAME FROM FOO WHERE NAME = 'x' "
                + "UNION SELECT NAME FROM FOO WHERE NAME = 'y'))");
        stat.execute("INSERT INTO FOO VALUES ('a'), ('b')");
        otherConnection = getConnection("trigger");
        conn.close();
        stat = otherConnection.createStatement();
        stat.executeUpdate("UPDATE FOO SET NAME = 'c' WHERE NAME = 'a'");
        stat.execute("INSERT INTO FOO VALUES ('x')");
        assertThrows(ErrorCode.CHECK_CONSTRAINT_VIOLATED_1, stat)
                .execute("INSERT INTO FOO VALUES ('d')");
        stat.execute("DROP TABLE FOO");
        otherConnection.close();

        // View queried inside CHECK constraint subquery
        conn = getConnection("trigger");
        stat = conn.createStatement();
        stat.execute("CREATE TABLE BAR(NAME VARCHAR NOT NULL PRIMARY KEY)");
        stat.execute("CREATE VIEW V_BAR AS SELECT NAME FROM BAR");
        stat.execute("CREATE TABLE FOO(NAME VARCHAR NOT NULL PRIMARY KEY)");
        stat.execute("ALTER TABLE FOO ADD CONSTRAINT C_VIEW CHECK ("
                + "NOT EXISTS (SELECT 1 FROM V_BAR WHERE NAME = 'x'))");
        stat.execute("INSERT INTO BAR VALUES ('a')");
        stat.execute("INSERT INTO FOO VALUES ('a')");
        otherConnection = getConnection("trigger");
        conn.close();
        stat = otherConnection.createStatement();
        stat.execute("INSERT INTO BAR VALUES ('b')");
        stat.executeUpdate("UPDATE FOO SET NAME = 'b'");
        stat.execute("INSERT INTO BAR VALUES ('x')");
        assertThrows(ErrorCode.CHECK_CONSTRAINT_VIOLATED_1, stat)
                .execute("INSERT INTO FOO VALUES ('c')");
        stat.execute("DROP TABLE FOO");
        stat.execute("DROP VIEW V_BAR");
        stat.execute("DROP TABLE BAR");
        otherConnection.close();

        // Window function, ordered aggregate, and hypothetical-set aggregate in CHECK constraint
        conn = getConnection("trigger");
        stat = conn.createStatement();
        stat.execute("CREATE TABLE FOO(NAME VARCHAR NOT NULL PRIMARY KEY, GRP INT, VAL VARCHAR)");
        stat.execute("ALTER TABLE FOO ADD CONSTRAINT C_WIN CHECK ("
                + "COALESCE((SELECT ROW_NUMBER() OVER (PARTITION BY GRP ORDER BY VAL) "
                + "FROM FOO FETCH FIRST 1 ROW ONLY), 1) >= 1 "
                + "AND COALESCE(CARDINALITY((SELECT ARRAY_AGG(VAL ORDER BY VAL) FROM FOO)), 0) < 10 "
                + "AND COALESCE((SELECT RANK('m') WITHIN GROUP (ORDER BY VAL) FROM FOO), 1) >= 1)");
        stat.execute("INSERT INTO FOO VALUES ('a', 1, 'y'), ('b', 1, 'x'), ('c', 2, 'z')");
        otherConnection = getConnection("trigger");
        conn.close();
        stat = otherConnection.createStatement();
        stat.executeUpdate("UPDATE FOO SET VAL = 'w' WHERE NAME = 'a'");
        stat.execute("DROP TABLE FOO");
        otherConnection.close();

        // Domain CHECK constraint with subquery
        conn = getConnection("trigger");
        stat = conn.createStatement();
        stat.execute("CREATE TABLE BAR(NAME VARCHAR NOT NULL PRIMARY KEY)");
        stat.execute("INSERT INTO BAR VALUES ('a')");
        stat.execute("CREATE DOMAIN D_CHK AS VARCHAR CHECK ("
                + "(SELECT COUNT(*) FROM BAR WHERE NAME = 'x') = 0)");
        stat.execute("CREATE TABLE FOO(NAME D_CHK)");
        stat.execute("INSERT INTO FOO VALUES ('a')");
        otherConnection = getConnection("trigger");
        conn.close();
        stat = otherConnection.createStatement();
        stat.execute("INSERT INTO BAR VALUES ('b')");
        stat.executeUpdate("UPDATE FOO SET NAME = 'b'");
        stat.execute("DROP TABLE FOO");
        stat.execute("DROP DOMAIN D_CHK");
        stat.execute("DROP TABLE BAR");
        otherConnection.close();
    }

    private void testUniqueConstraintViolationMessage() throws SQLException {
        Connection conn = getConnection("trigger");
        Statement stat = conn.createStatement();
        stat.execute("CREATE TABLE TEST(A INT, B INT, CONSTRAINT UNIQUE_AB UNIQUE (A, B))");
        stat.execute("INSERT INTO TEST VALUES (1, 2)");
        try {
            stat.execute("INSERT INTO TEST VALUES (1, 2)");
        } catch (SQLException e) {
            String message = e.getMessage();
            // The name of the constraint is reported, not the name of its
            // underlying index.
            assertContains(message, "UNIQUE_AB UNIQUE ON PUBLIC.TEST");
            assertFalse(message, message.contains(" INDEX "));
        }
        stat.execute("DROP TABLE TEST");
        // An index that is not used by a constraint is still reported by its
        // own name.
        stat.execute("CREATE TABLE TEST(A INT)");
        stat.execute("CREATE UNIQUE INDEX UNIQUE_IDX ON TEST(A)");
        stat.execute("INSERT INTO TEST VALUES (1)");
        try {
            stat.execute("INSERT INTO TEST VALUES (1)");
        } catch (SQLException e) {
            assertContains(e.getMessage(), "UNIQUE_IDX ON PUBLIC.TEST");
        }
        stat.execute("DROP TABLE TEST");
        conn.close();
    }

    private void testCheckConstraintErrorMessage() throws SQLException {
        Connection conn = getConnection("trigger");
        Statement stat = conn.createStatement();

        stat.execute("create table companies(id identity)");
        stat.execute("create table departments(id identity, "
                + "company_id int not null, "
                + "foreign key(company_id) references companies(id))");
        stat.execute("create table connections (id identity, company_id int not null, "
                + "first int not null, `second` int not null, "
                + "foreign key (company_id) references companies(id), "
                + "foreign key (first) references departments(id), "
                + "foreign key (`second`) references departments(id), "
                + "check (select departments.company_id from departments, companies where "
                + "       departments.id in (first, `second`)) = company_id)");
        stat.execute("insert into companies(id) values(1)");
        stat.execute("insert into departments(id, company_id) "
                + "values(10, 1)");
        stat.execute("insert into departments(id, company_id) "
                + "values(20, 1)");
        assertThrows(ErrorCode.CHECK_CONSTRAINT_INVALID, stat)
            .execute("insert into connections(id, company_id, first, `second`) "
                + "values(100, 1, 10, 20)");

        stat.execute("drop table connections");
        stat.execute("drop table departments");
        stat.execute("drop table companies");
        conn.close();
    }

    /**
     * Regression test: we had a bug where the AlterTableAddConstraint class
     * used to sometimes pick the wrong unique index for a foreign key.
     */
    private void testMultiPartForeignKeys() throws SQLException {
        Connection conn = getConnection("trigger");
        Statement stat = conn.createStatement();
        stat.execute("DROP TABLE IF EXISTS TEST1");
        stat.execute("DROP TABLE IF EXISTS TEST2");

        stat.execute("create table test1(id int primary key, col1 int)");
        stat.execute("alter table test1 add constraint unique_test1 " +
                "unique (id,col1)");

        stat.execute("create table test2(id int primary key, col1 int)");
        stat.execute("alter table test2 add constraint fk_test2 " +
                "foreign key(id,col1) references test1 (id,col1)");

        stat.execute("insert into test1 values (1,1)");
        stat.execute("insert into test1 values (2,2)");
        stat.execute("insert into test1 values (3,3)");
        stat.execute("insert into test2 values (1,1)");
        assertThrows(23506, stat).execute("insert into test2 values (2,1)");
        assertSingleValue(stat, "select count(*) from test1", 3);
        assertSingleValue(stat, "select count(*) from test2", 1);

        stat.execute("drop table test1, test2");
        conn.close();
    }

    private void testTriggers() throws SQLException {
        mustNotCallTrigger = false;
        Connection conn = getConnection("trigger");
        Statement stat = conn.createStatement();
        stat.execute("DROP TABLE IF EXISTS TEST");
        stat.execute("CREATE TABLE TEST(ID INT PRIMARY KEY, NAME VARCHAR(255))");
        // CREATE TRIGGER trigger {BEFORE|AFTER}
        // {INSERT|UPDATE|DELETE|ROLLBACK} ON table
        // [FOR EACH ROW] [QUEUE n] [NOWAIT] CALL triggeredClass
        stat.execute("CREATE TRIGGER IF NOT EXISTS INS_BEFORE " +
                "BEFORE INSERT ON TEST " +
                "FOR EACH ROW NOWAIT CALL '" + getClass().getName() + '\'');
        stat.execute("CREATE TRIGGER IF NOT EXISTS INS_BEFORE " +
                "BEFORE INSERT ON TEST " +
                "FOR EACH ROW NOWAIT CALL '" + getClass().getName() + '\'');
        stat.execute("CREATE TRIGGER INS_AFTER " + "" +
                "AFTER INSERT ON TEST " +
                "FOR EACH ROW NOWAIT CALL '" + getClass().getName() + '\'');
        stat.execute("CREATE TRIGGER UPD_BEFORE " +
                "BEFORE UPDATE ON TEST " +
                "FOR EACH ROW NOWAIT CALL '" + getClass().getName() + '\'');
        stat.execute("CREATE TRIGGER INS_AFTER_ROLLBACK " +
                "AFTER INSERT, ROLLBACK ON TEST " +
                "FOR EACH ROW NOWAIT CALL '" + getClass().getName() + '\'');
        stat.execute("INSERT INTO TEST VALUES(1, 'Hello')");
        ResultSet rs;
        rs = stat.executeQuery("SCRIPT");
        checkRows(rs, new String[] {
                "CREATE FORCE TRIGGER \"PUBLIC\".\"INS_BEFORE\" " +
                    "BEFORE INSERT ON \"PUBLIC\".\"TEST\" " +
                    "FOR EACH ROW NOWAIT CALL '" + getClass().getName() + "';",
                "CREATE FORCE TRIGGER \"PUBLIC\".\"INS_AFTER\" " +
                    "AFTER INSERT ON \"PUBLIC\".\"TEST\" " +
                    "FOR EACH ROW NOWAIT CALL '" + getClass().getName() + "';",
                "CREATE FORCE TRIGGER \"PUBLIC\".\"UPD_BEFORE\" " +
                    "BEFORE UPDATE ON \"PUBLIC\".\"TEST\" " +
                    "FOR EACH ROW NOWAIT CALL '" + getClass().getName() + "';",
                "CREATE FORCE TRIGGER \"PUBLIC\".\"INS_AFTER_ROLLBACK\" " +
                    "AFTER INSERT, ROLLBACK ON \"PUBLIC\".\"TEST\" " +
                    "FOR EACH ROW NOWAIT CALL '" + getClass().getName() + "';",
                        });
        while (rs.next()) {
            String sql = rs.getString(1);
            if (sql.startsWith("CREATE TRIGGER")) {
                System.out.println(sql);
            }
        }

        rs = stat.executeQuery("SELECT * FROM TEST");
        rs.next();
        assertEquals("Hello-updated", rs.getString(2));
        assertFalse(rs.next());
        stat.execute("UPDATE TEST SET NAME=NAME||'-upd'");
        rs = stat.executeQuery("SELECT * FROM TEST");
        rs.next();
        assertEquals("Hello-updated-upd-updated2", rs.getString(2));
        assertFalse(rs.next());

        mustNotCallTrigger = true;
        stat.execute("DROP TRIGGER IF EXISTS INS_BEFORE");
        stat.execute("DROP TRIGGER IF EXISTS INS_BEFORE");
        stat.execute("DROP TRIGGER IF EXISTS INS_AFTER_ROLLBACK");
        assertThrows(ErrorCode.TRIGGER_NOT_FOUND_1, stat).
                execute("DROP TRIGGER INS_BEFORE");
        stat.execute("DROP TRIGGER  INS_AFTER");
        stat.execute("DROP TRIGGER  UPD_BEFORE");
        stat.execute("UPDATE TEST SET NAME=NAME||'-upd-no_trigger'");
        stat.execute("INSERT INTO TEST VALUES(100, 'Insert-no_trigger')");
        conn.close();

        conn = getConnection("trigger");

        mustNotCallTrigger = false;
        conn.close();
    }

    private void checkRows(ResultSet rs, String[] expected) throws SQLException {
        HashSet<String> set = new HashSet<>(Arrays.asList(expected));
        while (rs.next()) {
            set.remove(rs.getString(1));
        }
        if (set.size() > 0) {
            fail("set should be empty: " + set);
        }
    }

    private void testConcurrent() throws Exception {
        deleteDb("trigger");
        Connection conn = getConnection("trigger");
        Statement stat = conn.createStatement();
        stat.execute("CREATE TABLE TEST(A INT)");
        stat.execute("CREATE TRIGGER TEST_BEFORE BEFORE INSERT, UPDATE ON TEST FOR EACH ROW CALL " +
                StringUtils.quoteStringSQL(ConcurrentTrigger.class.getName()));
        Thread[] threads = new Thread[ConcurrentTrigger.N_T];
        AtomicInteger a = new AtomicInteger();
        for (int i = 0; i < ConcurrentTrigger.N_T; i++) {
            Thread thread = new Thread() {
                @Override
                public void run() {
                    try (Connection conn = getConnection("trigger")) {
                        PreparedStatement prep = conn.prepareStatement("INSERT INTO TEST(A) VALUES ?");
                        for (int j = 0; j < ConcurrentTrigger.N_R; j++) {
                            prep.setInt(1, a.getAndIncrement());
                            prep.executeUpdate();
                        }
                    } catch (SQLException e) {
                        throw DbException.convert(e);
                    }
                }
            };
            threads[i] = thread;
        }
        synchronized (TestTriggersConstraints.class) {
            AtomicIntegerArray array = ConcurrentTrigger.array;
            int l = array.length();
            for (int i = 0; i < l; i++) {
                array.set(i, 0);
            }
            for (Thread thread : threads) {
                thread.start();
            }
            for (Thread thread : threads) {
                thread.join();
            }
            for (int i = 0; i < l; i++) {
                assertEquals(1, array.get(i));
            }
        }
        conn.close();
    }

    public static final class ConcurrentTrigger extends TriggerAdapter {

        static final int N_T = 4;

        static final int N_R = 250;

        static final AtomicIntegerArray array = new AtomicIntegerArray(N_T * N_R);

        @Override
        public void fire(Connection conn, ResultSet oldRow, ResultSet newRow) throws SQLException {
            array.set(newRow.getInt(1), 1);
        }

    }

    @Override
    public void fire(Connection conn, Object[] oldRow, Object[] newRow)
            throws SQLException {
        if (mustNotCallTrigger) {
            throw new AssertionError("must not be called now");
        }
        if (conn == null) {
            throw new AssertionError("connection is null");
        }
        if (triggerName.startsWith("INS_BEFORE")) {
            newRow[1] = newRow[1] + "-updated";
        } else if (triggerName.startsWith("INS_AFTER")) {
            if (!newRow[1].toString().endsWith("-updated")) {
                throw new AssertionError("supposed to be updated");
            }
            checkCommit(conn);
        } else if (triggerName.startsWith("UPD_BEFORE")) {
            newRow[1] = newRow[1] + "-updated2";
        } else if (triggerName.startsWith("UPD_AFTER")) {
            if (!newRow[1].toString().endsWith("-updated2")) {
                throw new AssertionError("supposed to be updated2");
            }
            checkCommit(conn);
        }
    }

    @Override
    public void close() {
        // ignore
    }

    @Override
    public void remove() {
        // ignore
    }

    private void checkCommit(Connection conn) throws SQLException {
        assertThrows(ErrorCode.COMMIT_ROLLBACK_NOT_ALLOWED, conn).commit();
        assertThrows(ErrorCode.COMMIT_ROLLBACK_NOT_ALLOWED, conn.createStatement()).
                execute("CREATE TABLE X(ID INT)");
    }

    @Override
    public void init(Connection conn, String schemaName, String trigger,
            String tableName, boolean before, int type) {
        this.triggerName = trigger;
        if (!"TEST".equals(tableName)) {
            throw new AssertionError("supposed to be TEST");
        }
        if ((trigger.endsWith("AFTER") && before) ||
                (trigger.endsWith("BEFORE") && !before)) {
            throw new AssertionError("triggerName: " + trigger + " before:" + before);
        }
        if ((trigger.startsWith("UPD") && type != UPDATE) ||
                (trigger.startsWith("INS") && type != INSERT) ||
                (trigger.startsWith("DEL") && type != DELETE)) {
            throw new AssertionError("triggerName: " + trigger + " type:" + type);
        }
    }

}
