/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.test.jdbc;

import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;

import org.h2.test.TestBase;
import org.h2.test.TestDb;

/**
 * Tests for stored procedures with IN and OUT parameters and dynamic result
 * sets.
 */
public class TestStoredProcedure extends TestDb {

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
        deleteDb("storedProcedure");
        try (Connection conn = getConnection("storedProcedure")) {
            testInAndOutParameters(conn);
            testDynamicResultSet(conn);
        }
        deleteDb("storedProcedure");
    }

    private void testInAndOutParameters(Connection conn) throws SQLException {
        Statement stat = conn.createStatement();
        stat.execute("CREATE PROCEDURE mystored_proc(IN A INT, IN B INT, IN C INT, OUT D INT)"
                + " LANGUAGE JAVA PARAMETER STYLE JAVA EXTERNAL NAME '"
                + getClass().getName() + ".myStoredProc'");

        try (CallableStatement call = conn.prepareCall("CALL mystored_proc(?, ?, ?, ?)")) {
            call.setInt(1, 1);
            call.setInt(2, 2);
            call.setInt(3, 3);
            call.registerOutParameter(4, Types.INTEGER);
            call.execute();
            assertEquals(6, call.getInt(4));
            assertFalse(call.wasNull());
            assertEquals(6, call.getInt("D"));
            assertEquals(6, call.getObject(4));

            // the statement can be re-executed with different input values
            call.setInt(1, 10);
            call.setInt(2, 20);
            call.setInt(3, 30);
            call.executeUpdate();
            assertEquals(60, call.getInt(4));
        }

        stat.execute("DROP PROCEDURE mystored_proc");
    }

    private void testDynamicResultSet(Connection conn) throws SQLException {
        Statement stat = conn.createStatement();
        stat.execute("CREATE TABLE TEST(ID INT PRIMARY KEY, NAME VARCHAR)");
        stat.execute("INSERT INTO TEST VALUES (1, 'Hello'), (2, 'World'), (3, 'Cursor')");
        stat.execute("CREATE PROCEDURE mystored_cursor_proc(IN MIN_ID INT) DYNAMIC RESULT SETS 1"
                + " LANGUAGE JAVA PARAMETER STYLE JAVA READS SQL DATA EXTERNAL NAME '"
                + getClass().getName() + ".myStoredCursorProc'");

        try (CallableStatement call = conn.prepareCall("CALL mystored_cursor_proc(?)")) {
            call.setInt(1, 2);
            assertTrue(call.execute());
            try (ResultSet rs = call.getResultSet()) {
                assertTrue(rs.next());
                assertEquals(2, rs.getInt("ID"));
                assertEquals("World", rs.getString("NAME"));
                assertTrue(rs.next());
                assertEquals(3, rs.getInt("ID"));
                assertEquals("Cursor", rs.getString("NAME"));
                assertFalse(rs.next());
            }
            assertFalse(call.getMoreResults());
            assertEquals(-1, call.getUpdateCount());
        }

        stat.execute("DROP PROCEDURE mystored_cursor_proc");
        stat.execute("DROP TABLE TEST");
    }

    /**
     * Stored procedure with three IN parameters and one OUT parameter. OUT
     * parameters are passed as single-element arrays.
     *
     * @param a the first input value
     * @param b the second input value
     * @param c the third input value
     * @param d the output holder, receives the sum of the inputs
     */
    public static void myStoredProc(int a, int b, int c, int[] d) {
        d[0] = a + b + c;
    }

    /**
     * Stored procedure returning a dynamic result set. The result set holder
     * is not declared as an SQL parameter; it is passed as a trailing
     * single-element array and returned to the caller as the statement's
     * result set.
     *
     * @param conn the connection
     * @param minId the minimum ID to return
     * @param cursor the holder for the returned result set
     * @throws SQLException on failure
     */
    public static void myStoredCursorProc(Connection conn, int minId, ResultSet[] cursor) throws SQLException {
        PreparedStatement prep = conn.prepareStatement("SELECT ID, NAME FROM TEST WHERE ID >= ? ORDER BY ID");
        prep.setInt(1, minId);
        cursor[0] = prep.executeQuery();
    }

}
