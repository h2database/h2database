/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.test.unit;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Arrays;

import org.h2.api.ErrorCode;
import org.h2.engine.Constants;
import org.h2.engine.GeneratedKeysMode;
import org.h2.engine.SessionRemote;
import org.h2.jdbc.JdbcConnection;
import org.h2.message.DbException;
import org.h2.result.ResultRemote;
import org.h2.security.SHA256;
import org.h2.test.TestBase;
import org.h2.tools.Server;
import org.h2.util.Task;
import org.h2.value.Transfer;

/**
 * Test that {@link Transfer} does not allocate memory from a length prefix
 * before the data behind it has been received.
 */
public class TestTransfer extends TestBase {

    private static final int VALUE_ARRAY = 17;
    private static final int VALUE_ROW = 27;
    private static final int TYPE_ENUM = 25;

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
        testOversizedBytesLength();
        testOversizedStringLength();
        testOversizedElementCount();
        testOversizedElementCountInRequest();
        testLargeCounts();
    }

    private void testOversizedBytesLength() throws Exception {
        // length prefix claims almost 2 GiB, but only three bytes follow
        byte[] payload = { 1, 2, 3 };
        try (ServerSocket server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            Task client = sendThenClose(server.getLocalPort(), Integer.MAX_VALUE, payload);
            try (Socket socket = server.accept()) {
                Transfer transfer = new Transfer(null, socket);
                transfer.init();
                assertThrows(EOFException.class, () -> transfer.readBytes());
            } finally {
                client.join();
            }
        }
    }

    private void testOversizedStringLength() throws Exception {
        try (ServerSocket server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            Task client = sendThenClose(server.getLocalPort(), Integer.MAX_VALUE, new byte[0]);
            try (Socket socket = server.accept()) {
                Transfer transfer = new Transfer(null, socket);
                transfer.init();
                assertThrows(EOFException.class, () -> transfer.readString());
            } finally {
                client.join();
            }
        }
    }

    private void testOversizedElementCount() throws Exception {
        for (int type : new int[] { VALUE_ARRAY, VALUE_ROW }) {
            testOversizedElementCount(transfer -> transfer.readValue(null), type, Integer.MAX_VALUE);
        }
        testOversizedElementCount(transfer -> transfer.readTypeInfo(), TYPE_ENUM, Integer.MAX_VALUE);
    }

    private void testOversizedElementCount(TransferReader reader, int... data) throws Exception {
        ByteArrayOutputStream payload = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(payload);
        for (int i = 1; i < data.length; i++) {
            out.writeInt(data[i]);
        }
        try (ServerSocket server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            Task client = sendThenClose(server.getLocalPort(), data[0], payload.toByteArray());
            try (Socket socket = server.accept()) {
                Transfer transfer = new Transfer(null, socket);
                transfer.init();
                assertThrows(EOFException.class, () -> reader.read(transfer));
            } finally {
                client.join();
            }
        }
    }

    private void testOversizedElementCountInRequest() throws Exception {
        Server server = Server.createTcpServer("-tcpPort", "0", "-ifNotExists").start();
        try {
            int max = Integer.MAX_VALUE;
            testOversizedRequest(server, SessionRemote.GET_JDBC_META, 0, max);
            // number of sets of parameters
            testOversizedRequest(server, SessionRemote.COMMAND_EXECUTE_BATCH_UPDATE, 1, max);
            // number of parameters in the first set
            testOversizedRequest(server, SessionRemote.COMMAND_EXECUTE_BATCH_UPDATE, 1, 1, max);
            testOversizedRequest(server, SessionRemote.COMMAND_EXECUTE_UPDATE, 1, 0,
                    GeneratedKeysMode.COLUMN_NUMBERS, max);
            testOversizedRequest(server, SessionRemote.COMMAND_EXECUTE_UPDATE, 1, 0,
                    GeneratedKeysMode.COLUMN_NAMES, max);
        } finally {
            server.stop();
        }
    }

    private void testOversizedRequest(Server server, int... request) throws Exception {
        try (Socket socket = new Socket(InetAddress.getLoopbackAddress(), server.getPort())) {
            Transfer transfer = new Transfer(null, socket);
            transfer.init();
            transfer.writeInt(Constants.TCP_PROTOCOL_VERSION_MAX_SUPPORTED);
            transfer.writeInt(Constants.TCP_PROTOCOL_VERSION_MAX_SUPPORTED);
            transfer.writeString("mem:transfer").writeString("jdbc:h2:mem:transfer");
            transfer.writeString("SA").writeBytes(SHA256.getKeyPasswordHash("SA", new char[0])).writeBytes(null);
            transfer.writeInt(0);
            transfer.flush();
            assertEquals(SessionRemote.STATUS_OK, transfer.readInt());
            transfer.setVersion(transfer.readInt());
            transfer.writeInt(SessionRemote.SESSION_PREPARE).writeInt(1).writeString("SET @A = 1").flush();
            assertEquals(SessionRemote.STATUS_OK, transfer.readInt());
            transfer.readBoolean();
            transfer.readBoolean();
            transfer.readInt();
            for (int x : request) {
                transfer.writeInt(x);
            }
            transfer.flush();
            // the server has to read until the end of the data, and not to fail
            // because it allocates memory for the declared number of elements
            socket.shutdownOutput();
            assertEquals(SessionRemote.STATUS_ERROR, transfer.readInt());
            SQLException e = SessionRemote.readSQLException(transfer);
            assertEquals(ErrorCode.IO_EXCEPTION_1, e.getErrorCode());
        }
    }

    private void testOversizedResult(SessionRemote session) throws Exception {
        int max = Integer.MAX_VALUE;
        // number of columns
        testOversizedElementCount(transfer -> new ResultRemote(session, transfer, 1, max, 1), 1);
        // number of rows
        testOversizedElementCount(transfer -> {
            try {
                return new ResultRemote(session, transfer, 1, 0, max);
            } catch (DbException e) {
                throw (Exception) e.getCause().getCause();
            }
        }, max);
    }

    private void testLargeCounts() throws Exception {
        Server server = Server.createTcpServer("-tcpPort", "0", "-ifNotExists").start();
        try (Connection conn = DriverManager.getConnection(
                "jdbc:h2:tcp://localhost:" + server.getPort() + "/mem:transfer", "SA", "")) {
            testOversizedResult((SessionRemote) ((JdbcConnection) conn).getSession());
            for (int count : new int[] { 1, 15, 16, 17, 32, 33, 1000 }) {
                testManyElements(conn, count);
            }
        } finally {
            server.stop();
        }
    }

    private void testManyElements(Connection conn, int count) throws SQLException {
        Integer[] array = new Integer[count];
        String[] names = new String[count];
        int[] numbers = new int[count];
        StringBuilder columns = new StringBuilder(), enumerators = new StringBuilder();
        for (int i = 0; i < count; i++) {
            array[i] = i;
            names[i] = "C" + i;
            numbers[i] = i + 1;
            columns.append(i == 0 ? "" : ", ").append("C").append(i).append(" INTEGER");
            enumerators.append(i == 0 ? "" : ", ").append("'E").append(i).append('\'');
        }
        String parameters = "?, ".repeat(count - 1) + '?';
        // array and row values, in both directions
        try (PreparedStatement prep = conn.prepareStatement("SELECT ?, ROW (" + parameters + ')')) {
            prep.setObject(1, array);
            for (int i = 0; i < count; i++) {
                prep.setInt(i + 2, i);
            }
            try (ResultSet rs = prep.executeQuery()) {
                assertTrue(rs.next());
                assertEquals(array, (Object[]) rs.getArray(1).getArray());
                ResultSet row = (ResultSet) rs.getObject(2);
                assertEquals(count, row.getMetaData().getColumnCount());
                assertTrue(row.next());
                for (int i = 0; i < count; i++) {
                    assertEquals(i, row.getInt(i + 1));
                }
            }
        }
        try (Statement stat = conn.createStatement()) {
            // enumerators of a data type
            try (ResultSet rs = stat.executeQuery(
                    "SELECT CAST('E" + (count - 1) + "' AS ENUM(" + enumerators + "))")) {
                assertTrue(rs.next());
                assertEquals("E" + (count - 1), rs.getString(1));
            }
            stat.execute("CREATE TABLE TEST(" + columns + ')');
        }
        // batch parameters, requested generated keys, and columns of a result
        int rows = Math.min(count, 33);
        String insert = "INSERT INTO TEST VALUES (" + parameters + ')';
        try (PreparedStatement byName = conn.prepareStatement(insert, names);
                PreparedStatement byNumber = conn.prepareStatement(insert, numbers)) {
            for (PreparedStatement prep : Arrays.asList(byName, byNumber)) {
                for (int row = 0; row < rows; row++) {
                    for (int i = 0; i < count; i++) {
                        prep.setInt(i + 1, i);
                    }
                    prep.addBatch();
                }
                assertEquals(rows, prep.executeBatch().length);
                try (ResultSet rs = prep.getGeneratedKeys()) {
                    assertEquals(count, rs.getMetaData().getColumnCount());
                    for (int row = 0; row < rows; row++) {
                        assertTrue(rs.next());
                        assertEquals(count - 1, rs.getInt(count));
                    }
                    assertFalse(rs.next());
                }
            }
        }
        try (Statement stat = conn.createStatement()) {
            stat.execute("DROP TABLE TEST");
        }
    }

    private static Task sendThenClose(int port, int length, byte[] payload) {
        return new Task() {
            @Override
            public void call() throws Exception {
                try (Socket socket = new Socket(InetAddress.getLoopbackAddress(), port)) {
                    DataOutputStream out = new DataOutputStream(socket.getOutputStream());
                    out.writeInt(length);
                    out.write(payload);
                    out.flush();
                }
            }
        }.execute();
    }

    /**
     * Reads something from a transfer object.
     */
    @FunctionalInterface
    private interface TransferReader {
        Object read(Transfer transfer) throws Exception;
    }

}
