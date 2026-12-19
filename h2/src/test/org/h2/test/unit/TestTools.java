/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.test.unit;

import java.awt.Button;
import java.awt.HeadlessException;
import java.awt.event.ActionEvent;
import java.awt.event.MouseEvent;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FileOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.io.Reader;
import java.io.Writer;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.sql.Blob;
import java.sql.Clob;
import java.sql.Connection;
import java.sql.Date;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Time;
import java.sql.Timestamp;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;
import org.h2.api.DatabaseEventListener;
import org.h2.api.ErrorCode;
import org.h2.engine.Constants;
import org.h2.engine.SysProperties;
import org.h2.message.DbException;
import org.h2.store.FileLister;
import org.h2.store.fs.FileUtils;
import org.h2.test.TestBase;
import org.h2.test.TestDb;
import org.h2.test.trace.Player;
import org.h2.tools.Backup;
import org.h2.tools.ChangeFileEncryption;
import org.h2.tools.Console;
import org.h2.tools.ConvertTraceFile;
import org.h2.tools.DeleteDbFiles;
import org.h2.tools.GUIConsole;
import org.h2.tools.Recover;
import org.h2.tools.Restore;
import org.h2.tools.RunScript;
import org.h2.tools.Script;
import org.h2.tools.Server;
import org.h2.tools.SimpleResultSet;
import org.h2.tools.SimpleResultSet.SimpleArray;
import org.h2.util.IOUtils;
import org.h2.util.JdbcUtils;
import org.h2.util.Task;
import org.h2.value.ValueUuid;

/**
 * Tests the database tools.
 */
public class TestTools extends TestDb {

    private static String lastUrl;
    private Server server;
    private List<Server> remainingServers = new ArrayList<>(3);

    /**
     * Run just this test.
     *
     * @param a ignored
     */
    public static void main(String... a) throws Exception {
        TestBase.createCaller().init().testFromMain();
    }

    @Override
    public boolean isEnabled() {
        if (config.networked) {
            return false;
        }
        return true;
    }

    @Override
    public void test() throws Exception {
        DeleteDbFiles.execute(getBaseDir(), null, true);
        org.h2.Driver.load();
        testSimpleResultSet();
        testTcpServerWithoutPort();
        testConsole();
        testJdbcDriverUtils();
        testWrongServer();
        testDeleteFiles();
        testScriptRunscriptLob();
        testServerMain();
        testConvertTraceFile();
        testManagementDb();
        testChangeFileEncryption(false);
        if (!config.splitFileSystem) {
            testChangeFileEncryption(true);
        }
        testChangeFileEncryptionWithWrongPassword();
        testServer();
        testScriptRunscript();
        testBackupRestore();
        testRestoreNestedEntry();
        testRestoreZipSlip();
        testRestoreOpenDatabase();
        testRestoreOpenDatabaseWithPrefix("nioMapped:");
        testRestoreOpenDatabaseWithPrefix("split:");
        testRecover();
        FileUtils.delete(getBaseDir() + "/b2.sql");
        FileUtils.delete(getBaseDir() + "/b2.sql.txt");
        FileUtils.delete(getBaseDir() + "/b2.zip");
    }

    private void testTcpServerWithoutPort() throws Exception {
        Server s1 = null;
        try {
            s1 = Server.createTcpServer().start();
            Server s2 = null;
            try {
                s2 = Server.createTcpServer().start();
                assertTrue(s1.getPort() != s2.getPort());
            } finally {
                if (s2 != null) s2.stop();
            }
        } finally {
            if (s1 != null) s1.stop();
        }

        try {
            s1 = Server.createTcpServer("-tcpPort", "9123").start();
            assertEquals(9123, s1.getPort());
            assertThrows(ErrorCode.EXCEPTION_OPENING_PORT_2, () -> Server.createTcpServer("-tcpPort", "9123").start());
        } finally {
            if (s1 != null) s1.stop();
        }
    }

    private void testConsole() throws Exception {
        String old = System.getProperty(SysProperties.H2_BROWSER);
        GUIConsole c = new GUIConsole();
        c.setOut(new PrintStream(new ByteArrayOutputStream()));
        try {

            // start including browser
            lastUrl = "-";
            System.setProperty(SysProperties.H2_BROWSER, "call:" +
                    TestTools.class.getName() + ".openBrowser");
            c.runTool("-web", "-webPort", "9002", "-tool", "-browser", "-tcp",
                    "-tcpPort", "9003", "-pg", "-pgPort", "9004");
            assertContains(lastUrl, ":9002");
            shutdownConsole(c);

            // check if starting the browser works
            c.runTool("-web", "-webPort", "9002", "-tool");
            lastUrl = "-";
            c.actionPerformed(new ActionEvent(this, 0, "console"));
            assertContains(lastUrl, ":9002");
            lastUrl = "-";
            // double-click prevention is 100 ms
            Thread.sleep(200);
            try {
                MouseEvent me = new MouseEvent(new Button(), 0, 0, 0, 0, 0, 0,
                        false, MouseEvent.BUTTON1);
                c.mouseClicked(me);
                assertContains(lastUrl, ":9002");
                lastUrl = "-";
                // no delay - ignore because it looks like a double click
                c.mouseClicked(me);
                assertEquals("-", lastUrl);
                // open the window
                c.actionPerformed(new ActionEvent(this, 0, "status"));
                c.actionPerformed(new ActionEvent(this, 0, "exit"));

                // check if the service was stopped
                c.runTool("-webPort", "9002");

            } catch (HeadlessException e) {
                // ignore
            }

            shutdownConsole(c);

            // trying to use the same port for two services should fail,
            // but also stop the first service
            assertThrows(ErrorCode.EXCEPTION_OPENING_PORT_2,
                    () -> c.runTool("-web", "-webPort", "9002", "-tcp", "-tcpPort", "9002"));
            c.runTool("-web", "-webPort", "9002");

        } finally {
            if (old != null) {
                System.setProperty(SysProperties.H2_BROWSER, old);
            } else {
                System.clearProperty(SysProperties.H2_BROWSER);
            }
            shutdownConsole(c);
        }
    }

    private static void shutdownConsole(Console c) {
        c.shutdown();
        if (Thread.currentThread().isInterrupted()) {
            // Clear interrupted state so test can continue its work safely
            try {
                Thread.sleep(1);
            } catch (InterruptedException e) {
                // Ignore
            }
        }
    }

    /**
     * This method is called via reflection.
     *
     * @param url the browser url
     */
    public static void openBrowser(String url) {
        lastUrl = url;
    }

    private void testSimpleResultSet() throws Exception {
        SimpleResultSet rs;
        rs = new SimpleResultSet();
        rs.addColumn(null, 0, 0, 0);
        rs.addRow(1);
        SimpleResultSet r = rs;
        assertThrows(IllegalStateException.class, () -> r.addColumn(null, 0, 0, 0));
        assertEquals(ResultSet.TYPE_FORWARD_ONLY, rs.getType());

        rs.next();
        assertEquals(1, rs.getInt(1));
        assertEquals("1", rs.getString(1));
        assertEquals("1", rs.getString("C1"));
        assertFalse(rs.wasNull());
        assertEquals("C1", rs.getMetaData().getColumnLabel(1));
        assertEquals("C1", rs.getColumnName(1));
        assertEquals(
                ResultSetMetaData.columnNullableUnknown,
                rs.getMetaData().isNullable(1));
        assertFalse(rs.getMetaData().isAutoIncrement(1));
        assertTrue(rs.getMetaData().isCaseSensitive(1));
        assertFalse(rs.getMetaData().isCurrency(1));
        assertFalse(rs.getMetaData().isDefinitelyWritable(1));
        assertTrue(rs.getMetaData().isReadOnly(1));
        assertTrue(rs.getMetaData().isSearchable(1));
        assertTrue(rs.getMetaData().isSigned(1));
        assertFalse(rs.getMetaData().isWritable(1));
        assertEquals("", rs.getMetaData().getCatalogName(1));
        assertEquals(Void.class.getName(), rs.getMetaData().getColumnClassName(1));
        assertEquals("NULL", rs.getMetaData().getColumnTypeName(1));
        assertEquals("", rs.getMetaData().getSchemaName(1));
        assertEquals("", rs.getMetaData().getTableName(1));
        assertEquals(ResultSet.HOLD_CURSORS_OVER_COMMIT, rs.getHoldability());
        assertEquals(1, rs.getColumnCount());

        rs = new SimpleResultSet();
        rs.setAutoClose(false);

        rs.addColumn("a", Types.BIGINT, 0, 0);
        rs.addColumn("b", Types.BINARY, 0, 0);
        rs.addColumn("c", Types.BOOLEAN, 0, 0);
        rs.addColumn("d", Types.DATE, 0, 0);
        rs.addColumn("e", Types.DECIMAL, 0, 0);
        rs.addColumn("f", Types.FLOAT, 0, 0);
        rs.addColumn("g", Types.VARCHAR, 0, 0);
        rs.addColumn("h", Types.ARRAY, 0, 0);
        rs.addColumn("i", Types.TIME, 0, 0);
        rs.addColumn("j", Types.TIMESTAMP, 0, 0);
        rs.addColumn("k", Types.CLOB, 0, 0);
        rs.addColumn("l", Types.BLOB, 0, 0);

        Date d = Date.valueOf("2001-02-03");
        byte[] b = {(byte) 0xab};
        Object[] a = {1, 2};
        Time t = Time.valueOf("10:20:30");
        Timestamp ts = Timestamp.valueOf("2002-03-04 10:20:30");
        Clob clob = new SimpleClob("Hello World");
        Blob blob = new SimpleBlob(new byte[]{(byte) 1, (byte) 2});
        rs.addRow(1, b, true, d, "10.3", Math.PI, "-3", a, t, ts, clob, blob);
        rs.addRow(BigInteger.ONE, null, true, null, BigDecimal.ONE, 1d, null, null, null, null, null);
        rs.addRow(BigInteger.ZERO, null, false, null, BigDecimal.ZERO, 0d, null, null, null, null, null);
        rs.addRow(null, null, null, null, null, null, null, null, null, null, null);
        rs.addRow(null, null, true, null, null, null, null, null, null, null, null);

        rs.next();

        assertEquals(1, rs.getLong(1));
        assertEquals((byte) 1, rs.getByte(1));
        assertEquals((short) 1, rs.getShort(1));
        assertEquals(1, rs.getLong("a"));
        assertEquals((byte) 1, rs.getByte("a"));
        assertEquals(1, rs.getInt("a"));
        assertEquals((short) 1, rs.getShort("a"));
        assertTrue(rs.getObject(1).getClass() == Integer.class);
        assertTrue(rs.getObject("a").getClass() == Integer.class);
        assertTrue(rs.getBoolean(1));

        assertEquals(b, rs.getBytes(2));
        assertEquals(b, rs.getBytes("b"));

        assertTrue(rs.getBoolean(3));
        assertTrue(rs.getBoolean("c"));
        assertEquals(d.getTime(), rs.getDate(4).getTime());
        assertEquals(d.getTime(), rs.getDate("d").getTime());

        assertTrue(new BigDecimal("10.3").equals(rs.getBigDecimal(5)));
        assertTrue(new BigDecimal("10.3").equals(rs.getBigDecimal("e")));
        assertEquals(10.3, rs.getDouble(5));
        assertEquals((float) 10.3, rs.getFloat(5));

        assertTrue(Math.PI == rs.getDouble(6));
        assertTrue(Math.PI == rs.getDouble("f"));
        assertTrue((float) Math.PI == rs.getFloat(6));
        assertTrue((float) Math.PI == rs.getFloat("f"));
        assertTrue(rs.getBoolean(6));

        assertEquals(-3, rs.getInt(7));
        assertEquals(-3, rs.getByte(7));
        assertEquals(-3, rs.getShort(7));
        assertEquals(-3, rs.getLong(7));

        Object[] a2 = (Object[]) rs.getArray(8).getArray();
        assertEquals(2, a2.length);
        assertTrue(a == a2);
        SimpleArray array = (SimpleArray) rs.getArray("h");
        assertEquals(Types.NULL, array.getBaseType());
        assertEquals("NULL", array.getBaseTypeName());
        a2 = (Object[]) array.getArray();
        array.free();
        assertEquals(2, a2.length);
        assertTrue(a == a2);

        assertTrue(t == rs.getTime("i"));
        assertTrue(t == rs.getTime(9));

        assertTrue(ts == rs.getTimestamp("j"));
        assertTrue(ts == rs.getTimestamp(10));

        assertTrue(clob == rs.getClob("k"));
        assertTrue(clob == rs.getClob(11));
        assertEquals("Hello World", rs.getString("k"));
        assertEquals("Hello World", rs.getString(11));

        assertTrue(blob == rs.getBlob("l"));
        assertTrue(blob == rs.getBlob(12));

        assertThrows(ErrorCode.INVALID_VALUE_2, (ResultSet) rs).
                getString(13);
        assertThrows(ErrorCode.COLUMN_NOT_FOUND_1, (ResultSet) rs).
                getString("NOT_FOUND");

        rs.next();

        assertTrue(rs.getBoolean(1));
        assertTrue(rs.getBoolean(3));
        assertTrue(rs.getBoolean(5));
        assertTrue(rs.getBoolean(6));

        rs.next();

        assertFalse(rs.getBoolean(1));
        assertFalse(rs.getBoolean(3));
        assertFalse(rs.getBoolean(5));
        assertFalse(rs.getBoolean(6));

        rs.next();

        assertEquals(0, rs.getLong(1));
        assertTrue(rs.wasNull());
        assertEquals(null, rs.getBytes(2));
        assertTrue(rs.wasNull());
        assertFalse(rs.getBoolean(3));
        assertTrue(rs.wasNull());
        assertNull(rs.getDate(4));
        assertTrue(rs.wasNull());
        assertNull(rs.getBigDecimal(5));
        assertTrue(rs.wasNull());
        assertEquals(0.0, rs.getDouble(5));
        assertTrue(rs.wasNull());
        assertEquals(0.0, rs.getDouble(6));
        assertTrue(rs.wasNull());
        assertEquals(0.0, rs.getFloat(6));
        assertTrue(rs.wasNull());
        assertEquals(0, rs.getInt(7));
        assertTrue(rs.wasNull());
        assertNull(rs.getArray(8));
        assertTrue(rs.wasNull());
        assertNull(rs.getTime(9));
        assertTrue(rs.wasNull());
        assertNull(rs.getTimestamp(10));
        assertTrue(rs.wasNull());
        assertNull(rs.getClob(11));
        assertTrue(rs.wasNull());
        assertNull(rs.getCharacterStream(11));
        assertTrue(rs.wasNull());
        assertNull(rs.getBlob(12));
        assertTrue(rs.wasNull());
        assertNull(rs.getBinaryStream(12));
        assertTrue(rs.wasNull());

        assertTrue(rs.next());
        assertTrue(rs.getBoolean(3));
        assertFalse(rs.wasNull());
        assertNull(rs.getObject(6, Float.class));
        assertTrue(rs.wasNull());

        // all updateX methods
        for (Method m: rs.getClass().getMethods()) {
            if (m.getName().startsWith("update")) {
                if (m.getName().equals("updateRow")) {
                    continue;
                }
                int len = m.getParameterTypes().length;
                if (m.getName().equals("updateObject") && m.getParameterTypes().length > 2) {
                    Class<?> p3 = m.getParameterTypes()[2];
                    if (p3.toString().indexOf("SQLType") >= 0) {
                        continue;
                    }
                }
                Object[] params = new Object[len];
                int i = 0;
                String expectedValue = null;
                for (Class<?> type : m.getParameterTypes()) {
                    Object o;
                    String e = null;
                    if (type == int.class) {
                        o = 1;
                        e = "1";
                    } else if (type == byte.class) {
                        o = (byte) 2;
                        e = "2";
                    } else if (type == double.class) {
                        o = (double) 3;
                        e = "3.0";
                    } else if (type == float.class) {
                        o = (float) 4;
                        e = "4.0";
                    } else if (type == long.class) {
                        o = (long) 5;
                        e = "5";
                    } else if (type == short.class) {
                        o = (short) 6;
                        e = "6";
                    } else if (type == boolean.class) {
                        o = false;
                        e = "false";
                    } else if (type == String.class) {
                        // columnName or value
                        o = "a";
                        e = "a";
                    } else {
                        o = null;
                    }
                    if (i == 1) {
                        expectedValue = e;
                    }
                    params[i] = o;
                    i++;
                }
                m.invoke(rs, params);
                if (params.length == 1) {
                    // updateNull
                    assertEquals(null, rs.getString(1));
                } else {
                    assertEquals(expectedValue, rs.getString(1));
                }
                // invalid column name / index
                Object invalidColumn;
                if (m.getParameterTypes()[0] == String.class) {
                    invalidColumn = "x";
                } else {
                    invalidColumn = 0;
                }
                params[0] = invalidColumn;
                try {
                    m.invoke(rs, params);
                    fail();
                } catch (InvocationTargetException e) {
                    SQLException e2 = (SQLException) e.getTargetException();
                    if (invalidColumn instanceof String) {
                        assertEquals(ErrorCode.COLUMN_NOT_FOUND_1,
                                e2.getErrorCode());
                    } else {
                        assertEquals(ErrorCode.INVALID_VALUE_2,
                                e2.getErrorCode());
                    }
                }
            }
        }
        assertEquals(ResultSet.FETCH_FORWARD, rs.getFetchDirection());
        assertEquals(0, rs.getFetchSize());
        assertEquals(ResultSet.TYPE_SCROLL_INSENSITIVE, rs.getType());
        assertNull(rs.getStatement());
        assertFalse(rs.isClosed());

        rs.beforeFirst();
        assertEquals(0, rs.getRow());
        assertTrue(rs.next());
        assertFalse(rs.isClosed());
        assertEquals(1, rs.getRow());
        assertTrue(rs.next());
        assertTrue(rs.next());
        assertTrue(rs.next());
        assertTrue(rs.next());
        assertFalse(rs.next());
        assertThrows(ErrorCode.NO_DATA_AVAILABLE, (ResultSet) rs).
                getInt(1);
        assertEquals(0, rs.getRow());
        assertFalse(rs.isClosed());
        rs.close();
        assertTrue(rs.isClosed());
        rs = new SimpleResultSet();
        rs.addColumn("TEST", Types.BINARY, 0, 0);
        UUID uuid = UUID.randomUUID();
        rs.addRow(uuid);
        rs.next();
        assertEquals(uuid, rs.getObject(1));
        assertEquals(uuid, ValueUuid.get(rs.getBytes(1)).getUuid());

        assertTrue(rs.isWrapperFor(Object.class));
        assertTrue(rs.isWrapperFor(ResultSet.class));
        assertTrue(rs.isWrapperFor(rs.getClass()));
        assertFalse(rs.isWrapperFor(Integer.class));
        assertTrue(rs == rs.unwrap(Object.class));
        assertTrue(rs == rs.unwrap(ResultSet.class));
        assertTrue(rs == rs.unwrap(rs.getClass()));
        SimpleResultSet rs2 = rs;
        assertThrows(ErrorCode.INVALID_VALUE_2, () -> rs2.unwrap(Integer.class));
    }

    private void testJdbcDriverUtils() {
        assertEquals("org.h2.Driver", JdbcUtils.getDriver("jdbc:h2:~/test"));
        assertEquals("org.postgresql.Driver", JdbcUtils.getDriver("jdbc:postgresql:test"));
        assertEquals(null, JdbcUtils.getDriver("jdbc:unknown:test"));
        try {
            JdbcUtils.getConnection("org.h2.Driver", "jdbc:h2x:test", "sa", "");
            fail("Expected SQLException: 08001");
        } catch (SQLException e) {
            assertEquals("08001", e.getSQLState());
        }
        try {
            JdbcUtils.getConnection("javax.naming.InitialContext", "ldap://localhost/ds", "sa", "");
            fail("Expected SQLException: 08001");
        } catch (SQLException e) {
            assertEquals("08001", e.getSQLState());
            assertEquals("Only java scheme is supported for JNDI lookups", e.getMessage());
        }
        try {
            JdbcUtils.getConnection("org.h2.Driver", "jdbc:h2:mem:", "sa", "", null, true);
            fail("Expected SQLException: " + ErrorCode.REMOTE_DATABASE_NOT_FOUND_1);
        } catch (SQLException e) {
            assertEquals(ErrorCode.REMOTE_DATABASE_NOT_FOUND_1, e.getErrorCode());
        }
    }

    private void testWrongServer() throws Exception {
        // try to connect when the server is not running
        assertThrows(ErrorCode.CONNECTION_BROKEN_1, () -> getConnection("jdbc:h2:tcp://localhost:9001/test"));
        final ServerSocket serverSocket = new ServerSocket(9001);
        Task task = new Task() {
            @Override
            public void call() throws Exception {
                while (!stop) {
                    Socket socket = serverSocket.accept();
                    byte[] data = new byte[1024];
                    data[0] = 'x';
                    OutputStream out = socket.getOutputStream();
                    out.write(data);
                    out.close();
                    socket.close();
                }
            }
        };
        try {
            task.execute();
            Thread.sleep(100);
            assertThrows(ErrorCode.CONNECTION_BROKEN_1, () -> getConnection("jdbc:h2:tcp://localhost:9001/test"));
        } finally {
            serverSocket.close();
            task.getException();
        }
    }

    private void testDeleteFiles() throws SQLException {
        if (config.memory) {
            return;
        }
        deleteDb("testDeleteFiles");
        Connection conn = getConnection("testDeleteFiles");
        Statement stat = conn.createStatement();
        stat.execute("create table test(c clob) as select space(10000) from dual");
        conn.close();
        // the name starts with the same string, but does not match it
        DeleteDbFiles.execute(getBaseDir(), "testDelete", true);
        conn = getConnection("testDeleteFiles");
        stat = conn.createStatement();
        ResultSet rs;
        rs = stat.executeQuery("select * from test");
        rs.next();
        rs.getString(1);
        conn.close();
        deleteDb("testDeleteFiles");
    }

    private void testServerMain() throws Exception {
        testNonSSL();
        if (!config.ci) {
            testSSL();
        }
    }

    private void testNonSSL() throws Exception {
        String result;
        Connection conn;

        try {
            result = runServer(0, new String[]{"-?"});
            assertContains(result, "Starts the H2 Console");
            assertTrue(result.indexOf("Unknown option") < 0);

            result = runServer(1, new String[]{"-xy"});
            assertContains(result, "Starts the H2 Console");
            assertContains(result, "Feature not supported");
            result = runServer(0, new String[]{"-ifNotExists", "-tcp",
                    "-tcpPort", "9001", "-tcpPassword", "abc"});
            assertContains(result, "tcp://");
            assertContains(result, ":9001");
            assertContains(result, "only local");
            assertTrue(result.indexOf("Starts the H2 Console") < 0);
            conn = getConnection("jdbc:h2:tcp://localhost:9001/mem:", "sa", "sa");
            conn.close();
            result = runServer(0, new String[]{"-tcpShutdown",
                    "tcp://localhost:9001", "-tcpPassword", "abc", "-tcpShutdownForce"});
            assertContains(result, "Shutting down");
        } finally {
            shutdownServers();
        }
    }

    private void testSSL() throws Exception {
        String result;
        Connection conn;

        try {
            result = runServer(0, new String[]{"-ifNotExists", "-tcp",
                    "-tcpAllowOthers", "-tcpPort", "9001", "-tcpPassword", "abcdef", "-tcpSSL"});
            assertContains(result, "ssl://");
            assertContains(result, ":9001");
            assertContains(result, "others can");
            assertTrue(result.indexOf("Starts the H2 Console") < 0);
            conn = getConnection("jdbc:h2:ssl://localhost:9001/mem:", "sa", "sa");
            conn.close();

            result = runServer(0, new String[]{"-tcpShutdown",
                    "ssl://localhost:9001", "-tcpPassword", "abcdef"});
            assertContains(result, "Shutting down");
            assertThrows(ErrorCode.CONNECTION_BROKEN_1,
                    () -> getConnection("jdbc:h2:ssl://localhost:9001/mem:", "sa", "sa"));

            result = runServer(0, new String[]{
                    "-ifNotExists", "-web", "-webPort", "9002", "-webAllowOthers", "-webSSL",
                    "-pg", "-pgAllowOthers", "-pgPort", "9003",
                    "-tcp", "-tcpAllowOthers", "-tcpPort", "9006", "-tcpPassword", "abc"});
            Server stop = server;
            assertContains(result, "https://");
            assertContains(result, ":9002");
            assertContains(result, "pg://");
            assertContains(result, ":9003");
            assertContains(result, "others can");
            assertTrue(result.indexOf("only local") < 0);
            assertContains(result, "tcp://");
            assertContains(result, ":9006");

            conn = getConnection("jdbc:h2:tcp://localhost:9006/mem:", "sa", "sa");
            conn.close();

            result = runServer(0, new String[]{"-tcpShutdown",
                    "tcp://localhost:9006", "-tcpPassword", "abc", "-tcpShutdownForce"});
            assertContains(result, "Shutting down");
            stop.shutdown();
            assertThrows(ErrorCode.CONNECTION_BROKEN_1,
                    () -> getConnection("jdbc:h2:tcp://localhost:9006/mem:", "sa", "sa"));
        } finally {
            shutdownServers();
        }
    }

    private String runServer(int exitCode, String... args) throws Exception {
        ByteArrayOutputStream buff = new ByteArrayOutputStream();
        PrintStream ps = new PrintStream(buff, false, "UTF-8");
        if (server != null) {
            remainingServers.add(server);
        }
        server = new Server();
        server.setOut(ps);
        int result = 0;
        try {
            server.runTool(args);
        } catch (SQLException e) {
            result = 1;
            e.printStackTrace(ps);
        }
        assertEquals(exitCode, result);
        ps.flush();
        return buff.toString(StandardCharsets.UTF_8);
    }

    private void shutdownServers() {
        for (Server remainingServer : remainingServers) {
            if (remainingServer != null) {
                remainingServer.shutdown();
            }
        }
        remainingServers.clear();
        if (server != null) {
            server.shutdown();
        }
    }

    private void testConvertTraceFile() throws Exception {
        deleteDb("toolsConvertTraceFile");
        org.h2.Driver.load();
        String url = "jdbc:h2:" + getBaseDir() + "/toolsConvertTraceFile";
        url = getURL(url, true);
        Connection conn = getConnection(url + ";TRACE_LEVEL_FILE=3", "sa", "sa");
        Statement stat = conn.createStatement();
        stat.execute(
                "create table test(id int primary key, name varchar, amount decimal(4, 2))");
        PreparedStatement prep = conn.prepareStatement(
                "insert into test values(?, ?, ?)");
        prep.setInt(1, 1);
        prep.setString(2, "Hello \\'Joe\n\\'");
        prep.setBigDecimal(3, new BigDecimal("10.20"));
        prep.executeUpdate();
        stat.execute("create table test2(id int primary key,\n" +
                "a real, b double, c bigint,\n" +
                "d smallint, e boolean, f varbinary, g date, h time, i timestamp)",
                Statement.NO_GENERATED_KEYS);
        prep = conn.prepareStatement(
                "insert into test2 values(1, ?, ?, ?, ?, ?, ?, ?, ?, ?)");
        prep.setFloat(1, Float.MIN_VALUE);
        prep.setDouble(2, Double.MIN_VALUE);
        prep.setLong(3, Long.MIN_VALUE);
        prep.setShort(4, Short.MIN_VALUE);
        prep.setBoolean(5, false);
        prep.setBytes(6, new byte[] { (byte) 10, (byte) 20 });
        prep.setDate(7, java.sql.Date.valueOf("2007-12-31"));
        prep.setTime(8, java.sql.Time.valueOf("23:59:59"));
        prep.setTimestamp(9, java.sql.Timestamp.valueOf("2007-12-31 23:59:59"));
        prep.executeUpdate();
        conn.close();

        ConvertTraceFile.main("-traceFile", getBaseDir() +
                "/toolsConvertTraceFile.trace.db", "-javaClass", getBaseDir() +
                "/Test", "-script", getBaseDir() + "/test.sql");
        FileUtils.delete(getBaseDir() + "/Test.java");

        String trace = getBaseDir() + "/toolsConvertTraceFile.trace.db";
        assertTrue(FileUtils.exists(trace));
        String newTrace = getBaseDir() + "/test.trace.db";
        FileUtils.delete(newTrace);
        assertFalse(FileUtils.exists(newTrace));
        FileUtils.move(trace, newTrace);
        deleteDb("toolsConvertTraceFile");
        Player.main(getBaseDir() + "/test.trace.db");
        testTraceFile(url);

        deleteDb("toolsConvertTraceFile");
        RunScript.main("-url", url, "-user", "sa", "-script", getBaseDir() +
                "/test.sql");
        testTraceFile(url);

        deleteDb("toolsConvertTraceFile");
        FileUtils.delete(getBaseDir() + "/toolsConvertTraceFile.h2.sql");
        FileUtils.delete(getBaseDir() + "/test.sql");
    }

    private void testTraceFile(String url) throws SQLException {
        Connection conn;
        Recover.main("-dir", getBaseDir(), "-db", "toolsConvertTraceFile");
        conn = getConnection(url, "sa", "");
        Statement stat = conn.createStatement();
        ResultSet rs;
        rs = stat.executeQuery("select * from test");
        rs.next();
        assertEquals(1, rs.getInt(1));
        assertEquals("Hello \\'Joe\n\\'", rs.getString(2));
        assertEquals("10.20", rs.getBigDecimal(3).toString());
        assertFalse(rs.next());
        rs = stat.executeQuery("select * from test2");
        rs.next();
        assertEquals(Float.MIN_VALUE, rs.getFloat("a"));
        assertEquals(Double.MIN_VALUE, rs.getDouble("b"));
        assertEquals(Long.MIN_VALUE, rs.getLong("c"));
        assertEquals(Short.MIN_VALUE, rs.getShort("d"));
        assertFalse(rs.getBoolean("e"));
        assertEquals(new byte[] { (byte) 10, (byte) 20 }, rs.getBytes("f"));
        assertEquals("2007-12-31", rs.getString("g"));
        assertEquals("23:59:59", rs.getString("h"));
        assertEquals("2007-12-31 23:59:59", rs.getString("i"));
        assertFalse(rs.next());
        conn.close();
    }

    private void testRecover() throws SQLException {
        if (config.memory) {
            return;
        }
        deleteDb("toolsRecover");
        org.h2.Driver.load();
        String url = getURL("toolsRecover", true);
        Connection conn = getConnection(url, "sa", "sa");
        Statement stat = conn.createStatement();
        stat.execute("create table test(id int primary key, " +
                "name varchar, b blob, c clob)");
        stat.execute("create table \"test 2\"(id int primary key, name varchar)");
        stat.execute("comment on table test is ';-)'");
        stat.execute("insert into test values" +
                "(1, 'Hello', SECURE_RAND(4100), '\u00e4' || space(4100))");
        ResultSet rs;
        rs = stat.executeQuery("select * from test");
        rs.next();
        byte[] b1 = rs.getBytes(3);
        String s1 = rs.getString(4);

        conn.close();
        Recover.main("-dir", getBaseDir(), "-db", "toolsRecover");

        // deleteDb would delete the .lob.db directory as well
        // deleteDb("toolsRecover");
        ArrayList<String> list = FileLister.getDatabaseFiles(getBaseDir(),
                "toolsRecover", true);
        for (String fileName : list) {
            if (!FileUtils.isDirectory(fileName)) {
                FileUtils.delete(fileName);
            }
        }

        conn = getConnection(url);
        stat = conn.createStatement();
        String suffix = ".h2.sql";
        stat.execute("runscript from '" + getBaseDir() + "/toolsRecover" +
                suffix + "'");
        rs = stat.executeQuery("select * from \"test 2\"");
        assertFalse(rs.next());
        rs = stat.executeQuery("select * from test");
        rs.next();
        assertEquals(1, rs.getInt(1));
        assertEquals("Hello", rs.getString(2));
        byte[] b2 = rs.getBytes(3);
        String s2 = rs.getString(4);
        assertEquals("\u00e4 ", s2.substring(0, 2));
        assertEquals(4100, b2.length);
        assertEquals(4101, s2.length());
        assertEquals(b1, b2);
        assertEquals(s1, s2);
        assertFalse(rs.next());
        conn.close();
        deleteDb("toolsRecover");
        FileUtils.delete(getBaseDir() + "/toolsRecover.h2.sql");
        String dir = getBaseDir() + "/toolsRecover.lobs.db";
        FileUtils.deleteRecursive(dir, false);
    }

    private void testManagementDb() throws SQLException {
        int count = getSize(2, 10);
        for (int i = 0; i < count; i++) {
            Server tcpServer = Server.
                    createTcpServer().start();
            tcpServer.stop();
            tcpServer = Server.createTcpServer("-tcpPassword", "abc").start();
            tcpServer.stop();
        }
    }

    private void testScriptRunscriptLob() throws Exception {
        String url = getURL("jdbc:h2:" + getBaseDir() +
                "/testScriptRunscriptLob", true);
        String user = "sa", password = "abc";
        String fileName = getBaseDir() + "/b2.sql";
        Connection conn = getConnection(url, user, password);
        conn.createStatement().execute(
                "CREATE TABLE TEST(ID INT PRIMARY KEY, BDATA BLOB, CDATA CLOB)");
        PreparedStatement prep = conn.prepareStatement(
                "INSERT INTO TEST VALUES(?, ?, ?)");

        prep.setInt(1, 1);
        prep.setNull(2, Types.BLOB);
        prep.setNull(3, Types.CLOB);
        prep.execute();

        prep.setInt(1, 2);
        prep.setString(2, "face");
        prep.setString(3, "face");
        prep.execute();

        Random random = new Random(1);
        prep.setInt(1, 3);
        byte[] large = new byte[getSize(10 * 1024, 100 * 1024)];
        random.nextBytes(large);
        prep.setBytes(2, large);
        String largeText = new String(large, StandardCharsets.ISO_8859_1);
        prep.setString(3, largeText);
        prep.execute();

        for (int i = 0; i < 2; i++) {
            ResultSet rs = conn.createStatement().executeQuery(
                    "SELECT * FROM TEST ORDER BY ID");
            rs.next();
            assertEquals(1, rs.getInt(1));
            assertNull(rs.getString(2));
            assertNull(rs.getString(3));
            rs.next();
            assertEquals(2, rs.getInt(1));
            assertEquals("face", rs.getString(2));
            assertEquals("face", rs.getString(3));
            rs.next();
            assertEquals(3, rs.getInt(1));
            assertEquals(large, rs.getBytes(2));
            assertEquals(largeText, rs.getString(3));
            assertFalse(rs.next());

            conn.close();
            Script.main("-url", url, "-user", user, "-password", password,
                    "-script", fileName);
            DeleteDbFiles.main("-dir", getBaseDir(), "-db",
                    "testScriptRunscriptLob", "-quiet");
            RunScript.main("-url", url, "-user", user, "-password", password,
                    "-script", fileName);
            conn = getConnection("jdbc:h2:" + getBaseDir() +
                    "/testScriptRunscriptLob", "sa", "abc");
        }
        conn.close();

    }

    private void testScriptRunscript() throws Exception {
        String url = getURL("jdbc:h2:" + getBaseDir() + "/testScriptRunscript",
                true);
        String user = "sa", password = "abc";
        String fileName = getBaseDir() + "/b2.sql";
        DeleteDbFiles.main("-dir", getBaseDir(), "-db", "testScriptRunscript",
                "-quiet");
        Connection conn = getConnection(url, user, password);
        conn.createStatement().execute("CREATE TABLE \u00f6()");
        conn.createStatement().execute(
                "CREATE TABLE TEST(ID INT PRIMARY KEY, NAME VARCHAR)");
        conn.createStatement().execute("INSERT INTO TEST VALUES(1, 'Hello')");
        conn.close();
        Script.main("-url", url, "-user", user, "-password", password,
                "-script", fileName, "-options", "nodata", "compression",
                "lzf", "cipher", "aes", "password", "'123'", "charset",
                "'utf-8'");
        Script.main("-url", url, "-user", user, "-password", password,
                "-script", fileName + ".txt");
        DeleteDbFiles.main("-dir", getBaseDir(), "-db", "testScriptRunscript",
                "-quiet");
        RunScript.main("-url", url, "-user", user, "-password", password,
                "-script", fileName, "-options", "compression", "lzf",
                "cipher", "aes", "password", "'123'", "charset", "'utf-8'");
        conn = getConnection(
                "jdbc:h2:" + getBaseDir() + "/testScriptRunscript", "sa", "abc");
        ResultSet rs = conn.createStatement()
                .executeQuery("SELECT * FROM TEST");
        assertFalse(rs.next());
        rs = conn.createStatement().executeQuery("SELECT * FROM \u00f6");
        assertFalse(rs.next());
        conn.close();

        DeleteDbFiles.main("-dir", getBaseDir(), "-db", "testScriptRunscript",
                "-quiet");
        RunScript tool = new RunScript();
        ByteArrayOutputStream buff = new ByteArrayOutputStream();
        tool.setOut(new PrintStream(buff, false, "UTF-8"));
        tool.runTool("-url", url, "-user", user, "-password", password,
                "-script", fileName + ".txt", "-showResults");
        assertContains(buff.toString(StandardCharsets.UTF_8), "Hello");


        // test parsing of BLOCKSIZE option
        DeleteDbFiles.main("-dir", getBaseDir(), "-db", "testScriptRunscript",
                "-quiet");
        conn = getConnection(url, user, password);
        conn.createStatement().execute(
                "CREATE TABLE TEST(ID INT PRIMARY KEY, NAME VARCHAR)");
        conn.close();
        Script.main("-url", url, "-user", user, "-password", password,
                "-script", fileName, "-options", "simple", "blocksize",
                "8192");

        // test parsing of COLUMNS option before TO
        DeleteDbFiles.main("-dir", getBaseDir(), "-db", "testScriptRunscript",
                "-quiet");
        conn = getConnection(url, user, password);
        conn.createStatement().execute(
                "CREATE TABLE TEST(ID INT PRIMARY KEY, NAME VARCHAR)");
        conn.createStatement().execute("INSERT INTO TEST VALUES(1, 'Hello')");
        conn.close();
        Script.main("-url", url, "-user", user, "-password", password,
                "-script", fileName, "-options", "simple", "columns");
        String script = IOUtils.readStringAndClose(
                IOUtils.getReader(FileUtils.newInputStream(fileName)), -1);
        assertContains(script,
                "INSERT INTO \"PUBLIC\".\"TEST\"(\"ID\", \"NAME\")");
    }

    private void testBackupRestore() throws SQLException {
        org.h2.Driver.load();
        String url = "jdbc:h2:" + getBaseDir() + "/testBackupRestore";
        String user = "sa", password = "abc";
        final String fileName = getBaseDir() + "/b2.zip";
        DeleteDbFiles.main("-dir", getBaseDir(), "-db", "testBackupRestore",
                "-quiet");
        Connection conn = getConnection(url, user, password);
        conn.createStatement().execute(
                "CREATE TABLE TEST(ID INT PRIMARY KEY, NAME VARCHAR)");
        conn.createStatement().execute("INSERT INTO TEST VALUES(1, 'Hello')");
        conn.close();
        Backup.main("-file", fileName, "-dir", getBaseDir(), "-db",
                "testBackupRestore", "-quiet");
        DeleteDbFiles.main("-dir", getBaseDir(), "-db", "testBackupRestore",
                "-quiet");
        Restore.main("-file", fileName, "-dir", getBaseDir(), "-db",
                "testBackupRestore", "-quiet");
        conn = getConnection("jdbc:h2:" + getBaseDir() + "/testBackupRestore",
                "sa", "abc");
        ResultSet rs = conn.createStatement()
                .executeQuery("SELECT * FROM TEST");
        assertTrue(rs.next());
        assertFalse(rs.next());
        // must fail when the database is in use
        assertThrows(ErrorCode.CANNOT_CHANGE_SETTING_WHEN_OPEN_1,
                () -> Backup.main("-file", fileName, "-dir", getBaseDir(), "-db", "testBackupRestore"));
        conn.close();
        DeleteDbFiles.main("-dir", getBaseDir(), "-db", "testBackupRestore",
                "-quiet");
    }

    private void testRestoreNestedEntry() throws Exception {
        String dir = getBaseDir();
        String target = dir + "/restoreNested";
        String zipFileName = dir + "/restoreNested.zip";
        try {
            try (ZipOutputStream out = new ZipOutputStream(new FileOutputStream(zipFileName))) {
                out.putNextEntry(new ZipEntry("nested/file.txt"));
                out.write("test".getBytes(StandardCharsets.UTF_8));
                out.closeEntry();
            }
            Restore.execute(zipFileName, target + "/", null);
            assertEquals("test", IOUtils.readStringAndClose(
                    IOUtils.getReader(FileUtils.newInputStream(target + "/nested/file.txt")), -1));
        } finally {
            FileUtils.delete(zipFileName);
            FileUtils.deleteRecursive(target, false);
        }
    }

    private void testRestoreZipSlip() throws Exception {
        String dir = getBaseDir();
        FileUtils.createDirectories(dir + "/restoreTarget");
        String zipFileName = dir + "/zipSlip.zip";
        for (String file : new String[] {"zipSlip.txt", "restoreTargetSibling/zipSlip.txt"}) {
            try (ZipOutputStream out = new ZipOutputStream(new FileOutputStream(zipFileName))) {
                out.putNextEntry(new ZipEntry("../" + file));
                out.write("owned".getBytes(StandardCharsets.UTF_8));
                out.closeEntry();
            }
            String escaped = dir + "/" + file;
            FileUtils.delete(escaped);
            assertThrows(DbException.class,
                    () -> Restore.execute(zipFileName, dir + "/restoreTarget", null));
            assertFalse(FileUtils.exists(escaped));
        }
        FileUtils.delete(zipFileName);
        FileUtils.deleteRecursive(dir + "/restoreTarget", false);
    }

    private void testRestoreOpenDatabase() throws Exception {
        org.h2.Driver.load();
        String dir = getBaseDir();
        String url = "jdbc:h2:" + dir + "/testRestoreOpen";
        String fileName = dir + "/testRestoreOpen.zip";
        DeleteDbFiles.main("-dir", dir, "-db", "testRestoreOpen", "-quiet");
        try (Connection conn = getConnection(url, "sa", "")) {
            Statement stat = conn.createStatement();
            stat.execute("CREATE TABLE TEST(ID INT PRIMARY KEY) AS SELECT X FROM SYSTEM_RANGE(1, 10)");
            stat.execute("BACKUP TO '" + fileName + "'");
            stat.execute("INSERT INTO TEST SELECT X FROM SYSTEM_RANGE(11, 20)");
            // must fail when the database is in use
            assertThrows(ErrorCode.CANNOT_CHANGE_SETTING_WHEN_OPEN_1,
                    () -> Restore.execute(fileName, dir, "testRestoreOpen"));
            stat.execute("INSERT INTO TEST SELECT X FROM SYSTEM_RANGE(21, 30)");
        }
        assertEquals(30, getRestoreOpenRowCount(url));
        // a failed restore must keep the database
        String shortFileName = dir + "/testRestoreOpenShort.zip";
        byte[] zip = IOUtils.readBytesAndClose(FileUtils.newInputStream(fileName), -1);
        try (OutputStream out = FileUtils.newOutputStream(shortFileName, false)) {
            out.write(zip, 0, zip.length / 2);
        }
        assertThrows(DbException.class, () -> Restore.execute(shortFileName, dir, "testRestoreOpen"));
        assertEquals(30, getRestoreOpenRowCount(url));
        for (String f : FileUtils.newDirectoryStream(dir)) {
            assertFalse(f, f.endsWith(Constants.SUFFIX_TEMP_FILE));
        }
        Restore.execute(fileName, dir, "testRestoreOpen");
        assertEquals(10, getRestoreOpenRowCount(url));
        FileUtils.delete(fileName);
        FileUtils.delete(shortFileName);
        DeleteDbFiles.main("-dir", dir, "-db", "testRestoreOpen", "-quiet");
    }

    private void testRestoreOpenDatabaseWithPrefix(String prefix) throws Exception {
        org.h2.Driver.load();
        String dir = getBaseDir();
        String url = "jdbc:h2:" + dir + "/testRestoreOpen";
        String fileName = dir + "/testRestoreOpen.zip";
        DeleteDbFiles.main("-dir", dir, "-db", "testRestoreOpen", "-quiet");
        try (Connection conn = getConnection(url, "sa", "")) {
            conn.createStatement().execute("CREATE TABLE TEST(ID INT PRIMARY KEY)");
        }
        Backup.execute(fileName, dir, "testRestoreOpen", true);
        try (Connection conn = getConnection("jdbc:h2:" + prefix + dir + "/testRestoreOpen", "sa", "")) {
            assertThrows(ErrorCode.CANNOT_CHANGE_SETTING_WHEN_OPEN_1,
                    () -> Restore.execute(fileName, dir, "testRestoreOpen"));
            // the refused restore must keep the file lock of the open database
            Process p = new ProcessBuilder(getJVM(), "-cp", getClassPath(), "org.h2.tools.Shell",
                    "-url", url, "-user", "sa", "-sql", "SELECT 1").redirectErrorStream(true).start();
            String output = new String(IOUtils.readBytesAndClose(p.getInputStream(), -1), StandardCharsets.UTF_8);
            assertTrue(p.waitFor(1, TimeUnit.MINUTES));
            assertContains(output, "90020");
        }
        FileUtils.delete(fileName);
        DeleteDbFiles.main("-dir", dir, "-db", "testRestoreOpen", "-quiet");
    }

    private int getRestoreOpenRowCount(String url) throws SQLException {
        try (Connection conn = getConnection(url, "sa", "")) {
            ResultSet rs = conn.createStatement().executeQuery("SELECT COUNT(*) FROM TEST");
            rs.next();
            return rs.getInt(1);
        }
    }

    private void testChangeFileEncryption(boolean split) throws SQLException {
        org.h2.Driver.load();
        final String dir = (split ? "split:19:" : "") + getBaseDir();
        String url = "jdbc:h2:" + dir + "/testChangeFileEncryption;CIPHER=AES";
        DeleteDbFiles.execute(dir, "testChangeFileEncryption", true);
        Connection conn = getConnection(url, "sa", "abc 123");
        Statement stat = conn.createStatement();
        stat.execute("CREATE TABLE TEST(ID INT PRIMARY KEY, DATA CLOB) "
                + "AS SELECT X, SPACE(3000) FROM SYSTEM_RANGE(1, 300)");
        conn.close();
        String[] args = { "-dir", dir, "-db", "testChangeFileEncryption",
                "-cipher", "AES", "-decrypt", "abc", "-quiet" };
        new ChangeFileEncryption().runTool(args);
        args = new String[] { "-dir", dir, "-db", "testChangeFileEncryption",
                "-cipher", "AES", "-encrypt", "def", "-quiet" };
        new ChangeFileEncryption().runTool(args);
        conn = getConnection(url, "sa", "def 123");
        stat = conn.createStatement();
        stat.execute("SELECT * FROM TEST");
        assertThrows(ErrorCode.CANNOT_CHANGE_SETTING_WHEN_OPEN_1,
                () -> new ChangeFileEncryption().runTool(new String[] { "-dir", dir, "-db", "testChangeFileEncryption",
                        "-cipher", "AES", "-decrypt", "def", "-quiet" }));
        conn.close();
        args = new String[] { "-dir", dir, "-db", "testChangeFileEncryption",
                "-quiet" };
        DeleteDbFiles.main(args);
    }

    private void testChangeFileEncryptionWithWrongPassword() throws SQLException {
        org.h2.Driver.load();
        final String dir = getBaseDir();
        String url = "jdbc:h2:" + dir + "/testChangeFileEncryption;CIPHER=AES";
        DeleteDbFiles.execute(dir, "testChangeFileEncryption", true);
        Connection conn = getConnection(url, "sa", "abc 123");
        Statement stat = conn.createStatement();
        stat.execute("CREATE TABLE TEST(ID INT PRIMARY KEY, DATA CLOB) "
                + "AS SELECT X, SPACE(3000) FROM SYSTEM_RANGE(1, 300)");
        conn.close();
        // try with wrong password, this used to have a bug where it kept the
        // file handle open
        assertThrows(SQLException.class, () -> ChangeFileEncryption.execute(dir, "testChangeFileEncryption", "AES",
                "wrong".toCharArray(), "def".toCharArray(), true));
        ChangeFileEncryption.execute(dir, "testChangeFileEncryption",
                "AES", "abc".toCharArray(), "def".toCharArray(),
                true);

        conn = getConnection(url, "sa", "def 123");
        stat = conn.createStatement();
        stat.execute("SELECT * FROM TEST");
        conn.close();
        String[] args = new String[] { "-dir", dir, "-db", "testChangeFileEncryption", "-quiet" };
        DeleteDbFiles.main(args);
    }

    private void testServer() throws SQLException {
        Connection conn;
        try {
            deleteDb("test");
            Server tcpServer = Server.createTcpServer("-ifNotExists",
                            "-baseDir", getBaseDir(),
                            "-tcpAllowOthers").start();
            remainingServers.add(tcpServer);
            final int port = tcpServer.getPort();
            conn = getConnection("jdbc:h2:tcp://localhost:" + port + "/test", "sa", "");
            conn.close();
            // must not be able to use a different base dir
            assertThrows(ErrorCode.IO_EXCEPTION_1,
                    () -> getConnection("jdbc:h2:tcp://localhost:" + port + "/../test", "sa", ""));
            assertThrows(ErrorCode.IO_EXCEPTION_1,
                    () -> getConnection("jdbc:h2:tcp://localhost:" + port + "/../test2/test", "sa", ""));
            assertThrows(ErrorCode.WRONG_USER_OR_PASSWORD,
                    () -> Server.shutdownTcpServer("tcp://localhost:" + port, "", true, false));
            tcpServer.stop();
            Server tcpServerWithPassword = Server.createTcpServer(
                            "-ifExists",
                            "-tcpPassword", "abc",
                            "-baseDir", getBaseDir()).start();
            final int prt = tcpServerWithPassword.getPort();
            remainingServers.add(tcpServerWithPassword);
            // must not be able to create new db
            assertThrows(ErrorCode.REMOTE_DATABASE_NOT_FOUND_1,
                    () -> getConnection("jdbc:h2:tcp://localhost:" + prt + "/test2", "sa", ""));
            assertThrows(ErrorCode.REMOTE_DATABASE_NOT_FOUND_1,
                    () -> getConnection("jdbc:h2:tcp://localhost:" + prt + "/test2;ifexists=false", "sa", ""));
            conn = getConnection("jdbc:h2:tcp://localhost:" + prt + "/test", "sa", "");
            conn.close();
            assertThrows(ErrorCode.WRONG_USER_OR_PASSWORD,
                    () -> Server.shutdownTcpServer("tcp://localhost:" + prt, "", true, false));
            conn = getConnection("jdbc:h2:tcp://localhost:" + prt + "/test", "sa", "");
            // conn.close();
            Server.shutdownTcpServer("tcp://localhost:" + prt, "abc", true, false);
            // check that the database is closed
            deleteDb("test");
            // server must have been closed
            assertThrows(ErrorCode.CONNECTION_BROKEN_1,
                    () -> getConnection("jdbc:h2:tcp://localhost:" + prt + "/test", "sa", ""));
            JdbcUtils.closeSilently(conn);
            // Test filesystem prefix and escape from baseDir
            deleteDb("testSplit");
            server = Server.createTcpServer("-ifNotExists",
                            "-baseDir", getBaseDir(),
                            "-tcpAllowOthers").start();
            final int p = server.getPort();
            conn = getConnection("jdbc:h2:tcp://localhost:" + p + "/split:testSplit", "sa", "");
            conn.close();

            assertThrows(ErrorCode.IO_EXCEPTION_1,
                    () -> getConnection("jdbc:h2:tcp://localhost:" + p + "/../test", "sa", ""));

            server.stop();
            deleteDb("testSplit");
            // zip: prefix must not escape from baseDir
            deleteDb("testZip");
            String dir = FileUtils.toRealPath(getBaseDir());
            conn = getConnection("jdbc:h2:" + dir + "/testZip", "sa", "");
            conn.close();
            Backup.execute(dir + "/testZip.zip", dir, "testZip", true);
            FileUtils.createDirectories(dir + "/testZipBase");
            server = Server.createTcpServer("-ifExists",
                            "-baseDir", dir + "/testZipBase").start();
            remainingServers.add(server);
            final int pz = server.getPort();
            assertThrows(ErrorCode.IO_EXCEPTION_1,
                    () -> getConnection("jdbc:h2:tcp://localhost:" + pz + "/zip:" + dir
                            + "/testZipBase/../testZip.zip!/testZip", "sa", ""));
            server.stop();
            FileUtils.delete(dir + "/testZip.zip");
            FileUtils.delete(dir + "/testZipBase");
            deleteDb("testZip");
            // a remote client must not get an arbitrary class instantiated on
            // the server through DATABASE_EVENT_LISTENER before it is
            // authenticated
            deleteDb("testListener");
            conn = getConnection("jdbc:h2:" + dir + "/testListener", "sa", "");
            conn.close();
            server = Server.createTcpServer("-ifExists", "-baseDir", dir).start();
            remainingServers.add(server);
            final int pl = server.getPort();
            RemoteListener.created = false;
            assertThrows(ErrorCode.WRONG_USER_OR_PASSWORD,
                    () -> getConnection("jdbc:h2:tcp://localhost:" + pl + "/testListener"
                            + ";DATABASE_EVENT_LISTENER='" + RemoteListener.class.getName() + "'",
                            "sa", "wrong"));
            assertFalse(RemoteListener.created);
            // the same for DEFAULT_TABLE_ENGINE, which is instantiated when
            // the stored tables are re-created during database open
            conn = getConnection("jdbc:h2:" + dir + "/testListener", "sa", "");
            conn.createStatement().execute("CREATE TABLE TEST(ID INT)");
            conn.close();
            RemoteTableEngine.created = false;
            assertThrows(ErrorCode.WRONG_USER_OR_PASSWORD,
                    () -> getConnection("jdbc:h2:tcp://localhost:" + pl + "/testListener"
                            + ";DEFAULT_TABLE_ENGINE=" + RemoteTableEngine.class.getName(),
                            "sa", "wrong"));
            assertFalse(RemoteTableEngine.created);
            server.stop();
            deleteDb("testListener");
        } finally {
            shutdownServers();
        }
    }

    /**
     * A database event listener that records whether it was instantiated.
     */
    public static class RemoteListener implements DatabaseEventListener {

        static volatile boolean created;

        public RemoteListener() {
            created = true;
        }

    }

    /**
     * A class that records whether it was instantiated.
     */
    public static class RemoteTableEngine {

        static volatile boolean created;

        public RemoteTableEngine() {
            created = true;
        }

    }

    /**
     * A simple Clob implementation.
     */
    static class SimpleClob implements Clob {

        private final String data;

        SimpleClob(String data) {
            this.data = data;
        }

        /**
         * Free the clob.
         */
        @Override
        public void free() throws SQLException {
            // ignore
        }

        @Override
        public InputStream getAsciiStream() throws SQLException {
            throw new UnsupportedOperationException();
        }

        @Override
        public Reader getCharacterStream() throws SQLException {
            throw new UnsupportedOperationException();
        }

        /**
         * Get the reader.
         *
         * @param pos the position
         * @param length the length
         * @return the reader
         */
        @Override
        public Reader getCharacterStream(long pos, long length)
                throws SQLException {
            throw new UnsupportedOperationException();
        }

        @Override
        public String getSubString(long pos, int length) throws SQLException {
            return data;
        }

        @Override
        public long length() throws SQLException {
            return data.length();
        }

        @Override
        public long position(String search, long start) throws SQLException {
            throw new UnsupportedOperationException();
        }

        @Override
        public long position(Clob search, long start) throws SQLException {
            throw new UnsupportedOperationException();
        }

        @Override
        public OutputStream setAsciiStream(long pos) throws SQLException {
            throw new UnsupportedOperationException();
        }

        @Override
        public Writer setCharacterStream(long pos) throws SQLException {
            throw new UnsupportedOperationException();
        }

        @Override
        public int setString(long pos, String str) throws SQLException {
            throw new UnsupportedOperationException();
        }

        @Override
        public int setString(long pos, String str, int offset, int len)
                throws SQLException {
            throw new UnsupportedOperationException();
        }

        @Override
        public void truncate(long len) throws SQLException {
            throw new UnsupportedOperationException();
        }

    }

    /**
     * A simple Blob implementation.
     */
    static class SimpleBlob implements Blob {

        private final byte[] data;

        SimpleBlob(byte[] data) {
            this.data = data;
        }

        /**
         * Free the blob.
         */
        @Override
        public void free() throws SQLException {
            // ignore
        }

        @Override
        public InputStream getBinaryStream() throws SQLException {
            throw new UnsupportedOperationException();
        }

        /**
         * Get the binary stream.
         *
         * @param pos the position
         * @param length the length
         * @return the input stream
         */
        @Override
        public InputStream getBinaryStream(long pos, long length)
                throws SQLException {
            throw new UnsupportedOperationException();
        }

        @Override
        public byte[] getBytes(long pos, int length) throws SQLException {
            throw new UnsupportedOperationException();
        }

        @Override
        public long length() throws SQLException {
            return data.length;
        }

        @Override
        public long position(byte[] pattern, long start) throws SQLException {
            throw new UnsupportedOperationException();
        }

        @Override
        public long position(Blob pattern, long start) throws SQLException {
            throw new UnsupportedOperationException();
        }

        @Override
        public OutputStream setBinaryStream(long pos) throws SQLException {
            throw new UnsupportedOperationException();
        }

        @Override
        public int setBytes(long pos, byte[] bytes) throws SQLException {
            throw new UnsupportedOperationException();
        }

        @Override
        public int setBytes(long pos, byte[] bytes, int offset, int len)
                throws SQLException {
            throw new UnsupportedOperationException();
        }

        @Override
        public void truncate(long len) throws SQLException {
            throw new UnsupportedOperationException();
        }

    }

}
