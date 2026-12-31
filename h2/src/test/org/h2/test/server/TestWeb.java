/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.test.server;

import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.io.PrintStream;
import java.io.PrintWriter;
import java.io.UnsupportedEncodingException;
import java.net.ConnectException;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.attribute.PosixFileAttributeView;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.Principal;
import java.sql.Connection;
import java.util.ArrayList;
import java.util.Enumeration;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Vector;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import javax.servlet.AsyncContext;
import javax.servlet.DispatcherType;
import javax.servlet.RequestDispatcher;
import javax.servlet.ServletConfig;
import javax.servlet.ServletContext;
import javax.servlet.ServletException;
import javax.servlet.ServletInputStream;
import javax.servlet.ServletOutputStream;
import javax.servlet.ServletRequest;
import javax.servlet.ServletResponse;
import javax.servlet.WriteListener;
import javax.servlet.http.Cookie;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import javax.servlet.http.HttpSession;
import javax.servlet.http.HttpUpgradeHandler;
import javax.servlet.http.Part;

import org.h2.api.ErrorCode;
import org.h2.engine.Constants;
import org.h2.engine.SysProperties;
import org.h2.jdbc.JdbcSQLFeatureNotSupportedException;
import org.h2.jdbc.JdbcSQLNonTransientException;
import org.h2.server.web.WebServer;
import org.h2.server.web.WebServlet;
import org.h2.store.fs.FileUtils;
import org.h2.test.TestBase;
import org.h2.test.TestDb;
import org.h2.tools.Server;
import org.h2.util.StringUtils;
import org.h2.util.Task;

/**
 * Tests the H2 Console application.
 */
public class TestWeb extends TestDb {

    private static volatile String lastUrl;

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
        testServlet();
        testWrongParameters();
        testTools();
        testAlreadyRunning();
        testStartWebServerWithConnection();
        testServer();
        testHostHeader();
        testErrorResponseType();
        testRequestFraming();
        testManyParameters();
        testWebApp();
        testAdminSessionsEscaped();
        testSessionValuesEscaped();
        testContentSecurityPolicy();
        testIfExists();
        testPropertiesFilePermissions();

        testSpecialAutoComplete();
    }

    private void testServlet() throws Exception {
        WebServlet servlet = new WebServlet();
        final HashMap<String, String> configMap = new HashMap<>();
        configMap.put("ifExists", "");
        configMap.put("", "");
        ServletConfig config = new ServletConfig() {

            @Override
            public String getServletName() {
                return "H2Console";
            }

            @Override
            public Enumeration<String> getInitParameterNames() {
                return new Vector<>(configMap.keySet()).elements();
            }

            @Override
            public String getInitParameter(String name) {
                return configMap.get(name);
            }

            @Override
            public ServletContext getServletContext() {
                return null;
            }

        };
        servlet.init(config);


        TestHttpServletRequest request = new TestHttpServletRequest();
        request.setPathInfo("/");
        TestHttpServletResponse response = new TestHttpServletResponse();
        TestServletOutputStream out = new TestServletOutputStream();
        response.setServletOutputStream(out);
        servlet.doGet(request, response);
        assertContains(out.toString(), "location.href = 'login.jsp");
        String policy = response.getHeader("Content-Security-Policy");
        assertStartsWith(policy, "script-src 'nonce-");
        String nonce = policy.substring("script-src 'nonce-".length(), policy.indexOf("';"));
        assertContains(out.toString(), "<script type=\"text/javascript\" nonce=\"" + nonce + "\">");

        // DNS rebinding: loopback client, but a foreign Host header
        request = new TestHttpServletRequest();
        request.setPathInfo("/");
        request.setServerName("attacker.example");
        response = new TestHttpServletResponse();
        out = new TestServletOutputStream();
        response.setServletOutputStream(out);
        servlet.doGet(request, response);
        assertContains(out.toString(), "('webAllowOthers') are disabled");
        servlet.destroy();
    }

    private void testWrongParameters() {
        assertThrows(ErrorCode.FEATURE_NOT_SUPPORTED_1, () -> Server.createPgServer("-pgPort 8182"));
        assertThrows(ErrorCode.FEATURE_NOT_SUPPORTED_1, () -> Server.createTcpServer("-tcpPort 8182"));
        assertThrows(ErrorCode.FEATURE_NOT_SUPPORTED_1, () -> Server.createWebServer("-webPort=8182"));
    }

    private void testAlreadyRunning() throws Exception {
        Server server = Server.createWebServer(
                "-webPort", "8182", "-properties", "null");
        server.start();
        try {
            assertContains(server.getStatus(), "server running");
            Server server2 = Server.createWebServer(
                    "-webPort", "8182", "-properties", "null");
            assertEquals("Not started", server2.getStatus());
            try {
                server2.start();
                fail();
            } catch (Exception e) {
                assertContains(e.toString(), "port may be in use");
                assertContains(server2.getStatus(),
                        "could not be started");
            } finally {
                server2.stop();
            }
        } finally {
            server.stop();
        }
    }

    private void testPropertiesFilePermissions() throws Exception {
        String dir = getBaseDir() + "/webProperties";
        FileUtils.deleteRecursive(dir, false);
        FileUtils.createDirectories(dir);
        String fileName = dir + "/" + Constants.SERVER_PROPERTIES_NAME;
        Server server = Server.createWebServer("-webPort", "8182", "-properties", dir);
        try {
            WebServer webServer = (WebServer) server.getService();
            ArrayList<String> commandHistory = new ArrayList<>();
            commandHistory.add("SELECT 1");
            webServer.saveCommandHistoryList(commandHistory);
            assertTrue(FileUtils.exists(fileName));
            Path path = Paths.get(FileUtils.toRealPath(fileName));
            if (Files.getFileStore(path).supportsFileAttributeView(PosixFileAttributeView.class)) {
                assertEquals("rw-------", PosixFilePermissions.toString(Files.getPosixFilePermissions(path)));
            }
        } finally {
            server.stop();
            FileUtils.deleteRecursive(dir, false);
        }
    }

    private void testTools() throws Exception {
        if (config.memory || config.cipher != null) {
            return;
        }
        deleteDb(getTestName());
        Connection conn = getConnection(getTestName());
        conn.createStatement().execute(
                "create table test(id int) as select 1");
        conn.close();
        String hash = WebServer.encodeAdminPassword("1234567890AB");
        try {
            Server.main("-web", "-webPort", "8182",
                    "-properties", "null", "-tcp", "-tcpPort", "9101", "-webAdminPassword", hash);
            fail("Expected exception");
        } catch (JdbcSQLFeatureNotSupportedException e) {
            // Expected
        }
        Server server = new Server();
        server.setOut(new PrintStream(new ByteArrayOutputStream()));
        try {
            server.runTool("-web", "-webPort", "8182",
                    "-properties", "null", "-tcp", "-tcpPort", "9101", "-webAdminPassword", "123");
            fail("Expected exception");
        } catch (JdbcSQLNonTransientException e) {
            // Expected
        }
        server.runTool("-web", "-webPort", "8182",
                "-properties", "null", "-tcp", "-tcpPort", "9101", "-webAdminPassword", hash);
        try {
            String url = "http://localhost:8182";
            WebClient client;
            String result;
            client = new WebClient();
            result = client.get(url);
            client.readSessionId(result);
            result = client.get(url, "adminLogin.do?password=1234567890AB");
            result = client.get(url, "tools.jsp");
            FileUtils.delete(getBaseDir() + "/backup.zip");
            result = client.get(url, "tools.do?tool=Backup&args=-dir," +
                    getBaseDir() + ",-db," + getTestName() + ",-file," +
                    getBaseDir() + "/backup.zip");
            deleteDb(getTestName());
            assertTrue(FileUtils.exists(getBaseDir() + "/backup.zip"));
            result = client.get(url,
                    "tools.do?tool=DeleteDbFiles&args=-dir," +
                    getBaseDir() + ",-db," + getTestName());
            String fn = getBaseDir() + "/" + getTestName() + Constants.SUFFIX_MV_FILE;
            assertFalse(FileUtils.exists(fn));
            result = client.get(url, "tools.do?tool=Restore&args=-dir," +
                    getBaseDir() + ",-db," + getTestName() +",-file," + getBaseDir() +
                    "/backup.zip");
            assertTrue(FileUtils.exists(fn));
            FileUtils.delete(getBaseDir() + "/web.h2.sql");
            FileUtils.delete(getBaseDir() + "/backup.zip");
            result = client.get(url, "tools.do?tool=Recover&args=-dir," +
                    getBaseDir() + ",-db," + getTestName());
            assertTrue(FileUtils.exists(getBaseDir() + "/" + getTestName() + ".h2.sql"));
            FileUtils.delete(getBaseDir() + "/web.h2.sql");
            result = client.get(url, "tools.do?tool=RunScript&args=-script," +
                    getBaseDir() + "/" + getTestName() + ".h2.sql,-url," +
                    getURL(getTestName(), true) +
                    ",-user," + getUser() + ",-password," + getPassword());
            FileUtils.delete(getBaseDir() + "/" + getTestName() + ".h2.sql");
            assertTrue(FileUtils.exists(fn));
            deleteDb(getTestName());
        } finally {
            server.shutdown();
        }
    }

    private void testServer() throws Exception {
        Server server = new Server();
        server.setOut(new PrintStream(new ByteArrayOutputStream()));
        server.runTool("-web", "-webPort", "8182", "-properties",
                "null", "-tcp", "-tcpPort", "9101");
        try {
            String url = "http://localhost:8182";
            WebClient client;
            String result;
            client = new WebClient();
            client.setAcceptLanguage("de-de,de;q=0.5");
            result = client.get(url);
            client.readSessionId(result);
            result = client.get(url, "login.jsp");
            assertEquals("text/html", client.getContentType());
            assertContains(result, "Einstellung");
            client.get(url, "favicon.ico");
            assertEquals("image/x-icon", client.getContentType());
            client.get(url, "ico_ok.gif");
            assertEquals("image/gif", client.getContentType());
            client.get(url, "tree.js");
            assertEquals("text/javascript", client.getContentType());
            client.get(url, "stylesheet.css");
            assertEquals("text/css", client.getContentType());
            client.get(url, "admin.do");
            try {
                client.get(url, "adminShutdown.do");
            } catch (IOException e) {
                // expected
                Thread.sleep(1000);
            }
        } finally {
            server.shutdown();
        }
        // it should be stopped now
        server = Server.createTcpServer("-tcpPort", "9101");
        server.start();
        server.stop();
    }

    private void testHostHeader() throws Exception {
        Server server = Server.createWebServer("-webPort", "8182", "-properties", "null");
        server.start();
        try {
            assertEquals("HTTP/1.1 200 OK", getStatusLine("localhost:8182", null));
            // DNS rebinding: foreign Host header
            assertEquals("HTTP/1.1 404 Not Found", getStatusLine("attacker.example:8182", null));
            // a header whose name only starts with "host" must not replace it
            assertEquals("HTTP/1.1 404 Not Found", getStatusLine("attacker.example:8182", "Hostname: localhost"));
        } finally {
            server.stop();
        }
    }

    private void testErrorResponseType() throws Exception {
        Server server = Server.createWebServer("-webPort", "8182", "-properties", "null");
        server.start();
        try {
            // the body repeats the requested file
            ArrayList<String> head = getResponseHead(
                    "GET /<script>alert(1)</script> HTTP/1.1\r\nHost: localhost:8182\r\n\r\n");
            assertEquals("HTTP/1.1 404 Not Found", head.get(0));
            assertTrue(head.contains("Content-Type: text/plain; charset=utf-8"));
            assertTrue(head.contains("X-Content-Type-Options: nosniff"));
            // the body of a refused Host header repeats that header
            head = getResponseHead("GET /index.html HTTP/1.1\r\nHost: attacker.example:8182\r\n\r\n");
            assertEquals("HTTP/1.1 404 Not Found", head.get(0));
            assertTrue(head.contains("Content-Type: text/plain; charset=utf-8"));
            assertTrue(head.contains("X-Content-Type-Options: nosniff"));
        } finally {
            server.stop();
        }
    }

    private static ArrayList<String> getResponseHead(String request) throws IOException {
        ArrayList<String> lines = new ArrayList<>();
        try (Socket socket = new Socket("localhost", 8182)) {
            socket.setSoTimeout(30_000);
            OutputStream out = socket.getOutputStream();
            out.write(request.getBytes(StandardCharsets.ISO_8859_1));
            out.flush();
            BufferedReader reader = new BufferedReader(
                    new InputStreamReader(socket.getInputStream(), StandardCharsets.ISO_8859_1));
            for (String line; (line = reader.readLine()) != null && !line.isEmpty();) {
                lines.add(line);
            }
        }
        return lines;
    }

    private void testRequestFraming() throws Exception {
        Server server = Server.createWebServer("-webPort", "8182", "-properties", "null");
        server.start();
        try {
            String smuggled = "GET /favicon.ico HTTP/1.1\r\nHost: localhost:8182\r\n\r\n";
            // only Content-Length bytes of the body are read, so a request
            // whose framing is ambiguous must be refused instead of leaving
            // the rest of it to be read as the next request
            assertRequestRefused("Transfer-Encoding: chunked\r\n", smuggled);
            assertRequestRefused("Content-Length: " + smuggled.length() + "\r\nContent-Length: 0\r\n",
                    smuggled);
            assertRequestRefused("Content-Length: -" + smuggled.length() + "\r\n", smuggled);
        } finally {
            server.stop();
        }
    }

    private void assertRequestRefused(String framingHeader, String body) throws IOException {
        ArrayList<String> statusLines = new ArrayList<>();
        try (Socket socket = new Socket("localhost", 8182)) {
            socket.setSoTimeout(30_000);
            OutputStream out = socket.getOutputStream();
            out.write(("POST /index.html HTTP/1.1\r\nHost: localhost:8182\r\n"
                    + "Connection: keep-alive\r\n" + framingHeader + "\r\n" + body)
                    .getBytes(StandardCharsets.ISO_8859_1));
            out.flush();
            BufferedReader reader = new BufferedReader(
                    new InputStreamReader(socket.getInputStream(), StandardCharsets.ISO_8859_1));
            for (String line; (line = reader.readLine()) != null;) {
                if (line.startsWith("HTTP/1.1 ")) {
                    statusLines.add(line);
                }
            }
        }
        assertEquals(1, statusLines.size());
        assertEquals("HTTP/1.1 400 Bad Request", statusLines.get(0));
    }

    private void testManyParameters() throws Exception {
        Server server = Server.createWebServer("-webPort", "8182", "-properties", "null");
        server.start();
        try (Socket socket = new Socket("localhost", 8182)) {
            StringBuilder builder = new StringBuilder();
            for (int i = 0; i < 1 << 19; i++) {
                builder.append("a=b&");
            }
            byte[] body = builder.toString().getBytes(StandardCharsets.ISO_8859_1);
            // took minutes when each parameter copied the rest of the body
            socket.setSoTimeout(30_000);
            OutputStream out = socket.getOutputStream();
            out.write(("POST /index.do HTTP/1.1\r\nHost: localhost:8182\r\nContent-Length: " + body.length
                    + "\r\n\r\n").getBytes(StandardCharsets.ISO_8859_1));
            out.write(body);
            out.flush();
            assertEquals("HTTP/1.1 200 OK",
                    new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.ISO_8859_1))
                    .readLine());
        } finally {
            server.stop();
        }
    }

    private static String getStatusLine(String host, String extraHeader) throws IOException {
        try (Socket socket = new Socket("localhost", 8182)) {
            OutputStream out = socket.getOutputStream();
            out.write(("GET /index.html HTTP/1.1\r\nHost: " + host + "\r\n"
                    + (extraHeader != null ? extraHeader + "\r\n" : "") + "\r\n")
                    .getBytes(StandardCharsets.ISO_8859_1));
            out.flush();
            return new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.ISO_8859_1))
                    .readLine();
        }
    }

    private void testIfExists() throws Exception {
        Connection conn = getConnection("jdbc:h2:mem:" + getTestName(),
                getUser(), getPassword());
        Server server = new Server();
        server.setOut(new PrintStream(new ByteArrayOutputStream()));
        // -ifExists is the default
        server.runTool("-web", "-webPort", "8182",
                "-properties", "null", "-tcp", "-tcpPort", "9101");
        try {
            String url = "http://localhost:8182";
            WebClient client;
            String result;
            client = new WebClient();
            result = client.get(url);
            client.readSessionId(result);
            result = client.get(url, "login.jsp");
            result = client.get(url, "test.do?driver=org.h2.Driver" +
                    "&url=jdbc:h2:mem:" + getTestName() +
                    "&user=" + getUser() + "&password=" +
                    getPassword() + "&name=_test_");
            assertTrue(result.indexOf("Exception") < 0);
            result = client.get(url, "test.do?driver=org.h2.Driver" +
                    "&url=jdbc:h2:mem:" + getTestName() + "Wrong" +
                    "&user=" + getUser() + "&password=" +
                    getPassword() + "&name=_test_");
            assertContains(result, "Exception");
        } finally {
            server.shutdown();
            conn.close();
        }

    }

    private void testWebApp() throws Exception {
        Server server = new Server();
        server.setOut(new PrintStream(new ByteArrayOutputStream()));
        server.runTool("-ifNotExists", "-web", "-webPort", "8182",
                "-properties", "null", "-tcp", "-tcpPort", "9101");
        try {
            String url = "http://localhost:8182";
            WebClient client;
            String result;
            client = new WebClient();
            result = client.get(url);
            client.readSessionId(result);
            client.get(url, "login.jsp");
            client.get(url, "adminSave.do");
            result = client.get(url, "index.do?language=de");
            result = client.get(url, "login.jsp");
            assertContains(result, "Einstellung");
            result = client.get(url, "index.do?language=en");
            result = client.get(url, "login.jsp");
            assertTrue(result.indexOf("Einstellung") < 0);
            result = client.get(url, "test.do?driver=abc" +
                    "&url=jdbc:abc:mem: " + getTestName() +
                    "&user=sa&password=sa&name=_test_");
            assertContains(result, "Exception");
            result = client.get(url, "test.do?driver=org.h2.Driver" +
                    "&url=jdbc:h2:mem:" + getTestName() +
                    "&user=sa&password=sa&name=_test_");
            assertTrue(result.indexOf("Exception") < 0);
            result = client.get(url, "login.do?driver=org.h2.Driver" +
                    "&url=jdbc:h2:mem:" + getTestName() +
                    "&user=sa&password=sa&name=_test_");
            result = client.get(url, "header.jsp");
            result = client.get(url, "query.do?sql=" +
                    "create table test(id int primary key, name varchar);" +
                    "insert into test values(1, 'Hello')");
            result = client.get(url, "query.do?sql=create sequence test_sequence");
            result = client.get(url, "query.do?sql=create schema test_schema");
            result = client.get(url, "query.do?sql=" +
                    "create view test_view as select * from test");
            // object names are written into the inline <script> tree, so an
            // identifier with </script> must not break out of the block
            result = client.get(url, "query.do?sql=" + StringUtils.urlEncode(
                    "create table \"</script><h2xsstest>\"(id int)"));
            result = client.get(url, "tables.do");
            assertContains(result, "h2xsstest");
            assertTrue(result.indexOf("<h2xsstest>") < 0);
            assertTrue(result.indexOf("</script><h2xsstest>") < 0);
            client.get(url, "query.do?sql=" + StringUtils.urlEncode(
                    "drop table \"</script><h2xsstest>\""));
            // tree.js writes the node text as HTML, so it must be HTML-escaped
            // and not only escaped for the JavaScript string
            result = client.get(url, "query.do?sql=" + StringUtils.urlEncode(
                    "create table \"<img src=x onload=h2xsstest()>\"(id int)"));
            result = client.get(url, "tables.do");
            assertContains(result, "'&lt;img src=x onload=h2xsstest()&gt;'");
            assertTrue(result.indexOf("'table', '\\u003cimg") < 0);
            client.get(url, "query.do?sql=" + StringUtils.urlEncode(
                    "drop table \"<img src=x onload=h2xsstest()>\""));
            result = client.get(url, "query.jsp");
            result = client.get(url, "query.do?sql=select * from test");
            assertContains(result, "Hello");
            result = client.get(url, "query.do?sql=select * from test");
            result = client.get(url, "query.do?sql=@META select * from test");
            assertContains(result, "typeName");
            result = client.get(url, "query.do?sql=delete from test");
            result = client.get(url, "query.do?sql=@LOOP 1000 " +
                    "insert into test values(?, 'Hello ' || ?/*RND*/)");
            assertContains(result, "1000 * (Prepared)");
            result = client.get(url, "query.do?sql=select * from test");
            result = client.get(url, "query.do?sql=@list select * from test");
            assertContains(result, "Row #");
            result = client.get(url, "query.do?sql=@parameter_meta " +
                    "select * from test where id = ?");
            assertContains(result, "INTEGER");
            result = client.get(url, "query.do?sql=@edit select * from test");
            assertContains(result, "editResult.do");
            result = client.get(url, "query.do?sql=" +
                    StringUtils.urlEncode("select space(100001) a, 1 b"));
            assertContains(result, "...");
            result = client.get(url, "query.do?sql=" +
                    StringUtils.urlEncode("call '<&>'"));
            assertContains(result, "&lt;&amp;&gt;");
            result = client.get(url, "query.do?sql=@HISTORY");
            result = client.get(url, "getHistory.do?id=4");
            assertContains(result, "select * from test");
            result = client.get(url, "query.do?sql=delete from test");
            // op 1 (row -1: insert, otherwise update): ok,
            // 2: delete  3: cancel,
            result = client.get(url, "editResult.do?sql=@edit " +
                    "select * from test&op=1&row=-1&r-1c1=1&r-1c2=Hello");
            assertContains(result, "1");
            assertContains(result, "Hello");
            result = client.get(url, "editResult.do?sql=@edit " +
                    "select * from test&op=1&row=1&r1c1=1&r1c2=Hallo");
            assertContains(result, "1");
            assertContains(result, "Hallo");
            result = client.get(url, "query.do?sql=select * from test");
            assertContains(result, "1");
            assertContains(result, "Hallo");
            result = client.get(url, "editResult.do?sql=@edit " +
                    "select * from test&op=2&row=1");
            result = client.get(url, "query.do?sql=select * from test");
            assertContains(result, "no rows");
            // the message of a failed edit can contain object names,
            // it must be escaped like the stack trace next to it
            result = client.get(url, "query.do?sql=" + StringUtils.urlEncode(
                    "alter table test add constraint \"<h2xsstest>\" check(id > 0)"));
            result = client.get(url, "query.do?sql=@edit select * from test");
            result = client.get(url, "editResult.do?sql=@edit " +
                    "select * from test&op=1&row=-1&r-1c1=-1&r-1c2=Hello");
            assertContains(result, "h2xsstest");
            assertTrue(result.indexOf("<h2xsstest>") < 0);
            client.get(url, "query.do?sql=" + StringUtils.urlEncode(
                    "alter table test drop constraint \"<h2xsstest>\""));

            // autoComplete
            result = client.get(url, "autoCompleteList.do?query=select 'abc");
            assertContains(StringUtils.urlDecode(result), "'");
            result = client.get(url, "autoCompleteList.do?query=select 'abc''");
            assertContains(StringUtils.urlDecode(result), "'");
            result = client.get(url, "autoCompleteList.do?query=select 'abc' ");
            assertContains(StringUtils.urlDecode(result), "||");
            result = client.get(url, "autoCompleteList.do?query=select 'abc' |");
            assertContains(StringUtils.urlDecode(result), "|");
            result = client.get(url, "autoCompleteList.do?query=select 'abc' || ");
            assertContains(StringUtils.urlDecode(result), "'");
            result = client.get(url, "autoCompleteList.do?query=call timestamp '2");
            assertContains(result, "20");
            result = client.get(url, "autoCompleteList.do?query=call time '1");
            assertContains(StringUtils.urlDecode(result), "12:00:00");
            result = client.get(url, "autoCompleteList.do?query=" +
                    "call timestamp '2001-01-01 12:00:00.");
            assertContains(result, "nanoseconds");
            result = client.get(url, "autoCompleteList.do?query=" +
                    "call timestamp '2001-01-01 12:00:00.00");
            assertContains(result, "nanoseconds");
            result = client.get(url, "autoCompleteList.do?query=" +
                    "call $$ hello world");
            assertContains(StringUtils.urlDecode(result), "$$");
            result = client.get(url, "autoCompleteList.do?query=alter index ");
            assertContains(StringUtils.urlDecode(result), "character");
            result = client.get(url, "autoCompleteList.do?query=alter index idx");
            assertContains(StringUtils.urlDecode(result), "character");
            result = client.get(url, "autoCompleteList.do?query=alter index \"IDX_");
            assertContains(StringUtils.urlDecode(result), "\"");
            result = client.get(url, "autoCompleteList.do?query=alter index \"IDX_\"\"");
            assertContains(StringUtils.urlDecode(result), "\"");
            result = client.get(url, "autoCompleteList.do?query=help ");
            assertContains(result, "anything");
            result = client.get(url, "autoCompleteList.do?query=help select");
            assertContains(result, "anything");
            result = client.get(url, "autoCompleteList.do?query=call ");
            assertContains(result, "0x");
            result = client.get(url, "autoCompleteList.do?query=call 0");
            assertContains(result, ".");
            result = client.get(url, "autoCompleteList.do?query=se");
            assertContains(result, "select");
            assertContains(result, "set");
            result = client.get(url, "tables.do");
            assertContains(result, "TEST");
            result = client.get(url, "autoCompleteList.do?query=" +
                    "select * from ");
            assertContains(result, "test");
            result = client.get(url, "autoCompleteList.do?query=" +
                    "select * from test t where t.");
            assertContains(result, "id");
            result = client.get(url, "autoCompleteList.do?query=" +
                    "select id x from test te where t");
            assertContains(result, "te");
            result = client.get(url, "autoCompleteList.do?query=" +
                    "select * from test where name = '");
            assertContains(StringUtils.urlDecode(result), "'");
            result = client.get(url, "autoCompleteList.do?query=" +
                    "select * from information_schema.columns where columns.");
            assertContains(result, "column_name");

            result = client.get(url, "query.do?sql=delete from test");

            // special commands
            result = client.get(url, "query.do?sql=@autocommit_true");
            assertContains(result, "Auto commit is now ON");
            result = client.get(url, "query.do?sql=@autocommit_false");
            assertContains(result, "Auto commit is now OFF");
            result = client.get(url, "query.do?sql=@cancel");
            assertContains(result, "There is currently no running statement");
            result = client.get(url,
                    "query.do?sql=@generated insert into test(id) values(next value for test_sequence)");
            assertContains(result, "<tr><th>ID</th></tr><tr><td>1</td></tr>");
            result = client.get(url,
                    "query.do?sql=@generated(1) insert into test(id) values(next value for test_sequence)");
            assertContains(result, "<tr><th>ID</th></tr><tr><td>2</td></tr>");
            result = client.get(url,
                    "query.do?sql=@generated(1, 1) insert into test(id) values(next value for test_sequence)");
            assertContains(result, "<tr><th>ID</th><th>ID</th></tr><tr><td>3</td><td>3</td></tr>");
            result = client.get(url,
                    "query.do?sql=@generated(id) insert into test(id) values(next value for test_sequence)");
            assertContains(result, "<tr><th>ID</th></tr><tr><td>4</td></tr>");
            result = client.get(url,
                    "query.do?sql=@generated(id, id) insert into test(id) values(next value for test_sequence)");
            assertContains(result, "<tr><th>ID</th><th>ID</th></tr><tr><td>5</td><td>5</td></tr>");
            result = client.get(url,
                    "query.do?sql=@generated() insert into test(id) values(next value for test_sequence)");
            assertContains(result, "<table class=\"resultSet\" cellspacing=\"0\" cellpadding=\"0\"><tr></tr></table>");
            result = client.get(url, "query.do?sql=@maxrows 2000");
            assertContains(result, "Max rowcount is set");
            result = client.get(url, "query.do?sql=@password_hash user password");
            assertContains(result,
                    "501cf5c163c184c26e62e76d25d441979f8f25dfd7a683484995b4a43a112fdf");
            result = client.get(url, "query.do?sql=@sleep 1");
            assertContains(result, "Ok");
            result = client.get(url, "query.do?sql=@catalogs");
            assertContains(result, "PUBLIC");
            result = client.get(url, "query.do?sql=@column_privileges null null TEST null");
            assertContains(result, "PRIVILEGE");
            result = client.get(url, "query.do?sql=@cross_references null null TEST null null TEST");
            assertContains(result, "PKTABLE_NAME");
            result = client.get(url, "query.do?sql=@exported_keys null null TEST");
            assertContains(result, "PKTABLE_NAME");
            result = client.get(url, "query.do?sql=@imported_keys null null TEST");
            assertContains(result, "PKTABLE_NAME");
            result = client.get(url, "query.do?sql=@primary_keys null null TEST");
            assertContains(result, "PK_NAME");
            result = client.get(url, "query.do?sql=@procedures null null null");
            assertContains(result, "PROCEDURE_NAME");
            result = client.get(url, "query.do?sql=@procedure_columns");
            assertContains(result, "PROCEDURE_NAME");
            result = client.get(url, "query.do?sql=@schemas");
            assertContains(result, "PUBLIC");
            result = client.get(url, "query.do?sql=@table_privileges");
            assertContains(result, "PRIVILEGE");
            result = client.get(url, "query.do?sql=@table_types");
            assertContains(result, "BASE TABLE");
            result = client.get(url, "query.do?sql=@type_info");
            assertContains(result, "CHARACTER LARGE OBJECT");
            result = client.get(url, "query.do?sql=@version_columns");
            assertContains(result, "PSEUDO_COLUMN");
            result = client.get(url, "query.do?sql=@attributes");
            assertContains(result, "ATTR_NAME");
            result = client.get(url, "query.do?sql=@super_tables");
            assertContains(result, "SUPERTABLE_NAME");
            result = client.get(url, "query.do?sql=@super_types");
            assertContains(result, "SUPERTYPE_NAME");
            result = client.get(url, "query.do?sql=@prof_start");
            assertContains(result, "Ok");
            result = client.get(url, "query.do?sql=@prof_stop");
            assertContains(result, "Top Stack Trace(s)");
            result = client.get(url, "query.do?sql=@best_row_identifier null null TEST");
            assertContains(result, "SCOPE");
            assertContains(result, "COLUMN_NAME");
            assertContains(result, "ID");
            result = client.get(url, "query.do?sql=@udts");
            assertContains(result, "CLASS_NAME");
            result = client.get(url, "query.do?sql=@udts null null null 1,2,3");
            assertContains(result, "CLASS_NAME");
            result = client.get(url, "query.do?sql=@LOOP 10 " +
                    "@STATEMENT insert into test values(?, 'Hello')");
            result = client.get(url, "query.do?sql=select * from test");
            assertContains(result, "8");
            result = client.get(url, "query.do?sql=@EDIT select * from test");
            assertContains(result, "data-edit=\"edit\"");

            result = client.get(url, "query.do?sql=@AUTOCOMMIT TRUE");
            result = client.get(url, "query.do?sql=@AUTOCOMMIT FALSE");
            result = client.get(url, "query.do?sql=@TRANSACTION_ISOLATION");
            result = client.get(url, "query.do?sql=@SET MAXROWS 1");
            result = client.get(url, "query.do?sql=select * from test order by id");
            result = client.get(url, "query.do?sql=@SET MAXROWS 1000");
            result = client.get(url, "query.do?sql=@TABLES");
            assertContains(result, "TEST");
            result = client.get(url, "query.do?sql=@COLUMNS null null TEST");
            assertContains(result, "ID");
            result = client.get(url, "query.do?sql=@INDEX_INFO null null TEST");
            assertContains(result, "PRIMARY");
            result = client.get(url, "query.do?sql=@CATALOG");
            assertContains(result, "PUBLIC");
            result = client.get(url, "query.do?sql=@MEMORY");
            assertContains(result, "Used");

            result = client.get(url, "query.do?sql=@INFO");
            assertContains(result, "getCatalog");

            result = client.get(url, "logout.do");
            result = client.get(url, "login.do?driver=org.h2.Driver&" +
                    "url=jdbc:h2:mem:" + getTestName() +
                    "&user=sa&password=sa&name=_test_");

            result = client.get(url, "logout.do");
            result = client.get(url, "settingRemove.do?name=_test_");

            client.get(url, "admin.do");
        } finally {
            server.shutdown();
        }
    }

    private void testAdminSessionsEscaped() throws Exception {
        String hash = WebServer.encodeAdminPassword("1234567890AB");
        Server server = new Server();
        server.setOut(new PrintStream(new ByteArrayOutputStream()));
        server.runTool("-ifNotExists", "-web", "-webPort", "8182",
                "-properties", "null", "-webAdminPassword", hash);
        try {
            String url = "http://localhost:8182";
            WebClient client = new WebClient();
            String result = client.get(url);
            client.readSessionId(result);
            client.get(url, "login.do?driver=org.h2.Driver" +
                    "&url=jdbc:h2:mem:<h2xssurl>" +
                    "&user=<h2xssuser>&password=sa&name=_test_");
            // the URL, user and last query of every session are shown on the admin page
            client.get(url, "query.do?sql=select '<h2xsstest>'");
            WebClient admin = new WebClient();
            result = admin.get(url);
            admin.readSessionId(result);
            admin.get(url, "adminLogin.do?password=1234567890AB");
            result = admin.get(url, "admin.do");
            assertContains(result, "h2xsstest");
            assertTrue(result.indexOf("<h2xsstest>") < 0);
            assertContains(result, "h2xssurl");
            assertTrue(result.indexOf("<h2xssurl>") < 0);
            assertContains(result, "H2XSSUSER");
            assertTrue(result.indexOf("<H2XSSUSER>") < 0);
            client.get(url, "logout.do");
        } finally {
            server.shutdown();
        }
    }

    private void testSessionValuesEscaped() throws Exception {
        String breakout = "\"><h2xsstest>";
        String hash = WebServer.encodeAdminPassword("1234567890AB");
        Server server = new Server();
        server.setOut(new PrintStream(new ByteArrayOutputStream()));
        server.runTool("-ifNotExists", "-web", "-webPort", "8182",
                "-properties", "null", "-webAdminPassword", hash);
        try {
            String url = "http://localhost:8182";
            WebClient client = new WebClient();
            String result = client.get(url);
            client.readSessionId(result);
            // the login form echoes the driver, URL and user of a failed
            // connection test back into value attributes
            result = client.get(url, "test.do?driver=" +
                    StringUtils.urlEncode("org.h2.Driver" + breakout) +
                    "&url=" + StringUtils.urlEncode("jdbc:h2:mem:" + breakout) +
                    "&user=" + StringUtils.urlEncode("sa" + breakout) + "&password=");
            assertContains(result, "h2xsstest");
            assertTrue(result.indexOf(breakout) < 0);
            // and the user of a successful one
            client.get(url, "login.do?driver=org.h2.Driver" +
                    "&url=jdbc:h2:mem:testSessionValuesEscaped&user=" +
                    StringUtils.urlEncode("sa" + breakout) + "&password=&name=_test_");
            result = client.get(url, "login.jsp");
            assertContains(result, "h2xsstest");
            assertTrue(result.indexOf(breakout) < 0);
            client.get(url, "logout.do");

            WebClient admin = new WebClient();
            result = admin.get(url);
            admin.readSessionId(result);
            admin.get(url, "adminLogin.do?password=1234567890AB");
            // the tool name is written both into the page and into an
            // inline script string
            result = admin.get(url, "tools.do?tool=" +
                    StringUtils.urlEncode("Backup" + breakout) + "&args=");
            assertContains(result, "h2xsstest");
            assertTrue(result.indexOf(breakout) < 0);
            // the external names are echoed back into a value attribute
            admin.get(url, "adminSave.do?port=8182&allowOthers=false&ssl=false" +
                    "&webExternalNames=" + StringUtils.urlEncode("example.com" + breakout));
            result = admin.get(url, "admin.do");
            assertContains(result, "h2xsstest");
            assertTrue(result.indexOf(breakout) < 0);
        } finally {
            server.shutdown();
        }
    }

    private void testContentSecurityPolicy() throws Exception {
        String hash = WebServer.encodeAdminPassword("1234567890AB");
        Server server = new Server();
        server.setOut(new PrintStream(new ByteArrayOutputStream()));
        server.runTool("-ifNotExists", "-web", "-webPort", "8182",
                "-properties", "null", "-webAdminPassword", hash);
        try {
            String url = "http://localhost:8182";
            WebClient client = new WebClient();
            String result = client.get(url);
            String nonce = checkContentSecurityPolicy(client, result);
            client.readSessionId(result);
            String[] pages = { "login.jsp",
                    "test.do?driver=abc&url=jdbc:abc:mem&user=sa&password=",
                    "login.do?driver=org.h2.Driver&url=jdbc:h2:mem:" + getTestName() +
                            "&user=sa&password=sa&name=_test_",
                    "header.jsp", "tables.do", "query.jsp", "help.jsp",
                    "query.do?sql=" + StringUtils.urlEncode("create table test(id int primary key, name varchar);"
                            + "insert into test values(1, '${nonce}')"),
                    "query.do?sql=select * from test", "query.do?sql=@edit select * from test",
                    "query.do?sql=select * from unknown", "query.do?sql=@history", "tables.do", "unknown.do",
                    "adminLogin.do", "adminLogin.do?password=1234567890AB", "admin.do", "tools.jsp",
                    "tools.do?tool=Recover&args=-help" };
            for (String page : pages) {
                result = client.get(url, page.replace(" ", "%20"));
                String newNonce = checkContentSecurityPolicy(client, result);
                assertFalse(page, nonce.equals(newNonce));
                nonce = newNonce;
            }
            // data shown in the page can't use the nonce
            result = client.get(url, "query.do?sql=select%20*%20from%20test");
            assertContains(result, "&#36;{nonce}");
            client.get(url, "table.js");
            assertNull(client.getContentSecurityPolicy());
        } finally {
            server.shutdown();
        }
    }

    /**
     * Check that the scripts of the page can run with the policy sent with the
     * page.
     *
     * @param client the client that has read the page
     * @param page the page
     * @return the nonce of the page
     */
    private String checkContentSecurityPolicy(WebClient client, String page) {
        Matcher m = Pattern.compile("script-src 'nonce-([0-9a-f]{32})'; object-src 'none'; base-uri 'none'")
                .matcher(client.getContentSecurityPolicy());
        assertTrue(m.matches());
        String nonce = m.group(1);
        m = Pattern.compile("<script[^>]*>").matcher(page);
        while (m.find()) {
            assertContains(m.group(), "nonce=\"" + nonce + "\"");
        }
        // the policy doesn't allow inline event handlers and javascript: links
        m = Pattern.compile("<[^>]*[\\s\"']on[a-z]+\\s*=\\s*[\"'][^>]*>|=\\s*[\"']javascript:").matcher(page);
        assertFalse(m.find());
        return nonce;
    }

    private void testSpecialAutoComplete() throws Exception {
        Server server = new Server();
        server.setOut(new PrintStream(new ByteArrayOutputStream()));
        server.runTool("-ifNotExists", "-web", "-webPort", "8182", "-properties", "null", "-tcp", "-tcpPort", "9101");
        try {
            String url = "http://localhost:8182";
            WebClient client;
            String result;
            client = new WebClient();
            result = client.get(url);
            client.readSessionId(result);
            client.get(url, "login.jsp");

            result = client.get(url, "login.do?driver=org.h2.Driver" +
                    "&url=jdbc:h2:mem:" + getTestName() +
                    "&user=sa&password=sa&name=_test_");
            result = client.get(url, "header.jsp");

            result = client.get(url, "query.do?sql=" +
                    "create schema test_schema;" +
                    "create schema \"quoted schema\";" +
                    "create table test_schema.test_table(id int primary key, name varchar);" +
                    "insert into test_schema.test_table values(1, 'Hello');" +
                    "create table \"quoted schema\".\"quoted tablename\"(id int primary key, name varchar);");
            result = client.get(url, "query.do?sql=create sequence test_schema.test_sequence");
            result = client.get(url, "query.do?sql=" +
                    "create view test_schema.test_view as select * from test");
            result = client.get(url, "tables.do");

            result = client.get(url, "query.jsp");

            // unquoted autoComplete
            result = client.get(url, "autoCompleteList.do?query=select * from test_schema.test");
            assertContains(StringUtils.urlDecode(result), "test_table");

            // this shall succeed, because "TEST_SCHEMA" exists
            result = client.get(url, "autoCompleteList.do?query=select * from TEST");
            assertContains(StringUtils.urlDecode(result), "test_schema");

            // this shall also succeed, because "TEST_SCHEMA" is similar
            result = client.get(url, "autoCompleteList.do?query=select * from \"TEST");
            assertContains(StringUtils.urlDecode(result), "test_schema");

            // this shall succeed, because "TEST_SCHEMA" exists
            result = client.get(url, "autoCompleteList.do?query=select * from \"TEST_SCHEMA\".test");
            assertContains(StringUtils.urlDecode(result), "test_table");

            // this shall succeed, because "TEST_SCHEMA" and "TEST_TABLE exist
            result = client.get(url, "autoCompleteList.do?query=select * from \"TEST_SCHEMA\".\"TEST");
            assertContains(StringUtils.urlDecode(result), "test_table");

            // this shall also succeed, because we want to be lenient on table names
            result = client.get(url, "autoCompleteList.do?query=select * from \"TEST_SCHEMA\".\"test");
            assertContains(StringUtils.urlDecode(result), "test_table");

            // this shall fail, because there is no "test_schema"
            result = client.get(url, "autoCompleteList.do?query=select * from \"test_schema\".test");
            assertNotContaining(StringUtils.urlDecode(result),"test_table");

            // this shall not return any suggestion since there is no "test_schema"
            result = client.get(url, "autoCompleteList.do?query=select * from \"test_schema\".");
            assertEmpty(StringUtils.urlDecode(result));

            // this shall not return anything, because there is no TEST_TABLE1
            result = client.get(url, "autoCompleteList.do?query=select * from \"TEST_SCHEMA\".\"test_table1");
            assertEmpty(StringUtils.urlDecode(result));

            // explicitly quoted schemas
            result = client.get(url, "autoCompleteList.do?query=select * from \"quoted");
            assertContains(StringUtils.urlDecode(result),"quoted schema");

            // explicitly quoted schemas, very lax
            result = client.get(url, "autoCompleteList.do?query=select * from quoted");
            assertContains(StringUtils.urlDecode(result),"quoted schema");

            // explicitly quoted tablenames
            result = client.get(url, "autoCompleteList.do?query=select * from \"quoted schema\".\"quoted");
            assertContains(StringUtils.urlDecode(result),"quoted tablename");

            // explicitly quoted tablename, but lax
            result = client.get(url, "autoCompleteList.do?query=select * from \"quoted schema\".QUOTED");
            assertContains(StringUtils.urlDecode(result),"quoted tablename");

            // this one must fail
            result = client.get(url, "autoCompleteList.do?query=select * from \"quoted schema\".QUOTED1");
            assertNotContaining(StringUtils.urlDecode(result),"quoted tablename");

            result = client.get(url, "logout.do");

        } finally {
            server.shutdown();
        }
    }

    private void testStartWebServerWithConnection() throws Exception {
        String old = System.getProperty(SysProperties.H2_BROWSER);
        try {
            System.setProperty(SysProperties.H2_BROWSER,
                    "call:" + TestWeb.class.getName() + ".openBrowser");
            Server.openBrowser("testUrl");
            assertEquals("testUrl", lastUrl);
            String oldUrl = lastUrl;
            final Connection conn = getConnection(getTestName());
            Task t = new Task() {
                @Override
                public void call() throws Exception {
                    Server.startWebServer(conn, true);
                }
            };
            t.execute();
            for (int i = 0; lastUrl == oldUrl; i++) {
                if (i > 100) {
                    throw new Exception("Browser not started");
                }
                Thread.sleep(100);
            }
            String url = lastUrl;
            WebClient client = new WebClient();
            client.readSessionId(url);
            url = client.getBaseUrl(url);
            try {
                client.get(url, "logout.do");
            } catch (ConnectException e) {
                // the server stops on logout
            }
            t.get();
            conn.close();
        } finally {
            if (old != null) {
                System.setProperty(SysProperties.H2_BROWSER, old);
            } else {
                System.clearProperty(SysProperties.H2_BROWSER);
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

    /**
     * A HTTP servlet request for testing.
     */
    static class TestHttpServletRequest implements HttpServletRequest {

        private String pathInfo;

        private String serverName = "localhost";

        void setPathInfo(String pathInfo) {
            this.pathInfo = pathInfo;
        }

        void setServerName(String serverName) {
            this.serverName = serverName;
        }

        @Override
        public Object getAttribute(String name) {
            return null;
        }

        @Override
        public Enumeration<String> getAttributeNames() {
            return new Vector<String>().elements();
        }

        @Override
        public String getCharacterEncoding() {
            return null;
        }

        @Override
        public int getContentLength() {
            return 0;
        }

        @Override
        public String getContentType() {
            return null;
        }

        @Override
        public ServletInputStream getInputStream() throws IOException {
            return null;
        }

        @Override
        public String getLocalAddr() {
            return null;
        }

        @Override
        public String getLocalName() {
            return null;
        }

        @Override
        public int getLocalPort() {
            return 0;
        }

        @Override
        public Locale getLocale() {
            return null;
        }

        @Override
        public Enumeration<Locale> getLocales() {
            return null;
        }

        @Override
        public String getParameter(String name) {
            return null;
        }

        @Override
        public Map<String, String[]> getParameterMap() {
            return null;
        }

        @Override
        public Enumeration<String> getParameterNames() {
            return new Vector<String>().elements();
        }

        @Override
        public String[] getParameterValues(String name) {
            return null;
        }

        @Override
        public String getProtocol() {
            return null;
        }

        @Override
        public BufferedReader getReader() throws IOException {
            return null;
        }

        @Override
        @Deprecated
        public String getRealPath(String path) {
            return null;
        }

        @Override
        public String getRemoteAddr() {
            return null;
        }

        @Override
        public String getRemoteHost() {
            return null;
        }

        @Override
        public int getRemotePort() {
            return 0;
        }

        @Override
        public RequestDispatcher getRequestDispatcher(String name) {
            return null;
        }

        @Override
        public String getScheme() {
            return "http";
        }

        @Override
        public String getServerName() {
            return serverName;
        }

        @Override
        public int getServerPort() {
            return 80;
        }

        @Override
        public boolean isSecure() {
            return false;
        }

        @Override
        public void removeAttribute(String name) {
            // ignore
        }

        @Override
        public void setAttribute(String name, Object value) {
            // ignore
        }

        @Override
        public void setCharacterEncoding(String encoding)
                throws UnsupportedEncodingException {
            // ignore
        }

        @Override
        public String getAuthType() {
            return null;
        }

        @Override
        public String getContextPath() {
            return null;
        }

        @Override
        public Cookie[] getCookies() {
            return null;
        }

        @Override
        public long getDateHeader(String x) {
            return 0;
        }

        @Override
        public String getHeader(String name) {
            return null;
        }

        @Override
        public Enumeration<String> getHeaderNames() {
            return null;
        }

        @Override
        public Enumeration<String> getHeaders(String name) {
            return null;
        }

        @Override
        public int getIntHeader(String name) {
            return 0;
        }

        @Override
        public String getMethod() {
            return null;
        }

        @Override
        public String getPathInfo() {
            return pathInfo;
        }

        @Override
        public String getPathTranslated() {
            return null;
        }

        @Override
        public String getQueryString() {
            return null;
        }

        @Override
        public String getRemoteUser() {
            return null;
        }

        @Override
        public String getRequestURI() {
            return null;
        }

        @Override
        public StringBuffer getRequestURL() {
            return null;
        }

        @Override
        public String getRequestedSessionId() {
            return null;
        }

        @Override
        public String getServletPath() {
            return null;
        }

        @Override
        public HttpSession getSession() {
            return null;
        }

        @Override
        public HttpSession getSession(boolean x) {
            return null;
        }

        @Override
        public Principal getUserPrincipal() {
            return null;
        }

        @Override
        public boolean isRequestedSessionIdFromCookie() {
            return false;
        }

        @Override
        public boolean isRequestedSessionIdFromURL() {
            return false;
        }

        @Override
        @Deprecated
        public boolean isRequestedSessionIdFromUrl() {
            return false;
        }

        @Override
        public boolean isRequestedSessionIdValid() {
            return false;
        }

        @Override
        public boolean isUserInRole(String x) {
            return false;
        }

        @Override
        public java.util.Collection<Part> getParts() {
            return null;
        }

        @Override
        public Part getPart(String name) {
            return null;
        }

        @Override
        public boolean authenticate(HttpServletResponse response) {
            return false;
        }

        @Override
        public void login(String username, String password) {
            // ignore
        }

        @Override
        public void logout() {
            // ignore
        }

        @Override
        public ServletContext getServletContext() {
            return null;
        }

        @Override
        public AsyncContext startAsync() {
            return null;
        }

        @Override
        public AsyncContext startAsync(
                ServletRequest servletRequest,
                ServletResponse servletResponse) {
            return null;
        }

        @Override
        public boolean isAsyncStarted() {
            return false;
        }

        @Override
        public boolean isAsyncSupported() {
            return false;
        }

        @Override
        public AsyncContext getAsyncContext() {
            return null;
        }

        @Override
        public DispatcherType getDispatcherType() {
            return null;
        }

        @Override
        public long getContentLengthLong() {
            return 0;
        }

        @Override
        public String changeSessionId() {
            return null;
        }

        @Override
        public <T extends HttpUpgradeHandler> T upgrade(Class<T> handlerClass)
                throws IOException, ServletException {
            return null;
        }

    }

    /**
     * A HTTP servlet response for testing.
     */
    static class TestHttpServletResponse implements HttpServletResponse {

        ServletOutputStream servletOutputStream;
        final HashMap<String, String> headers = new HashMap<>();

        void setServletOutputStream(ServletOutputStream servletOutputStream) {
            this.servletOutputStream = servletOutputStream;
        }

        @Override
        public void flushBuffer() throws IOException {
            // ignore
        }

        @Override
        public int getBufferSize() {
            return 0;
        }

        @Override
        public String getCharacterEncoding() {
            return null;
        }

        @Override
        public String getContentType() {
            return null;
        }

        @Override
        public Locale getLocale() {
            return null;
        }

        @Override
        public ServletOutputStream getOutputStream() throws IOException {
            return servletOutputStream;
        }

        @Override
        public PrintWriter getWriter() throws IOException {
            return null;
        }

        @Override
        public boolean isCommitted() {
            return false;
        }

        @Override
        public void reset() {
            // ignore
        }

        @Override
        public void resetBuffer() {
            // ignore
        }

        @Override
        public void setBufferSize(int arg0) {
            // ignore
        }

        @Override
        public void setCharacterEncoding(String arg0) {
            // ignore
        }

        @Override
        public void setContentLength(int arg0) {
            // ignore
        }

        @Override
        public void setContentLengthLong(long arg0) {
            // ignore
        }

        @Override
        public void setContentType(String arg0) {
            // ignore
        }

        @Override
        public void setLocale(Locale arg0) {
            // ignore
        }

        @Override
        public void addCookie(Cookie arg0) {
            // ignore
        }

        @Override
        public void addDateHeader(String arg0, long arg1) {
            // ignore
        }

        @Override
        public void addHeader(String name, String value) {
            headers.put(name, value);
        }

        @Override
        public void addIntHeader(String arg0, int arg1) {
            // ignore
        }

        @Override
        public boolean containsHeader(String arg0) {
            return false;
        }

        @Override
        public String encodeRedirectURL(String arg0) {
            return null;
        }

        @Override
        @Deprecated
        public String encodeRedirectUrl(String arg0) {
            return null;
        }

        @Override
        public String encodeURL(String arg0) {
            return null;
        }

        @Override
        @Deprecated
        public String encodeUrl(String arg0) {
            return null;
        }

        @Override
        public void sendError(int arg0) throws IOException {
            // ignore
        }

        @Override
        public void sendError(int arg0, String arg1) throws IOException {
            // ignore
        }

        @Override
        public void sendRedirect(String arg0) throws IOException {
            // ignore
        }

        @Override
        public void setDateHeader(String arg0, long arg1) {
            // ignore
        }

        @Override
        public void setHeader(String arg0, String arg1) {
            // ignore
        }

        @Override
        public void setIntHeader(String arg0, int arg1) {
            // ignore
        }

        @Override
        public void setStatus(int arg0) {
            // ignore
        }

        @Override
        @Deprecated
        public void setStatus(int arg0, String arg1) {
            // ignore
        }

        @Override
        public int getStatus() {
            return 0;
        }

        @Override
        public String getHeader(String name) {
            return headers.get(name);
        }

        @Override
        public java.util.Collection<String> getHeaders(String name) {
            return null;
        }

        @Override
        public java.util.Collection<String> getHeaderNames() {
            return null;
        }

    }

    /**
     * A servlet output stream for testing.
     */
    static class TestServletOutputStream extends ServletOutputStream {

        private final ByteArrayOutputStream buff = new ByteArrayOutputStream();

        @Override
        public void write(int b) throws IOException {
            buff.write(b);
        }

        @Override
        public String toString() {
            return buff.toString(StandardCharsets.UTF_8);
        }

        @Override
        public boolean isReady() {
            return true;
        }

        @Override
        public void setWriteListener(WriteListener writeListener) {
            // ignore
        }

    }

}
