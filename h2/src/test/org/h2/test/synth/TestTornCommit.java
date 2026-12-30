/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.test.synth;

import java.io.InputStream;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.concurrent.ThreadLocalRandom;
import org.h2.test.TestDb;
import org.h2.test.utils.SelfDestructor;

/**
 * Recovery test for the atomicity of small committed transactions. A subprocess performs
 * many transfers between accounts, two updates per transaction, and terminates itself
 * abruptly at a random moment. Each reopened database must hold either all the effects of
 * every committed transaction, or none of them, so the sum of the balances must be 0 in
 * every committed state.
 */
public class TestTornCommit extends TestDb {

    private static final int ACCOUNTS = 50;

    @Override
    public boolean isEnabled() {
        if (config.networked) {
            return false;
        }
        if (getBaseDir().indexOf(':') > 0) {
            return false;
        }
        return true;
    }

    @Override
    public void test() throws Exception {
        int rounds = getSize(10, 30);
        for (int i = 1; i <= rounds; i++) {
            deleteDb("tornCommit" + i);
            String url = getURL("tornCommit" + i, true);
            String[] procDef = { getJVM(), SelfDestructor.getPropertyString(120),
                    "-cp", getClassPath(), "-ea",
                    getClass().getName(), "-url", url,
                    "-writers", Integer.toString(getSize(4, 8)) };
            Process p = new ProcessBuilder().redirectErrorStream(true).command(procDef).start();
            InputStream in = p.getInputStream();
            OutputCatcher catcher = new OutputCatcher(in);
            catcher.start();
            while (true) {
                String s = catcher.readLine(60 * 1000);
                if (s == null) {
                    fail("No reply from process");
                } else if (s.startsWith("#Fail")) {
                    fail("Failed: " + s);
                } else if (s.startsWith("#Running")) {
                    break;
                }
            }
            int exit = p.waitFor();
            if (exit == 3) {
                fail("A transfer thread of the subprocess has failed");
            }
            try (Connection conn = DriverManager.getConnection(url);
                    Statement stat = conn.createStatement()) {
                ResultSet rs = stat.executeQuery("SELECT SUM(BAL) FROM ACCOUNT");
                rs.next();
                long sum = rs.getLong(1);
                if (sum != 0) {
                    fail("Reopened database holds a half applied transaction, sum=" + sum);
                }
            } finally {
                deleteDb("tornCommit" + i);
            }
        }
    }

    /**
     * This method is called when the test is executed as a subprocess.
     *
     * @param args the command line parameters (-url, -writers)
     */
    public static void main(String... args) {
        SelfDestructor.startCountdown(120);
        String url = "jdbc:h2:mem:test";
        int writers = 8;
        for (int i = 0; i < args.length; i++) {
            if ("-url".equals(args[i])) {
                url = args[++i];
            } else if ("-writers".equals(args[i])) {
                writers = Integer.parseInt(args[++i]);
            }
        }
        try (Connection conn = DriverManager.getConnection(url);
                Statement stat = conn.createStatement()) {
            stat.execute("CREATE TABLE ACCOUNT(ID INT PRIMARY KEY, BAL BIGINT)");
            stat.execute("INSERT INTO ACCOUNT SELECT X, 0 FROM SYSTEM_RANGE(1, " + ACCOUNTS + ")");
            stat.execute("CHECKPOINT SYNC");
            final String connectionUrl = url;
            for (int i = 0; i < writers; i++) {
                new Thread(() -> transfer(connectionUrl)).start();
            }
            System.out.println("#Running");
            Thread.sleep(ThreadLocalRandom.current().nextInt(200, 800));
            Runtime.getRuntime().halt(137);
        } catch (Throwable e) {
            e.printStackTrace();
            Runtime.getRuntime().halt(3);
        }
    }

    private static void transfer(String url) {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        try (Connection conn = DriverManager.getConnection(url);
                Statement stat = conn.createStatement()) {
            stat.execute("SET LOCK_TIMEOUT 60000");
            conn.setAutoCommit(false);
            while (true) {
                int x = random.nextInt(1, ACCOUNTS), y = random.nextInt(x + 1, ACCOUNTS + 1);
                stat.execute("UPDATE ACCOUNT SET BAL = BAL - 1 WHERE ID = " + x);
                stat.execute("UPDATE ACCOUNT SET BAL = BAL + 1 WHERE ID = " + y);
                conn.commit();
            }
        } catch (Throwable e) {
            e.printStackTrace();
            Runtime.getRuntime().halt(3);
        }
    }

}
