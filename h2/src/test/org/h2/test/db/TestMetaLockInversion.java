/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.test.db;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.h2.engine.SessionLocal;
import org.h2.jdbc.JdbcConnection;
import org.h2.test.TestBase;
import org.h2.test.TestDb;

/**
 * Tests that a session does not hold the monitor of the database object while
 * it waits for the metadata lock.
 *
 * While a statement that holds the metadata lock is paused inside its
 * metadata-locked window (the check of ALTER TABLE ... ADD CONSTRAINT is
 * validated against existing rows there, so the check expression can block),
 * another session issuing CREATE SCHEMA, CREATE ROLE, DROP ROLE, DROP USER,
 * DROP SCHEMA, ALTER TABLE ... ALTER COLUMN, ALTER TABLE ... ADD COLUMN, or a
 * SET command that updates a persistent setting must simply wait for the
 * metadata lock. The same applies to a session that drops an object of its
 * own local temporary table: the removal of session-local temporary objects
 * waits for the metadata lock (in the removal of the meta row). If the waiter
 * holds the database monitor during that wait (in removeDatabaseObject(), in
 * createTable() which AlterTableAlterColumn reaches without holding the
 * metadata lock, in the SET blocks of Set.update() which reach
 * addDatabaseObject(), or in the removal of session-local temporary objects),
 * the lock orders invert: the metadata lock holder needs the same monitor in
 * addSchemaObject() before it can release, and the waiter can only finish by
 * failing with the lock timeout 50200 "Timeout trying to lock table SYS".
 */
public class TestMetaLockInversion extends TestDb {

    private static final AtomicReference<CountDownLatch> ENTERED = new AtomicReference<>();

    private static final AtomicReference<CountDownLatch> RELEASE = new AtomicReference<>();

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
        return true;
    }

    @Override
    public void test() throws Exception {
        testWaitWithoutMonitor("CREATE SCHEMA S_INV AUTHORIZATION SA");
        testWaitWithoutMonitor("CREATE ROLE R_INV");
        testWaitWithoutMonitorTemp("CREATE INDEX IDX_INV_W ON T_INV_W(ID)",
                "DROP INDEX IDX_INV_W");
        testWaitWithoutMonitorTemp("ALTER TABLE T_INV_W ADD CONSTRAINT CK_INV_W CHECK(ID > 0)",
                "ALTER TABLE T_INV_W DROP CONSTRAINT CK_INV_W");
        testWaitWithoutMonitor("DROP ROLE R_INV", "CREATE ROLE R_INV");
        testWaitWithoutMonitor("DROP USER U_INV", "CREATE USER U_INV PASSWORD 'x'");
        testWaitWithoutMonitor("DROP SCHEMA S_INV2", "CREATE SCHEMA S_INV2 AUTHORIZATION SA");
        testWaitWithoutMonitor("ALTER TABLE T2 ALTER COLUMN W SET DATA TYPE VARCHAR(30)",
                "CREATE TABLE T2(W INT)", "INSERT INTO T2(W) VALUES 1");
        testWaitWithoutMonitor("ALTER TABLE T2 ADD COLUMN X INT",
                "CREATE TABLE T2(W INT)", "INSERT INTO T2(W) VALUES 1");
        testWaitWithoutMonitorSet("SET DEFAULT_LOCK_TIMEOUT 5000", "DEFAULT_LOCK_TIMEOUT");
        testWaitWithoutMonitorSet("SET WRITE_DELAY 1000", "WRITE_DELAY");
        testWaitWithoutMonitorSet("SET MAX_MEMORY_UNDO 50000", "MAX_MEMORY_UNDO");
        testWaitWithoutMonitorSet("SET CLUSTER 'A'", "CLUSTER");
        testUrlSettingOpenDuringDdl();
        deleteDb("metaLockInversion");
    }

    /**
     * This method is called as a user-defined function from the check
     * constraint of the paused statement. It signals that the metadata lock
     * is held, then blocks until the test lets the statement finish.
     *
     * @param value the value to pass through
     * @return the passed in value
     * @throws InterruptedException if interrupted
     */
    public static int gate(int value) throws InterruptedException {
        ENTERED.get().countDown();
        RELEASE.get().await(120, TimeUnit.SECONDS);
        return value;
    }

    private void testWaitWithoutMonitor(String waiterStatement, String... setup)
            throws Exception {
        deleteDb("metaLockInversion");
        ENTERED.set(new CountDownLatch(1));
        RELEASE.set(new CountDownLatch(1));
        AtomicReference<String> holderResult = new AtomicReference<>();
        AtomicReference<String> waiterResult = new AtomicReference<>();
        try (Connection keeper = getConnection("metaLockInversion")) {
            try (Statement stat = keeper.createStatement()) {
                stat.execute("CREATE TABLE T(V INT)");
                stat.execute("INSERT INTO T(V) VALUES 1");
                stat.execute("CREATE ALIAS GATE FOR 'org.h2.test.db.TestMetaLockInversion.gate'");
                for (String s : setup) {
                    stat.execute(s);
                }
            }
            Thread holder = new Thread(() -> runStatement(
                    "ALTER TABLE T ADD CONSTRAINT CK_INV CHECK(GATE(V) = V)", holderResult));
            Thread waiter = new Thread(() -> runStatement(waiterStatement, waiterResult));
            holder.start();
            assertTrue("the paused statement did not reach the metadata-locked window",
                    ENTERED.get().await(120, TimeUnit.SECONDS));
            waiter.start();
            // The metadata lock is held, so the waiter cannot complete before
            // it is released; this only confirms that it has entered its wait.
            waiter.join(5_000);
            assertTrue("the waiter statement completed while the metadata lock was still held; "
                    + "holder=" + holderResult.get() + " waiter=" + waiterResult.get(),
                    waiter.isAlive());
            RELEASE.get().countDown();
            holder.join(130_000);
            waiter.join(130_000);
            assertEquals("holder", "OK", holderResult.get());
            assertEquals("waiter", "OK", waiterResult.get());
        } finally {
            ENTERED.set(new CountDownLatch(1));
            RELEASE.set(new CountDownLatch(1));
        }
    }

    /**
     * Same choreography as {@link #testWaitWithoutMonitor(String)}, but the
     * waiter owns a local temporary object that is created before the paused
     * statement takes the metadata lock and is dropped by the waiter
     * statement, which must run on the connection that owns that object.
     *
     * @param setup the statement that creates the temporary object
     * @param waiterStatement the statement that drops it
     * @throws Exception if the test fails
     */
    private void testWaitWithoutMonitorTemp(String setup, String waiterStatement) throws Exception {
        deleteDb("metaLockInversion");
        ENTERED.set(new CountDownLatch(1));
        RELEASE.set(new CountDownLatch(1));
        AtomicReference<String> holderResult = new AtomicReference<>();
        AtomicReference<String> waiterResult = new AtomicReference<>();
        try (Connection keeper = getConnection("metaLockInversion")) {
            try (Statement stat = keeper.createStatement()) {
                stat.execute("CREATE TABLE T(V INT)");
                stat.execute("INSERT INTO T(V) VALUES 1");
                stat.execute("CREATE ALIAS GATE FOR 'org.h2.test.db.TestMetaLockInversion.gate'");
            }
            // the temporary object is created while the metadata lock is
            // still free, and the connection that owns it stays open
            try (Connection waiter = getConnection("metaLockInversion")) {
                try (Statement stat = waiter.createStatement()) {
                    // the waiter must have time to enter and stay in its wait
                    // until the test releases the paused statement
                    stat.execute("SET LOCK_TIMEOUT 60000");
                    stat.execute("CREATE LOCAL TEMPORARY TABLE T_INV_W(ID INT)");
                    stat.execute(setup);
                }
                Thread holder = new Thread(() -> runStatement(
                        "ALTER TABLE T ADD CONSTRAINT CK_INV CHECK(GATE(V) = V)", holderResult));
                Thread waiterThread = new Thread(() -> runStatementOn(waiter, waiterStatement,
                        waiterResult));
                holder.start();
                assertTrue("the paused statement did not reach the metadata-locked window",
                        ENTERED.get().await(120, TimeUnit.SECONDS));
                waiterThread.start();
                // The metadata lock is held, so the waiter cannot complete
                // before it is released; this only confirms that it has
                // entered its wait.
                waiterThread.join(5_000);
                assertTrue("the waiter statement completed while the metadata lock was still "
                        + "held; holder=" + holderResult.get() + " waiter=" + waiterResult.get(),
                        waiterThread.isAlive());
                RELEASE.get().countDown();
                holder.join(130_000);
                waiterThread.join(130_000);
                assertEquals("holder", "OK", holderResult.get());
                assertEquals("waiter", "OK", waiterResult.get());
            }
        } finally {
            ENTERED.set(new CountDownLatch(1));
            RELEASE.set(new CountDownLatch(1));
        }
    }

    /**
     * Same choreography as {@link #testWaitWithoutMonitor(String, String...)},
     * but the waiter statement updates a persistent setting. A SET of a
     * setting that does not exist yet reaches addDatabaseObject(), which waits
     * for the metadata lock before it takes the monitor of the database
     * object, so it must wait for the metadata lock before that monitor. SET
     * CLUSTER performs its update with the system session, so the metadata
     * lock is taken (and the lock timeout is raised) for the system session;
     * that variant runs in the embedded configurations only. If the
     * configuration itself carries the setting in the connection URL (the
     * Engine applies URL settings with a SET command at connection open), the
     * setting already exists and its update takes the updateMeta() path, which
     * waits for nothing, so the paused-statement check is skipped for it.
     *
     * @param waiterStatement the SET statement
     * @param settingName the name of the setting the statement updates
     * @throws Exception if the test fails
     */
    private void testWaitWithoutMonitorSet(String waiterStatement, String settingName)
            throws Exception {
        deleteDb("metaLockInversion");
        ENTERED.set(new CountDownLatch(1));
        RELEASE.set(new CountDownLatch(1));
        AtomicReference<String> holderResult = new AtomicReference<>();
        AtomicReference<String> waiterResult = new AtomicReference<>();
        try (Connection keeper = getConnection("metaLockInversion")) {
            boolean clusterVariant = waiterStatement.startsWith("SET CLUSTER");
            if (((JdbcConnection) keeper).getSession() instanceof SessionLocal) {
                if (clusterVariant) {
                    // SET CLUSTER waits for the metadata lock with the system
                    // session; give the system session the same long lock
                    // timeout as the waiter, otherwise its default timeout
                    // would expire while the paused statement is parked
                    ((SessionLocal) ((JdbcConnection) keeper).getSession()).getDatabase()
                            .getSystemSession().setLockTimeout(60_000);
                }
            } else if (clusterVariant) {
                // the system session of a server-side database cannot be
                // reached from a remote client and its lock timeout cannot
                // be raised from there, so the SET CLUSTER variant runs in
                // the embedded configurations only
                return;
            }
            // a setting that the configuration itself carries in the
            // connection URL already exists here (the Engine applies URL
            // settings with a SET command at connection open); its update
            // does not wait for the metadata lock at all
            boolean settingExists;
            try (PreparedStatement ps = keeper.prepareStatement(
                    "SELECT SETTING_VALUE FROM INFORMATION_SCHEMA.SETTINGS "
                            + "WHERE SETTING_NAME=?")) {
                ps.setString(1, settingName);
                try (ResultSet rs = ps.executeQuery()) {
                    settingExists = rs.next();
                }
            }
            try (Statement stat = keeper.createStatement()) {
                stat.execute("CREATE TABLE T(V INT)");
                stat.execute("INSERT INTO T(V) VALUES 1");
                stat.execute("CREATE ALIAS GATE FOR 'org.h2.test.db.TestMetaLockInversion.gate'");
            }
            // the waiter connection is created while the metadata lock is
            // still free
            try (Connection waiter = getConnection("metaLockInversion")) {
                try (Statement stat = waiter.createStatement()) {
                    // the waiter must have time to enter and stay in its wait
                    // until the test releases the paused statement
                    stat.execute("SET LOCK_TIMEOUT 60000");
                }
                Thread holder = new Thread(() -> runStatement(
                        "ALTER TABLE T ADD CONSTRAINT CK_INV CHECK(GATE(V) = V)", holderResult));
                Thread waiterThread = new Thread(() -> runStatementOn(waiter, waiterStatement,
                        waiterResult));
                holder.start();
                assertTrue("the paused statement did not reach the metadata-locked window",
                        ENTERED.get().await(120, TimeUnit.SECONDS));
                waiterThread.start();
                if (!settingExists) {
                    // Only a SET of a setting that does not exist yet waits
                    // for the metadata lock (it reaches addDatabaseObject());
                    // the metadata lock is held, so the waiter cannot complete
                    // before it is released; this only confirms that it has
                    // entered its wait. An update of an existing setting runs
                    // updateMeta() and must not wait at all.
                    waiterThread.join(5_000);
                    assertTrue("the waiter statement completed while the metadata lock was "
                            + "still held; holder=" + holderResult.get() + " waiter="
                            + waiterResult.get(), waiterThread.isAlive());
                }
                RELEASE.get().countDown();
                holder.join(130_000);
                waiterThread.join(130_000);
                assertEquals("holder", "OK", holderResult.get());
                assertEquals("waiter", "OK", waiterResult.get());
            }
        } finally {
            ENTERED.set(new CountDownLatch(1));
            RELEASE.set(new CountDownLatch(1));
        }
    }

    /**
     * While a statement is paused inside its metadata-locked window, a new
     * connection whose URL carries a persistent setting must still open: the
     * Engine applies such a setting with a SET command at connection open,
     * and for an existing setting that SET only updates the metadata row,
     * which does not wait for the metadata lock. (The first connection with
     * that URL creates the setting and waits for the metadata lock like any
     * DDL, which is why it is opened before the paused statement below.)
     *
     * @throws Exception if the test fails
     */
    private void testUrlSettingOpenDuringDdl() throws Exception {
        deleteDb("metaLockInversion");
        ENTERED.set(new CountDownLatch(1));
        RELEASE.set(new CountDownLatch(1));
        AtomicReference<String> holderResult = new AtomicReference<>();
        AtomicReference<String> openResult = new AtomicReference<>();
        try (Connection keeper = getConnection("metaLockInversion")) {
            try (Statement stat = keeper.createStatement()) {
                stat.execute("CREATE TABLE T(V INT)");
                stat.execute("INSERT INTO T(V) VALUES 1");
                stat.execute("CREATE ALIAS GATE FOR 'org.h2.test.db.TestMetaLockInversion.gate'");
            }
            // the URL is rebuilt the same way TestDb.getURL() builds it (its
            // metadata getURL() does not return the CIPHER option, so a
            // metadata-derived URL cannot open an encrypted database)
            String url = getURL("metaLockInversion", true) + ";TRACE_MAX_FILE_SIZE=8";
            // the first connection with this URL creates the setting
            try (Connection withSetting = DriverManager.getConnection(url, getUser(),
                    getPassword())) {
                try (Statement stat2 = withSetting.createStatement()) {
                    stat2.execute("CREATE TABLE T2(V INT)");
                    stat2.execute("DROP TABLE T2");
                }
            }
            Thread holder = new Thread(() -> runStatement(
                    "ALTER TABLE T ADD CONSTRAINT CK_INV CHECK(GATE(V) = V)", holderResult));
            holder.start();
            assertTrue("the paused statement did not reach the metadata-locked window",
                    ENTERED.get().await(120, TimeUnit.SECONDS));
            Thread opener = new Thread(() -> {
                try (Connection c = DriverManager.getConnection(url, getUser(),
                        getPassword())) {
                    openResult.set("OK");
                } catch (Throwable t) {
                    openResult.set(t.toString());
                }
            });
            opener.start();
            opener.join(10_000);
            assertTrue("the connection with a URL setting did not open while the metadata "
                    + "lock was held: " + openResult.get(),
                    opener.isAlive() || "OK".equals(openResult.get()));
            RELEASE.get().countDown();
            holder.join(130_000);
            opener.join(130_000);
            assertEquals("holder", "OK", holderResult.get());
            assertEquals("open", "OK", openResult.get());
        } finally {
            ENTERED.set(new CountDownLatch(1));
            RELEASE.set(new CountDownLatch(1));
        }
    }

    private void runStatement(String statement,
            AtomicReference<String> result) {
        try (Connection conn = getConnection("metaLockInversion");
                Statement stat = conn.createStatement()) {
            // the waiter must have time to enter and stay in its wait until
            // the test releases the paused statement
            stat.execute("SET LOCK_TIMEOUT 60000");
            stat.execute(statement);
            result.set("OK");
        } catch (Throwable t) {
            result.set(t.toString());
        }
    }

    private void runStatementOn(Connection conn, String statement,
            AtomicReference<String> result) {
        try (Statement stat = conn.createStatement()) {
            stat.execute(statement);
            result.set("OK");
        } catch (Throwable t) {
            result.set(t.toString());
        }
    }
}
