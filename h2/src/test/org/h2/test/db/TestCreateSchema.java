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
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicReference;

import org.h2.api.ErrorCode;
import org.h2.test.TestBase;
import org.h2.test.TestDb;

/**
 * Tests the idempotency of CREATE SCHEMA IF NOT EXISTS when several sessions
 * create the same schema concurrently or in quick succession.
 */
public class TestCreateSchema extends TestDb {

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
        testConcurrentIfNotExists();
        testSequentialIfNotExists();
        testCreateWithoutIfNotExists();
        deleteDb("createSchema");
    }

    private void testConcurrentIfNotExists() throws Exception {
        deleteDb("createSchema");
        try (Connection keeper = getConnection("createSchema")) {
            int threads = 4, rounds = 60;
            for (int round = 0; round < rounds; round++) {
                String schemaName = "S_" + round;
                CyclicBarrier barrier = new CyclicBarrier(threads);
                AtomicReference<Throwable> failure = new AtomicReference<>();
                Thread[] ts = new Thread[threads];
                for (int i = 0; i < threads; i++) {
                    ts[i] = new Thread(() -> {
                        try (Connection conn = getConnection("createSchema");
                                Statement stat = conn.createStatement()) {
                            // The race detects the internal duplicate-insert
                            // error, not a lock timeout. The CI runs with a
                            // small heap, so a stalled round must not fail
                            // the race with the default lock timeout.
                            stat.execute("SET LOCK_TIMEOUT 60000");
                            barrier.await(10, java.util.concurrent.TimeUnit.SECONDS);
                            stat.execute("CREATE SCHEMA IF NOT EXISTS " + schemaName);
                        } catch (Throwable t) {
                            failure.compareAndSet(null, t);
                        }
                    });
                }
                for (Thread t : ts) {
                    t.start();
                }
                for (Thread t : ts) {
                    t.join(20_000);
                }
                Throwable t = failure.get();
                if (t != null) {
                    fail("CREATE SCHEMA IF NOT EXISTS " + schemaName + " failed: " + t.getMessage());
                }
                try (Statement stat = keeper.createStatement();
                        ResultSet rs = stat.executeQuery(
                                "SELECT COUNT(*) FROM INFORMATION_SCHEMA.SCHEMATA "
                                        + "WHERE SCHEMA_NAME = '" + schemaName + "'")) {
                    rs.next();
                    assertEquals(schemaName, 1, rs.getInt(1));
                }
            }
        }
    }

    private void testSequentialIfNotExists() throws SQLException {
        deleteDb("createSchema");
        try (Connection conn = getConnection("createSchema");
                Statement stat = conn.createStatement()) {
            stat.execute("CREATE SCHEMA IF NOT EXISTS SEQ_TEST");
            stat.execute("CREATE SCHEMA IF NOT EXISTS SEQ_TEST");
            try (Connection conn2 = getConnection("createSchema");
                    Statement stat2 = conn2.createStatement()) {
                stat2.execute("CREATE SCHEMA IF NOT EXISTS SEQ_TEST");
            }
        }
    }

    private void testCreateWithoutIfNotExists() throws SQLException {
        deleteDb("createSchema");
        try (Connection conn = getConnection("createSchema");
                Statement stat = conn.createStatement()) {
            stat.execute("CREATE SCHEMA NO_TEST");
            assertThrows(ErrorCode.SCHEMA_ALREADY_EXISTS_1, stat).execute("CREATE SCHEMA NO_TEST");
        }
    }
}
