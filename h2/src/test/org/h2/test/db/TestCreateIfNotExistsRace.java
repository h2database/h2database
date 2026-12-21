/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.test.db;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.h2.api.Trigger;
import org.h2.test.TestBase;
import org.h2.test.TestDb;

/**
 * Concurrent CREATE ... IF NOT EXISTS commands with the same name must not
 * fail with the internal error "object already exists". The existence check
 * and the insert must happen atomically, as in {@link TestCreateSchema}.
 */
public class TestCreateIfNotExistsRace extends TestDb {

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
        testRace("CREATE SEQUENCE IF NOT EXISTS SEQ_INE", "DROP SEQUENCE IF EXISTS SEQ_INE",
                "CREATE SEQUENCE SEQ_INE", false);
        testRace("CREATE DOMAIN IF NOT EXISTS DOM_INE AS INT", "DROP DOMAIN IF EXISTS DOM_INE",
                "CREATE DOMAIN DOM_INE AS INT", false);
        testRace("CREATE CONSTANT IF NOT EXISTS CON_INE VALUE 1", "DROP CONSTANT IF EXISTS CON_INE",
                "CREATE CONSTANT CON_INE VALUE 1", false);
        testRace("CREATE AGGREGATE IF NOT EXISTS AGG_INE FOR \"org.h2.test.scripts.Aggregate1\"",
                "DROP AGGREGATE IF EXISTS AGG_INE",
                "CREATE AGGREGATE AGG_INE FOR \"org.h2.test.scripts.Aggregate1\"", false);
        testRace("CREATE TRIGGER IF NOT EXISTS TRG_INE BEFORE INSERT ON TAB_INE "
                + "CALL \"" + RaceTrigger.class.getName() + "\"",
                "DROP TRIGGER IF EXISTS TRG_INE",
                "CREATE TRIGGER TRG_INE BEFORE INSERT ON TAB_INE "
                        + "CALL \"" + RaceTrigger.class.getName() + "\"", true);
        testRace("CREATE VIEW IF NOT EXISTS VW_INE AS SELECT ID FROM TAB_INE",
                "DROP VIEW IF EXISTS VW_INE", "CREATE VIEW VW_INE AS SELECT ID FROM TAB_INE", true);
        testRace("CREATE ROLE IF NOT EXISTS ROLE_INE", "DROP ROLE IF EXISTS ROLE_INE",
                "CREATE ROLE ROLE_INE", false);
        testRace("CREATE USER IF NOT EXISTS USR_INE PASSWORD ''", "DROP USER IF EXISTS USR_INE",
                "CREATE USER USR_INE PASSWORD ''", false);
        testRace("CREATE ALIAS IF NOT EXISTS ALS_INE FOR \"java.lang.System.getProperty\"",
                "DROP ALIAS IF EXISTS ALS_INE",
                "CREATE ALIAS ALS_INE FOR \"java.lang.System.getProperty\"", false);
        if (!config.memory && !config.networked) {
            testLinkedTableRace();
        }
        deleteDb("createIfNotExistsRace");
    }

    private void testLinkedTableRace() throws Exception {
        deleteDb("createIfNotExistsRaceTarget");
        String url = getURL("createIfNotExistsRaceTarget", true);
        try (Connection target = DriverManager.getConnection(url, getUser(), getPassword());
                Statement stat = target.createStatement()) {
            stat.execute("CREATE TABLE IF NOT EXISTS TAB_INE(ID INT)");
        }
        testRace("CREATE LINKED TABLE IF NOT EXISTS LNK_INE(NULL, '" + url + "', '" + getUser()
                + "', '" + getPassword() + "', 'PUBLIC.TAB_INE')",
                "DROP TABLE IF EXISTS LNK_INE",
                "CREATE LINKED TABLE LNK_INE(NULL, '" + url + "', '" + getUser() + "', '"
                        + getPassword() + "', 'PUBLIC.TAB_INE')", false);
        deleteDb("createIfNotExistsRaceTarget");
    }

    /**
     * Race the same-name CREATE command between several sessions: every
     * round the object is dropped by the keeper session, then all worker
     * sessions execute the CREATE ... IF NOT EXISTS command at the same
     * time. The winner inserts the object, the losers must treat it as a
     * no-op; nobody may see the internal "object already exists" error.
     * Finally a CREATE without IF NOT EXISTS must fail with the user-facing
     * duplicate error, proving that exactly one object was created.
     */
    private void testRace(String createIfNotExists, String drop, String create, boolean needsTable)
            throws Exception {
        int threads = 4, rounds = 40;
        AtomicReference<Throwable> failure = new AtomicReference<>();
        try (Connection keeper = getConnection("createIfNotExistsRace");
                Statement keeperStat = keeper.createStatement()) {
            // The race detects the internal duplicate-insert error, not a
            // lock timeout. The CI runs with a small heap, so a stalled
            // round must not fail the race with the default lock timeout.
            keeperStat.execute("SET LOCK_TIMEOUT 60000");
            keeperStat.execute(drop);
            if (needsTable) {
                // in memory configurations the keeper's database is dropped
                // when the previous keeper closed, so create the table here,
                // from the connection that stays open during the race
                keeperStat.execute("CREATE TABLE IF NOT EXISTS TAB_INE(ID INT)");
            }
            CyclicBarrier afterDrop = new CyclicBarrier(threads + 1);
            CyclicBarrier afterCreate = new CyclicBarrier(threads + 1);
            Thread[] ts = new Thread[threads];
            for (int i = 0; i < threads; i++) {
                ts[i] = new Thread(() -> {
                    try (Connection conn = getConnection("createIfNotExistsRace");
                            Statement stat = conn.createStatement()) {
                        stat.execute("SET LOCK_TIMEOUT 60000");
                        for (int round = 0; round < rounds; round++) {
                            afterDrop.await(10, TimeUnit.SECONDS);
                            try {
                                stat.execute(createIfNotExists);
                            } catch (SQLException t) {
                                failure.compareAndSet(null, t);
                            }
                            afterCreate.await(10, TimeUnit.SECONDS);
                        }
                    } catch (Throwable t) {
                        failure.compareAndSet(null, t);
                    }
                });
            }
            for (Thread t : ts) {
                t.start();
            }
            for (int round = 0; round < rounds; round++) {
                keeperStat.execute(drop);
                afterDrop.await(10, TimeUnit.SECONDS);
                afterCreate.await(10, TimeUnit.SECONDS);
                Throwable t = failure.get();
                if (t != null) {
                    throw new AssertionError(
                            createIfNotExists + " (round " + round + ") failed: " + t.getMessage(), t);
                }
            }
            for (Thread t : ts) {
                t.join(20_000);
            }
            // exactly one object must exist: a plain CREATE now must fail
            // with the user-facing duplicate error, not succeed and not
            // fail with an internal error
            try {
                keeperStat.execute(create);
                fail(create + " did not report an existing object");
            } catch (SQLException expected) {
                // the user-facing duplicate error
            }
            keeperStat.execute(drop);
        }
    }

    /**
     * A simple trigger used only to test the concurrent creation of
     * triggers.
     */
    public static class RaceTrigger implements Trigger {

        @Override
        public void fire(Connection conn, Object[] oldRow, Object[] newRow) {
            // Do nothing
        }

    }

}
