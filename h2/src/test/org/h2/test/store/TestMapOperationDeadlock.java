/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.test.store;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

import org.h2.mvstore.MVMap;
import org.h2.mvstore.MVStore;
import org.h2.mvstore.tx.Transaction;
import org.h2.mvstore.tx.TransactionMap;
import org.h2.mvstore.tx.TransactionStore;
import org.h2.mvstore.type.MetaType;
import org.h2.mvstore.type.ObjectDataType;
import org.h2.store.fs.FileUtils;
import org.h2.test.TestBase;

/**
 * Stress test for concurrent map modifications and transactional nested undo-log
 * operations running alongside root collection for a new stored version.
 * Verifies that root collection never blocks waiting on in-flight map operations
 * (which would deadlock when a writer triggers tryCommit while holding a map root
 * lock or while another writer blocks on storeLock), and that concurrent
 * transactional commits stay live and preserve atomicity.
 */
public class TestMapOperationDeadlock extends TestBase {

    private static final int KEY_RANGE = 4_096;

    private static final int VALUE_SIZE = 8 * 1_024;

    private static final int ACCOUNTS = 100;

    private static final long COMPLETION_TIMEOUT_MILLIS = 60_000;

    /**
     * Run just this test.
     *
     * @param a ignored
     */
    public static void main(String... a) throws Exception {
        TestBase test = TestBase.createCaller().init();
        test.testFromMain();
    }

    @Override
    public void test() throws Exception {
        int rounds = getSize(3, 10);
        for (int round = 1; round <= rounds; round++) {
            testRound(round);
        }
        int txRounds = getSize(2, 5);
        for (int round = 1; round <= txRounds; round++) {
            testNestedTransactionRound(round);
        }
    }

    private void testRound(int round) throws Exception {
        String fileName = "memFS:mapOperationDeadlock" + round;
        FileUtils.delete(fileName);
        int writersCount = getSize(4, 8);
        int committersCount = 2;
        long runMillis = getSize(1_000, 3_000);
        MVStore store = new MVStore.Builder()
                .fileName(fileName)
                .autoCommitBufferSize(64)
                .open();
        ExecutorService executor = Executors.newFixedThreadPool(writersCount + committersCount, r -> {
            Thread thread = new Thread(r, "MapOperationDeadlock-" + round);
            thread.setDaemon(true);
            return thread;
        });
        try {
            MVMap<Integer, byte[]> map = store.openMap("data");
            AtomicBoolean stop = new AtomicBoolean();
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < writersCount; i++) {
                futures.add(executor.submit(() -> {
                    byte[] value = new byte[VALUE_SIZE];
                    while (!stop.get()) {
                        map.put(ThreadLocalRandom.current().nextInt(KEY_RANGE), value);
                    }
                }));
            }
            for (int i = 0; i < committersCount; i++) {
                futures.add(executor.submit(() -> {
                    while (!stop.get()) {
                        store.commit();
                    }
                }));
            }
            Thread.sleep(runMillis);
            stop.set(true);
            awaitCompletion(futures);
            executor.shutdownNow();
            store.commit();
            store.close();
        } catch (Throwable e) {
            executor.shutdownNow();
            throw e;
        }
        verify(fileName);
        FileUtils.delete(fileName);
    }

    private void testNestedTransactionRound(int round) throws Exception {
        String fileName = "memFS:nestedTxDeadlock" + round;
        FileUtils.delete(fileName);
        int writersCount = config.big ? 8 : 4;
        long runMillis = getSize(1_000, 3_000);
        MVStore store = new MVStore.Builder()
                .fileName(fileName)
                .autoCommitBufferSize(64)
                .open();
        TransactionStore txStore = new TransactionStore(store,
                new MetaType<>(null, store.backgroundExceptionHandler),
                new ObjectDataType(), 30_000);
        txStore.init();
        Transaction initTx = txStore.begin();
        TransactionMap<Integer, Long> acct = initTx.openMap("acct");
        for (int i = 1; i <= ACCOUNTS; i++) {
            acct.put(i, 0L);
        }
        initTx.commit();
        store.commit();
        ExecutorService executor = Executors.newFixedThreadPool(writersCount + 1, r -> {
            Thread thread = new Thread(r, "NestedTxDeadlock-" + round);
            thread.setDaemon(true);
            return thread;
        });
        AtomicBoolean stop = new AtomicBoolean();
        List<Future<?>> futures = new ArrayList<>();
        try {
            for (int i = 0; i < writersCount; i++) {
                futures.add(executor.submit(() -> {
                    ThreadLocalRandom random = ThreadLocalRandom.current();
                    while (!stop.get()) {
                        Transaction tx = txStore.begin();
                        try {
                            TransactionMap<Integer, Long> map = tx.openMap("acct");
                            int x = random.nextInt(1, ACCOUNTS);
                            int y = random.nextInt(x + 1, ACCOUNTS + 1);
                            map.lock(x);
                            map.lock(y);
                            map.put(x, map.get(x) - 1);
                            map.put(y, map.get(y) + 1);
                            tx.commit();
                        } catch (Throwable e) {
                            if (tx.getStatus() != Transaction.STATUS_CLOSED) {
                                tx.rollback();
                            }
                            throw e;
                        }
                    }
                }));
            }
            futures.add(executor.submit(() -> {
                while (!stop.get()) {
                    store.tryCommit();
                }
            }));
            Thread.sleep(runMillis);
            stop.set(true);
            awaitCompletion(futures);
            executor.shutdownNow();
            store.commit();
            txStore.close();
            store.close();
        } catch (Throwable e) {
            executor.shutdownNow();
            throw e;
        }
        try (MVStore reopened = new MVStore.Builder().fileName(fileName).open()) {
            TransactionStore reopenedTx = new TransactionStore(reopened);
            reopenedTx.init();
            reopenedTx.endLeftoverTransactions();
            Transaction verifyTx = reopenedTx.begin();
            TransactionMap<Integer, Long> map = verifyTx.openMap("acct");
            long sum = 0;
            for (int i = 1; i <= ACCOUNTS; i++) {
                Long bal = map.get(i);
                assertTrue(bal != null);
                sum += bal;
            }
            assertEquals(0L, sum);
            verifyTx.commit();
            reopenedTx.close();
        }
        FileUtils.delete(fileName);
    }

    private void awaitCompletion(List<Future<?>> futures)
            throws InterruptedException, ExecutionException {
        for (Future<?> future : futures) {
            try {
                future.get(COMPLETION_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
            } catch (TimeoutException e) {
                throw new IllegalStateException("Concurrent map operations appear to be "
                        + "deadlocked with a store operation in progress", e);
            }
        }
    }

    private void verify(String fileName) {
        try (MVStore store = new MVStore.Builder()
                .fileName(fileName)
                .autoCommitBufferSize(64)
                .open()) {
            MVMap<Integer, byte[]> map = store.openMap("data");
            long size = map.sizeAsLong();
            assertTrue("Unexpected map size: " + size, size > 0 && size <= KEY_RANGE);
            assertTrue(map.lastKey() != null);
        }
    }
}
