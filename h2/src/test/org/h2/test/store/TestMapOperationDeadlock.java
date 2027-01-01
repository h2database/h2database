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
import org.h2.store.fs.FileUtils;
import org.h2.test.TestBase;

/**
 * Stress test for co-existence of the registered concurrent map operations and
 * the collection of the set of root references for a new stored version.
 * A registered map operation must never block on storeLock, otherwise a store
 * operation in progress, which holds the lock and waits for registered map
 * operations to complete, may deadlock with it. Several writers, creating
 * unsaved memory at a high rate, and additional committing threads are used
 * to bring the store into the state, where a registered map operation seeks
 * storeLock, and to verify that the store stays live under such conditions.
 */
public class TestMapOperationDeadlock extends TestBase {

    private static final int KEY_RANGE = 4_096;

    private static final int VALUE_SIZE = 8 * 1_024;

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

    private void awaitCompletion(List<Future<?>> futures)
            throws InterruptedException, ExecutionException {
        for (Future<?> future : futures) {
            try {
                future.get(COMPLETION_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
            } catch (TimeoutException e) {
                throw new IllegalStateException("Registered map operations appear to be "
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
