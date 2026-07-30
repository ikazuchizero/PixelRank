package com.codezhangborui.pixelRank.database;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DatabaseLifecycleTest {
    private static final Logger LOGGER = Logger.getLogger(DatabaseLifecycleTest.class.getName());

    @TempDir
    Path temporaryDirectory;

    @AfterEach
    void tearDown() {
        Database.setLifecycleTestHooksForTest(null);
        Database.shutdown();
        clearRanks();
    }

    @Test
    void staleLoadCannotPublishIntoTheReinitializedLifecycle() throws Exception {
        Database.initForTest(databaseUrl("stale-load-old.db"), LOGGER);

        CountDownLatch oldCompletion = Database.shutdownCompletionForTest();
        CountDownLatch oldLoadAtPublish = new CountDownLatch(1);
        CountDownLatch releaseOldLoad = new CountDownLatch(1);
        CountDownLatch newLoadAtPublish = new CountDownLatch(1);
        AtomicReference<CountDownLatch> oldLoadCompletion = new AtomicReference<>();
        AtomicReference<CountDownLatch> newCompletion = new AtomicReference<>();
        AtomicReference<Boolean> oldLoadResult = new AtomicReference<>();
        ConcurrentLinkedQueue<Throwable> failures = new ConcurrentLinkedQueue<>();

        Database.setLifecycleTestHooksForTest(new Database.LifecycleTestHooks() {
            @Override
            public void beforeLoadPublish(CountDownLatch completion) {
                if (completion == oldCompletion) {
                    oldLoadCompletion.set(completion);
                    oldLoadAtPublish.countDown();
                    awaitGate(releaseOldLoad);
                } else if (completion == newCompletion.get()) {
                    newLoadAtPublish.countDown();
                }
            }
        });

        try {
            Thread oldLoad = start("old-generation-load", failures,
                () -> oldLoadResult.set(Database.load()));
            await(oldLoadAtPublish, "the old generation load reaching publication");
            assertSame(oldCompletion, oldLoadCompletion.get());

            Database.shutdown();
            assertEquals(0L, oldCompletion.getCount());

            Database.initForTest(databaseUrl("stale-load-new.db"), LOGGER);
            CountDownLatch currentCompletion = Database.shutdownCompletionForTest();
            newCompletion.set(currentCompletion);
            assertNotSame(oldCompletion, currentCompletion);
            assertEquals(1L, currentCompletion.getCount());

            assertTrue(Database.load());
            await(newLoadAtPublish, "the new generation load reaching publication");
            Database.mining_rank.put("new-generation", 7L);
            assertTrue(Database.save());

            releaseOldLoad.countDown();
            awaitThread(oldLoad, "the stale old-generation load");
            assertNoFailures(failures);

            assertEquals(Boolean.FALSE, oldLoadResult.get());
            assertEquals(Map.of("new-generation", 7L), Database.mining_rank);
            assertTrue(Database.placing_rank.isEmpty());
            assertTrue(Database.online_time_rank.isEmpty());
            assertTrue(Database.death_rank.isEmpty());
            assertTrue(Database.save(), "the stale load must not disable new-generation saves");
            assertEquals(1L, currentCompletion.getCount(),
                "the stale load must not complete the new lifecycle");
        } finally {
            releaseOldLoad.countDown();
            Database.setLifecycleTestHooksForTest(null);
        }
    }

    @Test
    void capturedOldGenerationWaiterDoesNotWaitForReinitializedLifecycle() throws Exception {
        initializeAndLoad("generation-one.db");

        CountDownLatch oldCompletion = Database.shutdownCompletionForTest();
        CountDownLatch ownerAtFinalSave = new CountDownLatch(1);
        CountDownLatch releaseOwnerFinalSave = new CountDownLatch(1);
        CountDownLatch waiterCaptured = new CountDownLatch(1);
        CountDownLatch waiterReleased = new CountDownLatch(1);
        CountDownLatch releaseWaiterCapture = new CountDownLatch(1);
        AtomicReference<CountDownLatch> capturedCompletion = new AtomicReference<>();
        AtomicReference<CountDownLatch> releasedCompletion = new AtomicReference<>();
        AtomicInteger finalSaveCount = new AtomicInteger();
        ConcurrentLinkedQueue<Throwable> failures = new ConcurrentLinkedQueue<>();

        Database.setLifecycleTestHooksForTest(new Database.LifecycleTestHooks() {
            @Override
            public void onShutdownWaiterCaptured(CountDownLatch completion) {
                capturedCompletion.set(completion);
                waiterCaptured.countDown();
                awaitGate(releaseWaiterCapture);
            }

            @Override
            public void onShutdownWaiterReleased(CountDownLatch completion) {
                releasedCompletion.set(completion);
                waiterReleased.countDown();
            }

            @Override
            public void beforeFinalSave() {
                finalSaveCount.incrementAndGet();
                ownerAtFinalSave.countDown();
                awaitGate(releaseOwnerFinalSave);
            }
        });

        try {
            Thread owner = start("shutdown-owner", failures, Database::shutdown);
            await(ownerAtFinalSave, "the first shutdown reaching its final save");

            Thread waiter = start("shutdown-waiter", failures, Database::shutdown);
            await(waiterCaptured, "the second shutdown capturing the old lifecycle latch");
            assertSame(oldCompletion, capturedCompletion.get());

            releaseOwnerFinalSave.countDown();
            awaitThread(owner, "the first shutdown");
            assertEquals(0L, oldCompletion.getCount());

            Database.initForTest(databaseUrl("generation-two.db"), LOGGER);
            CountDownLatch newCompletion = Database.shutdownCompletionForTest();
            assertNotSame(oldCompletion, newCompletion);
            assertEquals(1L, newCompletion.getCount());

            releaseWaiterCapture.countDown();
            await(waiterReleased, "the old-generation waiter being released by its captured latch");
            awaitThread(waiter, "the old-generation waiter");
            assertNoFailures(failures);

            assertSame(oldCompletion, releasedCompletion.get());
            assertEquals(1, finalSaveCount.get());
            assertEquals(1L, newCompletion.getCount(),
                "an old-generation waiter must not complete the new lifecycle");

            Database.setLifecycleTestHooksForTest(null);
            assertTrue(Database.load());
            assertTrue(Database.save());
            Database.shutdown();
            assertEquals(0L, newCompletion.getCount());
        } finally {
            releaseOwnerFinalSave.countDown();
            releaseWaiterCapture.countDown();
            Database.setLifecycleTestHooksForTest(null);
        }
    }

    @Test
    void concurrentShutdownsDrainOnceAndRestoreInterruptedWaiter() throws Exception {
        initializeAndLoad("concurrent-shutdown.db");
        Database.mining_rank.put("player", 1L);

        CountDownLatch normalSaveStarted = new CountDownLatch(1);
        CountDownLatch releaseNormalSave = new CountDownLatch(1);
        CountDownLatch ownerStarted = new CountDownLatch(1);
        CountDownLatch waitersCaptured = new CountDownLatch(2);
        CountDownLatch finalSaveStarted = new CountDownLatch(1);
        CountDownLatch releaseFinalSave = new CountDownLatch(1);
        AtomicInteger normalSaveCount = new AtomicInteger();
        AtomicInteger finalSaveCount = new AtomicInteger();
        AtomicBoolean normalSaveReleased = new AtomicBoolean();
        AtomicBoolean finalSaveSawReleasedNormalSave = new AtomicBoolean();
        AtomicReference<Thread> waiterToInterrupt = new AtomicReference<>();
        Map<Thread, Boolean> returnedInterruptStates = new ConcurrentHashMap<>();
        ConcurrentLinkedQueue<Throwable> failures = new ConcurrentLinkedQueue<>();

        Database.setLifecycleTestHooksForTest(new Database.LifecycleTestHooks() {
            @Override
            public void onShutdownOwnerStarted(CountDownLatch completion) {
                ownerStarted.countDown();
            }

            @Override
            public void onShutdownWaiterCaptured(CountDownLatch completion) {
                waiterToInterrupt.compareAndSet(null, Thread.currentThread());
                waitersCaptured.countDown();
            }

            @Override
            public void beforeNormalSave() {
                normalSaveCount.incrementAndGet();
                normalSaveStarted.countDown();
                awaitGate(releaseNormalSave);
            }

            @Override
            public void beforeFinalSave() {
                finalSaveCount.incrementAndGet();
                finalSaveSawReleasedNormalSave.set(normalSaveReleased.get());
                finalSaveStarted.countDown();
                awaitGate(releaseFinalSave);
            }
        });

        try {
            assertTrue(Database.save());
            await(normalSaveStarted, "the accepted normal save");

            Thread owner = start("shutdown-owner", failures,
                () -> recordInterruptState(returnedInterruptStates));
            await(ownerStarted, "the shutdown owner");

            Thread waiterOne = start("shutdown-waiter-one", failures,
                () -> recordInterruptState(returnedInterruptStates));
            Thread waiterTwo = start("shutdown-waiter-two", failures,
                () -> recordInterruptState(returnedInterruptStates));
            await(waitersCaptured, "both concurrent shutdown waiters");

            Thread interruptedWaiter = waiterToInterrupt.get();
            assertNotNull(interruptedWaiter);
            interruptedWaiter.interrupt();

            normalSaveReleased.set(true);
            releaseNormalSave.countDown();
            await(finalSaveStarted, "the one final synchronous save");

            releaseFinalSave.countDown();
            awaitThread(owner, "the shutdown owner");
            awaitThread(waiterOne, "the first shutdown waiter");
            awaitThread(waiterTwo, "the second shutdown waiter");
            assertNoFailures(failures);

            assertEquals(1, normalSaveCount.get());
            assertEquals(1, finalSaveCount.get());
            assertTrue(finalSaveSawReleasedNormalSave.get(),
                "the final save must not begin while the accepted normal save is held");
            assertEquals(3, returnedInterruptStates.size());
            assertTrue(Boolean.TRUE.equals(returnedInterruptStates.get(interruptedWaiter)),
                "a waiter interrupted while waiting must restore its interrupt status before returning");
        } finally {
            releaseNormalSave.countDown();
            releaseFinalSave.countDown();
            Database.setLifecycleTestHooksForTest(null);
        }
    }

    @Test
    void initializationRequiresCompletedLifecycleAndCreatesIndependentSaveWorker() throws Exception {
        initializeAndLoad("reinitialization-one.db");

        CountDownLatch oldCompletion = Database.shutdownCompletionForTest();
        CountDownLatch oldWorkerObserved = new CountDownLatch(1);
        CountDownLatch newWorkerObserved = new CountDownLatch(1);
        CountDownLatch oldFinalSaveStarted = new CountDownLatch(1);
        CountDownLatch releaseOldFinalSave = new CountDownLatch(1);
        AtomicInteger normalSaveRuns = new AtomicInteger();
        AtomicInteger finalSaveRuns = new AtomicInteger();
        AtomicReference<Thread> oldWorker = new AtomicReference<>();
        AtomicReference<Thread> newWorker = new AtomicReference<>();
        ConcurrentLinkedQueue<Throwable> failures = new ConcurrentLinkedQueue<>();

        Database.setLifecycleTestHooksForTest(new Database.LifecycleTestHooks() {
            @Override
            public void beforeNormalSave() {
                if (normalSaveRuns.incrementAndGet() == 1) {
                    oldWorker.set(Thread.currentThread());
                    oldWorkerObserved.countDown();
                } else {
                    newWorker.set(Thread.currentThread());
                    newWorkerObserved.countDown();
                }
            }

            @Override
            public void beforeFinalSave() {
                if (finalSaveRuns.incrementAndGet() == 1) {
                    oldFinalSaveStarted.countDown();
                    awaitGate(releaseOldFinalSave);
                }
            }
        });

        try {
            Database.mining_rank.put("old-generation", 1L);
            assertTrue(Database.save());
            await(oldWorkerObserved, "the old generation save worker");

            Thread owner = start("shutdown-owner", failures, Database::shutdown);
            await(oldFinalSaveStarted, "the old generation final save");

            assertThrows(IllegalStateException.class,
                () -> Database.initForTest(databaseUrl("reinitialization-two.db"), LOGGER));

            releaseOldFinalSave.countDown();
            awaitThread(owner, "the completed old lifecycle");
            assertNoFailures(failures);
            assertEquals(0L, oldCompletion.getCount());

            Database.initForTest(databaseUrl("reinitialization-two.db"), LOGGER);
            CountDownLatch newCompletion = Database.shutdownCompletionForTest();
            assertNotSame(oldCompletion, newCompletion);
            assertEquals(1L, newCompletion.getCount());

            assertTrue(Database.load());
            Database.mining_rank.put("new-generation", 2L);
            assertTrue(Database.save());
            await(newWorkerObserved, "the new generation save worker");

            assertNotNull(oldWorker.get());
            assertNotNull(newWorker.get());
            assertNotSame(oldWorker.get(), newWorker.get(),
                "a reinitialized lifecycle must not reuse the old save worker");

            Database.setLifecycleTestHooksForTest(null);
            Database.shutdown();
            assertEquals(0L, newCompletion.getCount());
        } finally {
            releaseOldFinalSave.countDown();
            Database.setLifecycleTestHooksForTest(null);
        }
    }

    private void initializeAndLoad(String fileName) {
        Database.initForTest(databaseUrl(fileName), LOGGER);
        assertTrue(Database.load());
    }

    private String databaseUrl(String fileName) {
        return "jdbc:sqlite:" + temporaryDirectory.resolve(fileName).toAbsolutePath();
    }

    private static void recordInterruptState(Map<Thread, Boolean> returnedInterruptStates) {
        Database.shutdown();
        returnedInterruptStates.put(Thread.currentThread(), Thread.currentThread().isInterrupted());
    }

    private static Thread start(String name, ConcurrentLinkedQueue<Throwable> failures, Runnable task) {
        Thread thread = new Thread(() -> {
            try {
                task.run();
            } catch (Throwable throwable) {
                failures.add(throwable);
            }
        }, name);
        thread.setDaemon(true);
        thread.start();
        return thread;
    }

    private static void await(CountDownLatch latch, String description) throws InterruptedException {
        assertTrue(latch.await(5, TimeUnit.SECONDS), "Timed out waiting for " + description);
    }

    private static void awaitThread(Thread thread, String description) throws InterruptedException {
        thread.join(5_000L);
        assertFalse(thread.isAlive(), "Timed out waiting for " + description);
    }

    private static void awaitGate(CountDownLatch gate) {
        boolean interrupted = false;
        while (true) {
            try {
                gate.await();
                break;
            } catch (InterruptedException e) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private static void assertNoFailures(ConcurrentLinkedQueue<Throwable> failures) {
        assertTrue(failures.isEmpty(), () -> "Unexpected shutdown failure: " + failures);
    }

    private static void clearRanks() {
        Database.mining_rank.clear();
        Database.placing_rank.clear();
        Database.online_time_rank.clear();
        Database.death_rank.clear();
    }
}
