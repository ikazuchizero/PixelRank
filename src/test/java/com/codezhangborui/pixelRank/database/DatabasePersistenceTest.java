package com.codezhangborui.pixelRank.database;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DatabasePersistenceTest {
    private static final Logger LOGGER = Logger.getLogger(DatabasePersistenceTest.class.getName());

    @TempDir
    Path tempDir;

    @AfterEach
    void shutDownDatabase() {
        Database.setLifecycleTestHooksForTest(null);
        Database.shutdown();
    }

    @Test
    void saveIsRejectedAfterLoadFailure() throws SQLException {
        String databaseUrl = databaseUrl("load-failure.db");
        try (Connection connection = DriverManager.getConnection(databaseUrl);
             Statement statement = connection.createStatement()) {
            statement.execute("CREATE TABLE mining_rank (broken INTEGER)");
            statement.execute("INSERT INTO mining_rank (broken) VALUES (1)");
        }

        Database.initForTest(databaseUrl, LOGGER);

        assertFalse(Database.load());
        assertFalse(Database.save());
    }

    @Test
    void acceptedSnapshotIsPersistedBeforeShutdownWritesLatestSnapshot() throws Exception {
        String databaseUrl = initializeDatabase("snapshot-order.db");
        CountDownLatch normalSaveEntered = new CountDownLatch(1);
        CountDownLatch releaseNormalSave = new CountDownLatch(1);
        CountDownLatch shutdownOwnerStarted = new CountDownLatch(1);
        AtomicReference<Map<String, Long>> persistedBeforeFinalSave = new AtomicReference<>();
        AtomicReference<Throwable> shutdownFailure = new AtomicReference<>();

        Database.setLifecycleTestHooksForTest(new Database.LifecycleTestHooks() {
            @Override
            public void beforeNormalSave() {
                normalSaveEntered.countDown();
                awaitUninterruptibly(releaseNormalSave);
            }

            @Override
            public void onShutdownOwnerStarted(CountDownLatch completion) {
                shutdownOwnerStarted.countDown();
            }

            @Override
            public void beforeFinalSave() {
                try {
                    persistedBeforeFinalSave.set(readTable(databaseUrl, "mining_rank"));
                } catch (SQLException e) {
                    throw new AssertionError(e);
                }
            }
        });

        Thread shutdownThread = null;
        try {
            Database.mining_rank.put("accepted", 1L);
            assertTrue(Database.save());
            assertTrue(normalSaveEntered.await(5, TimeUnit.SECONDS));

            Database.mining_rank.clear();
            Database.mining_rank.put("latest", 2L);

            shutdownThread = new Thread(() -> {
                try {
                    Database.shutdown();
                } catch (Throwable e) {
                    shutdownFailure.set(e);
                }
            }, "database-shutdown-test");
            shutdownThread.start();

            assertTrue(shutdownOwnerStarted.await(5, TimeUnit.SECONDS));
            assertFalse(Database.save());

            releaseNormalSave.countDown();
            shutdownThread.join(TimeUnit.SECONDS.toMillis(5));

            assertFalse(shutdownThread.isAlive(), "shutdown did not finish");
            assertNull(shutdownFailure.get(), () -> "shutdown failed: " + shutdownFailure.get());
            assertEquals(Map.of("accepted", 1L), persistedBeforeFinalSave.get());
            assertEquals(Map.of("latest", 2L), readTable(databaseUrl, "mining_rank"));
        } finally {
            releaseNormalSave.countDown();
            if (shutdownThread != null) {
                shutdownThread.join(TimeUnit.SECONDS.toMillis(5));
            }
        }
    }

    @Test
    void acceptedNormalSavesArePersistedInFifoOrderBeforeFinalSnapshot() throws Exception {
        String databaseUrl = initializeDatabase("normal-save-fifo.db");
        CountDownLatch firstNormalSaveStarted = new CountDownLatch(1);
        CountDownLatch releaseFirstNormalSave = new CountDownLatch(1);
        CountDownLatch secondNormalSaveStarted = new CountDownLatch(1);
        CountDownLatch releaseSecondNormalSave = new CountDownLatch(1);
        AtomicInteger normalSaveStarts = new AtomicInteger();
        AtomicReference<Map<String, Long>> databaseBeforeSecondSave = new AtomicReference<>();
        AtomicReference<Throwable> secondSaveObservationFailure = new AtomicReference<>();

        Database.setLifecycleTestHooksForTest(new Database.LifecycleTestHooks() {
            @Override
            public void beforeNormalSave() {
                int saveNumber = normalSaveStarts.incrementAndGet();
                if (saveNumber == 1) {
                    firstNormalSaveStarted.countDown();
                    awaitUninterruptibly(releaseFirstNormalSave);
                } else if (saveNumber == 2) {
                    try {
                        databaseBeforeSecondSave.set(readTable(databaseUrl, "mining_rank"));
                    } catch (Throwable throwable) {
                        secondSaveObservationFailure.set(throwable);
                    } finally {
                        secondNormalSaveStarted.countDown();
                    }
                    awaitUninterruptibly(releaseSecondNormalSave);
                }
            }
        });

        try {
            Database.mining_rank.put("first", 1L);
            assertTrue(Database.save());
            assertTrue(firstNormalSaveStarted.await(5, TimeUnit.SECONDS));

            Database.mining_rank.clear();
            Database.mining_rank.put("second", 2L);
            assertTrue(Database.save());

            Database.mining_rank.clear();
            Database.mining_rank.put("final", 3L);

            releaseFirstNormalSave.countDown();
            assertTrue(secondNormalSaveStarted.await(5, TimeUnit.SECONDS));
            assertNull(secondSaveObservationFailure.get(),
                () -> "could not inspect the first normal save: " + secondSaveObservationFailure.get());
            assertEquals(Map.of("first", 1L), databaseBeforeSecondSave.get(),
                "the second task must begin only after the first accepted snapshot is committed");

            releaseSecondNormalSave.countDown();
            Database.shutdown();

            assertEquals(2, normalSaveStarts.get());
            assertEquals(Map.of("final", 3L), readTable(databaseUrl, "mining_rank"));
        } finally {
            releaseFirstNormalSave.countDown();
            releaseSecondNormalSave.countDown();
            Database.setLifecycleTestHooksForTest(null);
        }
    }

    @Test
    void quotedPlayerNameIsStoredUsingPreparedStatement() throws Exception {
        String databaseUrl = initializeDatabase("quoted-player.db");
        String playerName = "O'Reilly";

        Database.mining_rank.put(playerName, 42L);

        assertTrue(Database.save());
        Database.shutdown();

        assertEquals(Map.of(playerName, 42L), readTable(databaseUrl, "mining_rank"));
    }

    @Test
    void sqlFailureRollsBackAllRankTables() throws Exception {
        String databaseUrl = databaseUrl("rollback.db");
        seedDatabase(databaseUrl);

        Database.initForTest(databaseUrl, LOGGER);
        assertTrue(Database.load());

        replaceRank(Database.mining_rank, "new-mining", 101L);
        replaceRank(Database.placing_rank, "new-placing", 102L);
        replaceRank(Database.online_time_rank, "new-online", 103L);
        replaceRank(Database.death_rank, "new-death", 104L);

        try (Connection connection = DriverManager.getConnection(databaseUrl);
             Statement statement = connection.createStatement()) {
            statement.execute(
                "CREATE TRIGGER fail_online_time_insert "
                    + "BEFORE INSERT ON online_time_rank "
                    + "BEGIN SELECT RAISE(ABORT, 'forced failure'); END"
            );
        }

        assertTrue(Database.save());
        Database.shutdown();

        assertEquals(Map.of("old-mining", 1L), readTable(databaseUrl, "mining_rank"));
        assertEquals(Map.of("old-placing", 2L), readTable(databaseUrl, "placing_rank"));
        assertEquals(Map.of("old-online", 3L), readTable(databaseUrl, "online_time_rank"));
        assertEquals(Map.of("old-death", 4L), readTable(databaseUrl, "death_rank"));
    }

    private String initializeDatabase(String fileName) {
        String databaseUrl = databaseUrl(fileName);
        Database.initForTest(databaseUrl, LOGGER);
        assertTrue(Database.load());
        return databaseUrl;
    }

    private String databaseUrl(String fileName) {
        return "jdbc:sqlite:" + tempDir.resolve(fileName).toAbsolutePath();
    }

    private static void seedDatabase(String databaseUrl) throws SQLException {
        try (Connection connection = DriverManager.getConnection(databaseUrl);
             Statement statement = connection.createStatement()) {
            statement.execute("CREATE TABLE mining_rank (player TEXT PRIMARY KEY, value INTEGER)");
            statement.execute("CREATE TABLE placing_rank (player TEXT PRIMARY KEY, value INTEGER)");
            statement.execute("CREATE TABLE online_time_rank (player TEXT PRIMARY KEY, value INTEGER)");
            statement.execute("CREATE TABLE death_rank (player TEXT PRIMARY KEY, value INTEGER)");

            insertRank(connection, "mining_rank", "old-mining", 1L);
            insertRank(connection, "placing_rank", "old-placing", 2L);
            insertRank(connection, "online_time_rank", "old-online", 3L);
            insertRank(connection, "death_rank", "old-death", 4L);
        }
    }

    private static void insertRank(Connection connection, String table, String player, long value) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
            "INSERT INTO " + table + " (player, value) VALUES (?, ?)"
        )) {
            statement.setString(1, player);
            statement.setLong(2, value);
            statement.executeUpdate();
        }
    }

    private static void replaceRank(Map<String, Long> rank, String player, long value) {
        rank.clear();
        rank.put(player, value);
    }

    private static Map<String, Long> readTable(String databaseUrl, String table) throws SQLException {
        Map<String, Long> values = new HashMap<>();
        try (Connection connection = DriverManager.getConnection(databaseUrl);
             Statement statement = connection.createStatement();
             ResultSet resultSet = statement.executeQuery("SELECT player, value FROM " + table)) {
            while (resultSet.next()) {
                values.put(resultSet.getString("player"), resultSet.getLong("value"));
            }
        }
        return values;
    }

    private static void awaitUninterruptibly(CountDownLatch latch) {
        boolean interrupted = false;
        while (latch.getCount() != 0) {
            try {
                latch.await();
            } catch (InterruptedException e) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }
}
