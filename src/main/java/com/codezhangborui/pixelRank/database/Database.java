package com.codezhangborui.pixelRank.database;

import com.codezhangborui.pixelRank.Configuration;
import org.bukkit.plugin.java.JavaPlugin;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;

public class Database {
    public static HashMap<String, Long> mining_rank = new HashMap<>();
    public static HashMap<String, Long> placing_rank = new HashMap<>();
    public static HashMap<String, Long> online_time_rank = new HashMap<>();
    public static HashMap<String, Long> death_rank = new HashMap<>();
    private static final Object LIFECYCLE_LOCK = new Object();
    private static String DATABASE_URL;
    private static JavaPlugin plugin;
    private static Logger logger;
    private static ExecutorService executor;
    private static final ThreadLocal<CountDownLatch> saveWorkerLifecycle = new ThreadLocal<>();
    private static boolean loadSucceeded;
    private static boolean acceptingSaves;
    private static boolean shutdownStarted;
    private static CountDownLatch shutdownCompletion = new CountDownLatch(0);
    private static volatile LifecycleTestHooks lifecycleTestHooks;

    public static void init(JavaPlugin pluginInstance) {
        initialize(
            pluginInstance,
            "jdbc:sqlite:" + pluginInstance.getDataFolder() + "/" + Configuration.getString("storage.database"),
            pluginInstance.getLogger()
        );
    }

    static void initForTest(String databaseUrl, Logger databaseLogger) {
        initialize(null, databaseUrl, databaseLogger);
    }

    private static void initialize(JavaPlugin pluginInstance, String databaseUrl, Logger databaseLogger) {
        synchronized (LIFECYCLE_LOCK) {
            if (executor != null && (!executor.isTerminated() || shutdownCompletion.getCount() != 0)) {
                throw new IllegalStateException("Database is already initialized.");
            }
            plugin = pluginInstance;
            logger = databaseLogger;
            DATABASE_URL = databaseUrl;
            loadSucceeded = false;
            acceptingSaves = false;
            shutdownStarted = false;
            shutdownCompletion = new CountDownLatch(1);
            executor = Executors.newSingleThreadExecutor(
                runnable -> new Thread(runnable, "PixelRank database saves")
            );
        }
    }

    public static boolean load() {
        CountDownLatch loadLifecycle;
        String databaseUrl;
        Logger databaseLogger;
        synchronized (LIFECYCLE_LOCK) {
            if (shutdownStarted) {
                return false;
            }
            loadLifecycle = shutdownCompletion;
            databaseUrl = DATABASE_URL;
            databaseLogger = logger;
        }

        Map<String, Long> loadedMining = new HashMap<>();
        Map<String, Long> loadedPlacing = new HashMap<>();
        Map<String, Long> loadedOnlineTime = new HashMap<>();
        Map<String, Long> loadedDeaths = new HashMap<>();
        try (Connection connection = DriverManager.getConnection(databaseUrl)) {
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("CREATE TABLE IF NOT EXISTS mining_rank (player TEXT PRIMARY KEY, value INTEGER)");
                stmt.execute("CREATE TABLE IF NOT EXISTS placing_rank (player TEXT PRIMARY KEY, value INTEGER)");
                stmt.execute("CREATE TABLE IF NOT EXISTS online_time_rank (player TEXT PRIMARY KEY, value INTEGER)");
                stmt.execute("CREATE TABLE IF NOT EXISTS death_rank (player TEXT PRIMARY KEY, value INTEGER)");
            }
            loadTable(connection, "mining_rank", loadedMining);
            loadTable(connection, "placing_rank", loadedPlacing);
            loadTable(connection, "online_time_rank", loadedOnlineTime);
            loadTable(connection, "death_rank", loadedDeaths);

            notifyBeforeLoadPublish(loadLifecycle);
            synchronized (LIFECYCLE_LOCK) {
                if (shutdownCompletion != loadLifecycle || shutdownStarted) {
                    return false;
                }
                mining_rank.clear();
                mining_rank.putAll(loadedMining);
                placing_rank.clear();
                placing_rank.putAll(loadedPlacing);
                online_time_rank.clear();
                online_time_rank.putAll(loadedOnlineTime);
                death_rank.clear();
                death_rank.putAll(loadedDeaths);
                loadSucceeded = true;
                acceptingSaves = executor != null && !executor.isShutdown();
            }
            return true;
        } catch (SQLException e) {
            synchronized (LIFECYCLE_LOCK) {
                if (shutdownCompletion != loadLifecycle || shutdownStarted) {
                    return false;
                }
                loadSucceeded = false;
                acceptingSaves = false;
            }
            databaseLogger.log(Level.SEVERE, "Could not connect to the SQLite database.", e);
        }
        return false;
    }

    public static boolean save() {
        synchronized (LIFECYCLE_LOCK) {
            if (!loadSucceeded || !acceptingSaves || executor == null) {
                return false;
            }
            SaveSnapshot snapshot = createSnapshot();
            CountDownLatch workerLifecycle = shutdownCompletion;
            try {
                executor.submit(() -> {
                    saveWorkerLifecycle.set(workerLifecycle);
                    try {
                        notifyBeforeNormalSave();
                        saveToDatabase(snapshot);
                    } finally {
                        saveWorkerLifecycle.remove();
                    }
                });
                return true;
            } catch (RejectedExecutionException e) {
                logger.log(Level.WARNING, "Database save was rejected during shutdown.", e);
                return false;
            }
        }
    }

    public static void shutdown() {
        if (saveWorkerLifecycle.get() != null) {
            throw new IllegalStateException("Database shutdown cannot run on the save worker.");
        }

        boolean interrupted = false;
        ExecutorService executorToDrain;
        boolean writeFinalSnapshot;
        CountDownLatch shutdownCompletionToWait;
        boolean shutdownOwner;
        synchronized (LIFECYCLE_LOCK) {
            if (shutdownStarted) {
                shutdownCompletionToWait = shutdownCompletion;
                executorToDrain = null;
                writeFinalSnapshot = false;
                shutdownOwner = false;
            } else {
                shutdownStarted = true;
                acceptingSaves = false;
                executorToDrain = executor;
                writeFinalSnapshot = loadSucceeded;
                shutdownCompletionToWait = shutdownCompletion;
                shutdownOwner = true;

                if (executorToDrain != null) {
                    executorToDrain.shutdown();
                }
            }
        }

        if (shutdownOwner) {
            notifyShutdownOwnerStarted(shutdownCompletionToWait);
        }

        if (!shutdownOwner) {
            interrupted = waitForShutdownCompletion(shutdownCompletionToWait);
            notifyAfterShutdownWaiterReleased(shutdownCompletionToWait);
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
            return;
        }

        if (executorToDrain != null) {
            while (!executorToDrain.isTerminated()) {
                try {
                    executorToDrain.awaitTermination(Long.MAX_VALUE, TimeUnit.NANOSECONDS);
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
        }

        try {
            if (writeFinalSnapshot) {
                SaveSnapshot snapshot;
                synchronized (LIFECYCLE_LOCK) {
                    snapshot = createSnapshot();
                }
                notifyBeforeFinalSave();
                saveToDatabase(snapshot);
            }
        } finally {
            finishShutdown(shutdownCompletionToWait);
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private static void saveToDatabase(SaveSnapshot snapshot) {
        try (Connection connection = DriverManager.getConnection(DATABASE_URL)) {
            try {
                connection.setAutoCommit(false);
                saveTable(connection, "mining_rank", snapshot.mining);
                saveTable(connection, "placing_rank", snapshot.placing);
                saveTable(connection, "online_time_rank", snapshot.onlineTime);
                saveTable(connection, "death_rank", snapshot.deaths);
                connection.commit();
            } catch (SQLException e) {
                try {
                    connection.rollback();
                } catch (SQLException rollbackException) {
                    e.addSuppressed(rollbackException);
                }
                throw e;
            }
        } catch (SQLException e) {
            logger.log(Level.SEVERE, "Could not save data to the SQLite database.", e);
        }
    }

    private static void saveTable(Connection conn, String table, Map<String, Long> data) throws SQLException {
        try (Statement stmt = conn.createStatement()) {
            stmt.execute("DELETE FROM " + table);
        }
        String sql = "INSERT INTO " + table + " (player, value) VALUES (?, ?)";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            for (var entry : data.entrySet()) {
                ps.setString(1, entry.getKey());
                ps.setLong(2, entry.getValue());
                ps.addBatch();
            }
            ps.executeBatch();
        }
    }

    private static void loadTable(Connection connection, String table, Map<String, Long> data) throws SQLException {
        try (Statement statement = connection.createStatement();
             ResultSet resultSet = statement.executeQuery("SELECT * FROM " + table)) {
            while (resultSet.next()) {
                data.put(resultSet.getString("player"), resultSet.getLong("value"));
            }
        }
    }

    private static SaveSnapshot createSnapshot() {
        return new SaveSnapshot(
            new HashMap<>(mining_rank),
            new HashMap<>(placing_rank),
            new HashMap<>(online_time_rank),
            new HashMap<>(death_rank)
        );
    }

    private static boolean waitForShutdownCompletion(CountDownLatch completion) {
        boolean interrupted = false;
        notifyShutdownWaiterCaptured(completion);
        while (completion.getCount() != 0) {
            try {
                completion.await();
            } catch (InterruptedException e) {
                notifyShutdownWaiterInterrupted(completion);
                interrupted = true;
            }
        }
        return interrupted;
    }

    private static void finishShutdown(CountDownLatch completion) {
        try {
            notifyBeforeShutdownCompletion(completion);
        } finally {
            completion.countDown();
        }
    }

    static CountDownLatch shutdownCompletionForTest() {
        synchronized (LIFECYCLE_LOCK) {
            return shutdownCompletion;
        }
    }

    static void setLifecycleTestHooksForTest(LifecycleTestHooks hooks) {
        lifecycleTestHooks = hooks;
    }

    private static void notifyShutdownWaiterCaptured(CountDownLatch completion) {
        LifecycleTestHooks hooks = lifecycleTestHooks;
        if (hooks != null) {
            hooks.onShutdownWaiterCaptured(completion);
        }
    }

    private static void notifyShutdownOwnerStarted(CountDownLatch completion) {
        LifecycleTestHooks hooks = lifecycleTestHooks;
        if (hooks != null) {
            hooks.onShutdownOwnerStarted(completion);
        }
    }

    private static void notifyAfterShutdownWaiterReleased(CountDownLatch completion) {
        LifecycleTestHooks hooks = lifecycleTestHooks;
        if (hooks != null) {
            hooks.onShutdownWaiterReleased(completion);
        }
    }

    private static void notifyShutdownWaiterInterrupted(CountDownLatch completion) {
        LifecycleTestHooks hooks = lifecycleTestHooks;
        if (hooks != null) {
            hooks.onShutdownWaiterInterrupted(completion);
        }
    }

    private static void notifyBeforeShutdownCompletion(CountDownLatch completion) {
        LifecycleTestHooks hooks = lifecycleTestHooks;
        if (hooks != null) {
            hooks.beforeShutdownCompletion(completion);
        }
    }

    private static void notifyBeforeFinalSave() {
        LifecycleTestHooks hooks = lifecycleTestHooks;
        if (hooks != null) {
            hooks.beforeFinalSave();
        }
    }

    private static void notifyBeforeNormalSave() {
        LifecycleTestHooks hooks = lifecycleTestHooks;
        if (hooks != null) {
            hooks.beforeNormalSave();
        }
    }

    private static void notifyBeforeLoadPublish(CountDownLatch completion) {
        LifecycleTestHooks hooks = lifecycleTestHooks;
        if (hooks != null) {
            hooks.beforeLoadPublish(completion);
        }
    }

    interface LifecycleTestHooks {
        default void onShutdownOwnerStarted(CountDownLatch completion) {
        }

        default void onShutdownWaiterCaptured(CountDownLatch completion) {
        }

        default void onShutdownWaiterReleased(CountDownLatch completion) {
        }

        default void onShutdownWaiterInterrupted(CountDownLatch completion) {
        }

        default void beforeShutdownCompletion(CountDownLatch completion) {
        }

        default void beforeFinalSave() {
        }

        default void beforeNormalSave() {
        }

        default void beforeLoadPublish(CountDownLatch completion) {
        }
    }

    private static class SaveSnapshot {
        private final Map<String, Long> mining;
        private final Map<String, Long> placing;
        private final Map<String, Long> onlineTime;
        private final Map<String, Long> deaths;

        private SaveSnapshot(Map<String, Long> mining, Map<String, Long> placing,
                             Map<String, Long> onlineTime, Map<String, Long> deaths) {
            this.mining = mining;
            this.placing = placing;
            this.onlineTime = onlineTime;
            this.deaths = deaths;
        }
    }
}
