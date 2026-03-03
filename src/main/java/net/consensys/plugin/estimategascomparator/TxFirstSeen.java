package net.consensys.plugin.estimategascomparator;

import com.google.auto.service.AutoService;
import org.hyperledger.besu.datatypes.Transaction;
import org.hyperledger.besu.plugin.BesuPlugin;
import org.hyperledger.besu.plugin.ServiceManager;
import org.hyperledger.besu.plugin.services.BesuEvents;

import java.net.InetAddress;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Instant;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

@AutoService(BesuPlugin.class)
public class TxFirstSeen implements BesuPlugin, BesuEvents.TransactionAddedListener {
  private ServiceManager serviceManager;
  private long transactionAddedListenerId;
  private Connection dbConnection;
  private PreparedStatement insertStmt;
  private ExecutorService dbWriter;

  @Override
  public void register(final ServiceManager serviceManager) {
    this.serviceManager = serviceManager;

    try {
      Class.forName("org.sqlite.JDBC");
      final String hostname = InetAddress.getLocalHost().getHostName();
      final Path dbPath = Path.of("/data/besu/tx-first-seen-" + hostname + ".db");

      dbConnection = DriverManager.getConnection("jdbc:sqlite:" + dbPath);
      dbConnection
          .createStatement()
          .execute(
              "CREATE TABLE IF NOT EXISTS tx_first_seen ("
                  + "  hash TEXT PRIMARY KEY,"
                  + "  first_seen_epoch_ms INTEGER NOT NULL"
                  + ")");
      insertStmt =
          dbConnection.prepareStatement(
              "INSERT OR IGNORE INTO tx_first_seen (hash, first_seen_epoch_ms) VALUES (?, ?)");
      dbWriter = Executors.newSingleThreadExecutor(r -> new Thread(r, "tx-first-seen-db-writer"));
    } catch (final ClassNotFoundException | java.net.UnknownHostException | SQLException e) {
      throw new RuntimeException("Failed to initialize SQLite database", e);
    }
  }

  @Override
  public void start() {
    final var besuEvents = serviceManager.getService(BesuEvents.class).orElseThrow();
    transactionAddedListenerId = besuEvents.addTransactionAddedListener(this);
  }

  @Override
  public void stop() {
    serviceManager
        .getService(BesuEvents.class)
        .ifPresent(
            besuEvents -> besuEvents.removeTransactionAddedListener(transactionAddedListenerId));
    dbWriter.shutdown();
    try {
      dbWriter.awaitTermination(10, TimeUnit.SECONDS);
      if (insertStmt != null) insertStmt.close();
      if (dbConnection != null) dbConnection.close();
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
    } catch (final SQLException e) {
      throw new RuntimeException("Failed to close SQLite database", e);
    }
  }

  @Override
  public void onTransactionAdded(final Transaction transaction) {
    final String hash = transaction.getHash().toString();
    final long epochMs = Instant.now().toEpochMilli();
    dbWriter.execute(
        () -> {
          try {
            insertStmt.setString(1, hash);
            insertStmt.setLong(2, epochMs);
            insertStmt.execute();
          } catch (final SQLException e) {
            throw new RuntimeException("Failed to persist transaction " + hash, e);
          }
        });
  }
}
