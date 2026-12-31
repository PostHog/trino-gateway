/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.gateway.ha.persistence;

import io.airlift.log.Logger;
import io.trino.gateway.ha.config.DataStoreConfiguration;
import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.configuration.FluentConfiguration;
import org.flywaydb.core.api.output.MigrateResult;
import org.flywaydb.database.postgresql.PostgreSQLConfigurationExtension;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;

public class FlywayMigration
{
    private static final Logger log = Logger.get(FlywayMigration.class);

    private static final List<String> FORK_MIGRATIONS = List.of(
            "transaction_awareness",
            "backend_incarnation_history",
            "query_capabilities",
            "drain_obligation_indexes",
            "cell_rollout_operations",
            "pool_member_lifecycle",
            "pool_tenant_principals",
            "drain_reconciliation_index",
            "admission_ledger_autovacuum",
            "ledger_retention_indexes",
            "pool_canary_lead",
            "affinity_tenant_admissions",
            "open_transaction_binding_index");
    private static final String UNDEFINED_TABLE = "42P01";
    private static final int FIRST_FORK_VERSION = 9;
    private static final int[] LEGACY_FIRST_FORK_VERSIONS = {5, 7};

    private FlywayMigration() {}

    private static String getLocation(String configDbUrl)
    {
        if (configDbUrl.startsWith("jdbc:postgresql")) {
            return "postgresql";
        }
        if (configDbUrl.startsWith("jdbc:mysql")) {
            return "mysql";
        }
        if (configDbUrl.startsWith("jdbc:oracle")) {
            return "oracle";
        }
        throw new IllegalArgumentException("Invalid JDBC URL: %s. Only PostgreSQL, MySQL, and Oracle are supported.".formatted(configDbUrl));
    }

    public static void migrate(DataStoreConfiguration config)
    {
        if (!config.isRunMigrationsEnabled()) {
            log.info("Skip migrations as automatic migrations are disabled");
            return;
        }
        log.info("Performing migrations...");
        boolean postgres = config.getJdbcUrl().startsWith("jdbc:postgresql:");
        // Flyway's non-transactional lock (required for CREATE INDEX CONCURRENTLY) fails
        // instead of waiting when another gateway pod holds it, crashing later pods on rolling
        // deploys. Hold our own advisory lock across renumber+repair+migrate so pods serialize;
        // the lock releases with the connection if the pod dies mid-migration.
        MigrationLock migrationLock = postgres ? MigrationLock.acquire(config) : MigrationLock.NONE;
        try {
            FluentConfiguration fluentConfiguration = Flyway.configure()
                    .dataSource(config.getJdbcUrl(), config.getUser(), config.getPassword())
                    .locations(getLocation(config.getJdbcUrl()))
                    .baselineOnMigrate(true)
                    .baselineVersion("0")
                    // Renumbered fork migrations leave lower-numbered upstream migrations (V5 to V8)
                    // pending after higher ones; they are new to such databases, not out of order.
                    .outOfOrder(true);
            if (postgres) {
                // A transaction-level lock prevents concurrent indexes from finishing their snapshot wait.
                fluentConfiguration.getConfigurationExtension(PostgreSQLConfigurationExtension.class).setTransactionalLock(false);
            }
            Flyway flyway = fluentConfiguration.load();
            if (postgres) {
                renumberLegacyForkMigrations(config);
            }
            flyway.repair();
            migrateLegacyOAuth2RoutingSchema(config);
            MigrateResult migrations = flyway.migrate();
            log.info("Performed %s migrations", migrations.migrationsExecuted);
        }
        finally {
            migrationLock.release();
        }
    }

    // This fork's V5 created oauth2_routing(oauth_id), while upstream's V5 creates oauth2_routing(pin_key).
    // On a database created by an older fork build V5 is already recorded, so repair updates its checksum
    // but does not change the columns. Old in-flight pins were keyed by the raw auth id and are discarded.
    // The column is renamed in one statement rather than the table recreated, so an interrupted conversion
    // leaves the legacy table in place and the next startup finishes it, on databases without transactional DDL too.
    private static void migrateLegacyOAuth2RoutingSchema(DataStoreConfiguration config)
    {
        boolean mysql = config.getJdbcUrl().startsWith("jdbc:mysql");
        try (Connection connection = java.sql.DriverManager.getConnection(config.getJdbcUrl(), config.getUser(), config.getPassword())) {
            if (!hasLegacyOAuth2RoutingColumn(connection)) {
                return;
            }
            try (Statement statement = connection.createStatement()) {
                if (config.getJdbcUrl().startsWith("jdbc:postgresql:")) {
                    // Fail this startup, which is retried, rather than block the running gateways behind a waiting lock
                    statement.execute("SET lock_timeout = '10s'");
                }
                statement.execute("DELETE FROM oauth2_routing");
                statement.execute(mysql ?
                        "ALTER TABLE oauth2_routing CHANGE COLUMN oauth_id pin_key VARCHAR(256) NOT NULL" :
                        "ALTER TABLE oauth2_routing RENAME COLUMN oauth_id TO pin_key");
            }
            catch (SQLException e) {
                // Only PostgreSQL serializes migrations, so another gateway can convert the table first
                if (hasLegacyOAuth2RoutingColumn(connection)) {
                    throw e;
                }
                return;
            }
            log.info("Migrated legacy oauth2_routing table to the pin_key schema");
        }
        catch (SQLException e) {
            throw new RuntimeException("Failed to migrate legacy oauth2_routing table", e);
        }
    }

    private static boolean hasLegacyOAuth2RoutingColumn(Connection connection)
            throws SQLException
    {
        DatabaseMetaData metadata = connection.getMetaData();
        for (String table : List.of("oauth2_routing", "OAUTH2_ROUTING")) {
            try (ResultSet columns = metadata.getColumns(connection.getCatalog(), connection.getSchema(), table, "%")) {
                while (columns.next()) {
                    if ("oauth_id".equalsIgnoreCase(columns.getString("COLUMN_NAME"))) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    private record MigrationLock(Connection connection)
    {
        private static final MigrationLock NONE = new MigrationLock(null);
        private static final Duration RETRY_INTERVAL = Duration.ofMillis(500);

        private static MigrationLock acquire(DataStoreConfiguration config)
        {
            try {
                Connection connection = java.sql.DriverManager.getConnection(config.getJdbcUrl(), config.getUser(), config.getPassword());
                try {
                    // Do not wait inside pg_advisory_lock. CREATE INDEX CONCURRENTLY waits for every running statement
                    // with a snapshot, so the gateway that holds this lock would wait for this one forever.
                    while (!tryLock(connection)) {
                        Thread.sleep(RETRY_INTERVAL);
                    }
                    return new MigrationLock(connection);
                }
                catch (SQLException | InterruptedException e) {
                    connection.close();
                    throw e;
                }
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException("Interrupted while waiting for the flyway migration lock", e);
            }
            catch (SQLException e) {
                throw new RuntimeException("Failed to acquire flyway migration lock", e);
            }
        }

        private static boolean tryLock(Connection connection)
                throws SQLException
        {
            try (Statement statement = connection.createStatement();
                    ResultSet result = statement.executeQuery("SELECT pg_try_advisory_lock(7272727, 7272727)")) {
                result.next();
                return result.getBoolean(1);
            }
        }

        private void release()
        {
            if (connection != null) {
                try {
                    connection.createStatement().execute("SELECT pg_advisory_unlock(7272727, 7272727)");
                    connection.close();
                }
                catch (SQLException e) {
                    log.warn(e, "Failed to release flyway migration lock");
                }
            }
        }
    }

    // The 2026-10 upstream merge renumbered this fork's PostgreSQL migrations V5-V12 to V7-V14 to
    // make room for upstream's V5 (oauth2 routing) and V6 (backend tags). The next upstream merge
    // adds upstream V7 (query history index) and V8 (routing rules table), so this fork's migrations
    // move again to V9-V21. Databases that applied either older numbering would fail validation;
    // rewriting the installed rows here and letting the repair() call afterwards realign the
    // checksums avoids any manual flyway repair step during rollout. A no-op once no legacy rows remain.
    private static void renumberLegacyForkMigrations(DataStoreConfiguration config)
    {
        // Keyed by script name, not by version: rows written by an older gateway build carry
        // the old script names, and only those rows are the legacy numbering. The script name is
        // rewritten too. Otherwise an older build starting later, during a rollout or after a rollback,
        // would recognize the old name, move the row back, and apply migrations a second time.
        try (Connection connection = java.sql.DriverManager.getConnection(config.getJdbcUrl(), config.getUser(), config.getPassword())) {
            connection.setAutoCommit(false);
            int updated = 0;
            try (PreparedStatement statement = connection.prepareStatement("UPDATE flyway_schema_history SET version = ?, script = ? WHERE script = ?")) {
                for (int i = 0; i < FORK_MIGRATIONS.size(); i++) {
                    int version = FIRST_FORK_VERSION + i;
                    for (int legacyFirstVersion : LEGACY_FIRST_FORK_VERSIONS) {
                        statement.setString(1, String.valueOf(version));
                        statement.setString(2, scriptName(version, FORK_MIGRATIONS.get(i)));
                        statement.setString(3, scriptName(legacyFirstVersion + i, FORK_MIGRATIONS.get(i)));
                        updated += statement.executeUpdate();
                    }
                }
            }
            connection.commit();
            if (updated > 0) {
                log.info("Renumbered %s legacy fork flyway history rows (to V9-V21)", updated);
            }
        }
        catch (SQLException e) {
            if (!UNDEFINED_TABLE.equals(e.getSQLState())) {
                throw new RuntimeException("Failed to renumber legacy fork migrations", e);
            }
            // Fresh database, so there is nothing to renumber
            log.debug("Skipping flyway history renumbering: %s", e.getMessage());
        }
    }

    private static String scriptName(int version, String name)
    {
        return "V%s__%s.sql".formatted(version, name);
    }
}
