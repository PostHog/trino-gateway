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
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

public class FlywayMigration
{
    private static final Logger log = Logger.get(FlywayMigration.class);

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
            renumberLegacyForkMigrations(config);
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
    // but does not change the columns. Recreate the table with the upstream shape; old in-flight pins were
    // keyed by the raw auth id and are intentionally discarded.
    private static void migrateLegacyOAuth2RoutingSchema(DataStoreConfiguration config)
    {
        String jdbcUrl = config.getJdbcUrl();
        String dialect;
        if (jdbcUrl.startsWith("jdbc:postgresql:")) {
            dialect = "postgresql";
        }
        else if (jdbcUrl.startsWith("jdbc:mysql:")) {
            dialect = "mysql";
        }
        else if (jdbcUrl.startsWith("jdbc:oracle:")) {
            dialect = "oracle";
        }
        else {
            return;
        }
        try (Connection connection = java.sql.DriverManager.getConnection(jdbcUrl, config.getUser(), config.getPassword())) {
            DatabaseMetaData metadata = connection.getMetaData();
            boolean legacy = false;
            for (String table : new String[] {"oauth2_routing", "OAUTH2_ROUTING"}) {
                try (ResultSet columns = metadata.getColumns(connection.getCatalog(), connection.getSchema(), table, "%")) {
                    while (columns.next()) {
                        if ("oauth_id".equalsIgnoreCase(columns.getString("COLUMN_NAME"))) {
                            legacy = true;
                        }
                    }
                }
            }
            if (!legacy) {
                return;
            }
            try (Statement statement = connection.createStatement()) {
                statement.execute("DROP TABLE oauth2_routing");
                if ("oracle".equals(dialect)) {
                    statement.execute("CREATE TABLE oauth2_routing (pin_key CHAR(64) PRIMARY KEY, backend_url VARCHAR (256), created NUMBER)");
                }
                else {
                    statement.execute("CREATE TABLE oauth2_routing (pin_key CHAR(64) PRIMARY KEY, backend_url VARCHAR (256), created BIGINT)");
                }
                statement.execute("CREATE INDEX oauth2_routing_created_idx ON oauth2_routing(created)");
            }
            log.info("Migrated legacy oauth2_routing table to the pin_key schema");
        }
        catch (SQLException e) {
            throw new RuntimeException("Failed to migrate legacy oauth2_routing table", e);
        }
    }

    private record MigrationLock(Connection connection)
    {
        private static final MigrationLock NONE = new MigrationLock(null);

        private static MigrationLock acquire(DataStoreConfiguration config)
        {
            try {
                Connection connection = java.sql.DriverManager.getConnection(config.getJdbcUrl(), config.getUser(), config.getPassword());
                connection.createStatement().execute("SELECT pg_advisory_lock(7272727, 7272727)");
                return new MigrationLock(connection);
            }
            catch (SQLException e) {
                throw new RuntimeException("Failed to acquire flyway migration lock", e);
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
    // rewriting the installed version rows here and letting the repair() call afterwards realign the
    // checksums avoids any manual flyway repair step during rollout. A no-op once no legacy rows remain.
    private static void renumberLegacyForkMigrations(DataStoreConfiguration config)
    {
        // Keyed by script name, not by version: rows written by an older gateway build carry
        // the old script names, and only those rows are the legacy numbering. Idempotent and
        // safe against rows already renumbered or applied by a newer build.
        String caseStatement = "UPDATE flyway_schema_history SET version = CASE script " +
                "WHEN 'V5__transaction_awareness.sql' THEN '9' " +
                "WHEN 'V6__backend_incarnation_history.sql' THEN '10' " +
                "WHEN 'V7__transaction_awareness.sql' THEN '9' " +
                "WHEN 'V8__backend_incarnation_history.sql' THEN '10' " +
                "WHEN 'V7__query_capabilities.sql' THEN '11' " +
                "WHEN 'V8__drain_obligation_indexes.sql' THEN '12' " +
                "WHEN 'V9__query_capabilities.sql' THEN '11' " +
                "WHEN 'V10__drain_obligation_indexes.sql' THEN '12' " +
                "WHEN 'V9__cell_rollout_operations.sql' THEN '13' " +
                "WHEN 'V10__pool_member_lifecycle.sql' THEN '14' " +
                "WHEN 'V11__cell_rollout_operations.sql' THEN '13' " +
                "WHEN 'V12__pool_member_lifecycle.sql' THEN '14' " +
                "WHEN 'V11__pool_tenant_principals.sql' THEN '15' " +
                "WHEN 'V12__drain_reconciliation_index.sql' THEN '16' " +
                "WHEN 'V13__pool_tenant_principals.sql' THEN '15' " +
                "WHEN 'V14__drain_reconciliation_index.sql' THEN '16' " +
                "WHEN 'V15__admission_ledger_autovacuum.sql' THEN '17' " +
                "WHEN 'V16__ledger_retention_indexes.sql' THEN '18' " +
                "WHEN 'V17__pool_canary_lead.sql' THEN '19' " +
                "WHEN 'V18__affinity_tenant_admissions.sql' THEN '20' " +
                "WHEN 'V19__open_transaction_binding_index.sql' THEN '21' END " +
                "WHERE script IN ('V5__transaction_awareness.sql', 'V6__backend_incarnation_history.sql', " +
                "'V7__transaction_awareness.sql', 'V8__backend_incarnation_history.sql', " +
                "'V7__query_capabilities.sql', 'V8__drain_obligation_indexes.sql', " +
                "'V9__query_capabilities.sql', 'V10__drain_obligation_indexes.sql', " +
                "'V9__cell_rollout_operations.sql', 'V10__pool_member_lifecycle.sql', " +
                "'V11__cell_rollout_operations.sql', 'V12__pool_member_lifecycle.sql', " +
                "'V11__pool_tenant_principals.sql', 'V12__drain_reconciliation_index.sql', " +
                "'V13__pool_tenant_principals.sql', 'V14__drain_reconciliation_index.sql', " +
                "'V15__admission_ledger_autovacuum.sql', 'V16__ledger_retention_indexes.sql', " +
                "'V17__pool_canary_lead.sql', 'V18__affinity_tenant_admissions.sql', " +
                "'V19__open_transaction_binding_index.sql')";
        try (Connection connection = java.sql.DriverManager.getConnection(config.getJdbcUrl(), config.getUser(), config.getPassword());
                Statement statement = connection.createStatement()) {
            int updated = statement.executeUpdate(caseStatement);
            if (updated > 0) {
                log.info("Renumbered %s legacy fork flyway history rows (to V9-V21)", updated);
            }
        }
        catch (SQLException e) {
            // Table does not exist yet (fresh database) — nothing to renumber.
            log.debug("Skipping flyway history renumbering: %s", e.getMessage());
        }
    }
}
