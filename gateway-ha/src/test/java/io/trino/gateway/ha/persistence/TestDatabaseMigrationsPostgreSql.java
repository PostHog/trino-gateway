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

import org.jdbi.v3.core.Handle;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static io.trino.gateway.ha.util.TestcontainersUtils.createPostgreSqlContainer;
import static java.util.concurrent.TimeUnit.MINUTES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestDatabaseMigrationsPostgreSql
        extends BaseTestDatabaseMigrationsWithLegacySchema
{
    @Container
    private static final PostgreSQLContainer POSTGRESQL = createPostgreSqlContainer();

    public TestDatabaseMigrationsPostgreSql()
    {
        super(POSTGRESQL, "public");
    }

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
    private static final int FIRST_FORK_VERSION = 9;

    @Test
    public void testLegacyForkHistoryIsRenumbered()
    {
        // The previous numbering: V7-V19, after this fork's own V5 (oauth_id) and upstream's V6
        verifyLegacyForkHistory(7, 7, FORK_MIGRATIONS.size(), true);
    }

    @Test
    public void testPartialForkHistoryIsRenumbered()
    {
        verifyLegacyForkHistory(7, 7, 9, true);
    }

    @Test
    public void testTwiceRenumberedForkHistoryIsRenumbered()
    {
        // Started as V5-V12, then moved to V7-V14 by a build that kept the old script names, and extended to V19
        verifyLegacyForkHistory(7, 5, FORK_MIGRATIONS.size(), true);
    }

    @Test
    public void testConcurrentMigrationsOfLegacyHistory()
            throws Exception
    {
        try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
            createLegacyForkHistory(7, 7, FORK_MIGRATIONS.size(), true);
            Future<?> first = executor.submit(() -> FlywayMigration.migrate(dataStoreConfiguration()));
            Future<?> second = executor.submit(() -> FlywayMigration.migrate(dataStoreConfiguration()));
            // A gateway waiting for the migration lock must not block the concurrent index builds of the other one
            first.get(1, MINUTES);
            second.get(1, MINUTES);
            verifyMigratedHistory();
            verifyGatewaySchema();
        }
        finally {
            dropAllTables();
        }
    }

    @Test
    public void testRenumberingFailureIsReported()
    {
        try {
            jdbi.useHandle(handle -> handle.execute("CREATE TABLE flyway_schema_history (unexpected INT)"));
            assertThatThrownBy(() -> FlywayMigration.migrate(dataStoreConfiguration()))
                    .hasMessage("Failed to renumber legacy fork migrations");
        }
        finally {
            jdbi.useHandle(handle -> handle.execute("DROP TABLE IF EXISTS flyway_schema_history"));
        }
    }

    @Test
    public void testOldestForkHistoryIsRenumbered()
    {
        // The original numbering: V5-V12, before upstream's V5 and V6 were merged
        verifyLegacyForkHistory(5, 5, 8, false);
    }

    private void verifyLegacyForkHistory(int firstLegacyVersion, int firstScriptVersion, int appliedForkMigrations, boolean oauth2RoutingApplied)
    {
        try {
            createLegacyForkHistory(firstLegacyVersion, firstScriptVersion, appliedForkMigrations, oauth2RoutingApplied);

            FlywayMigration.migrate(dataStoreConfiguration());

            verifyMigratedHistory();
            verifyGatewaySchema();
            jdbi.useHandle(handle -> handle.execute("INSERT INTO oauth2_routing (pin_key, backend_url, created) VALUES (repeat('a', 64), 'http://trino', 1)"));

            // A second gateway start changes nothing and keeps the recorded pins
            FlywayMigration.migrate(dataStoreConfiguration());
            verifyMigratedHistory();
            verifyResultSetCount("SELECT pin_key FROM oauth2_routing", 1);
        }
        finally {
            dropAllTables();
        }
    }

    private void createLegacyForkHistory(int firstLegacyVersion, int firstScriptVersion, int appliedForkMigrations, boolean oauth2RoutingApplied)
    {
        jdbi.useHandle(handle -> {
            handle.execute("CREATE TABLE flyway_schema_history (installed_rank INT, version VARCHAR(50), description VARCHAR(200), type VARCHAR(20), script VARCHAR(1000), checksum INT, installed_by VARCHAR(100), installed_on TIMESTAMP, execution_time INT, success BOOLEAN)");
            for (String script : List.of(
                    "V1__create_schema.sql",
                    "V2__add_routingGroup_to_query_history.sql",
                    "V3__add_externalUrl_to_query_history.sql",
                    "V4__update_query_text_column_type.sql")) {
                applyLegacyMigration(handle, Integer.parseInt(script.substring(1, 2)), script, readMigration(script));
            }
            if (oauth2RoutingApplied) {
                applyLegacyMigration(handle, 5, "V5__add_oauth2_routing.sql",
                        """
                        CREATE TABLE oauth2_routing (oauth_id VARCHAR(256) PRIMARY KEY, backend_url VARCHAR(256), created BIGINT);
                        CREATE INDEX oauth2_routing_created_idx ON oauth2_routing(created);
                        INSERT INTO oauth2_routing (oauth_id, backend_url, created) VALUES ('raw-id', 'http://trino', 1);
                        """);
                applyLegacyMigration(handle, 6, "V6__add_tags_to_gateway_backend.sql", readMigration("V6__add_tags_to_gateway_backend.sql"));
            }
            for (int i = 0; i < appliedForkMigrations; i++) {
                String name = FORK_MIGRATIONS.get(i);
                applyLegacyMigration(
                        handle,
                        firstLegacyVersion + i,
                        "V%s__%s.sql".formatted((i < 8 ? firstScriptVersion : firstLegacyVersion) + i, name),
                        readMigration("V%s__%s.sql".formatted(FIRST_FORK_VERSION + i, name)));
            }
        });
    }

    private void verifyMigratedHistory()
    {
        // The script names must be the current ones too: an older build looks for the legacy names and would move those rows back
        List<String> migrations = jdbi.withHandle(handle -> handle.createQuery(
                        "SELECT version || ':' || script FROM flyway_schema_history WHERE type = 'SQL' AND version IS NOT NULL ORDER BY CAST(version AS INT)")
                .mapTo(String.class).list());
        List<String> expected = new ArrayList<>(List.of(
                "1:V1__create_schema.sql",
                "2:V2__add_routingGroup_to_query_history.sql",
                "3:V3__add_externalUrl_to_query_history.sql",
                "4:V4__update_query_text_column_type.sql",
                "5:V5__add_oauth2_routing.sql",
                "6:V6__add_tags_to_gateway_backend.sql",
                "7:V7__add_user_created_index_to_query_history.sql",
                "8:V8__create_routing_rules_table.sql"));
        for (int i = 0; i < FORK_MIGRATIONS.size(); i++) {
            expected.add("%1$s:V%1$s__%2$s.sql".formatted(FIRST_FORK_VERSION + i, FORK_MIGRATIONS.get(i)));
        }
        assertThat(migrations).containsExactlyElementsOf(expected);
    }

    private static void applyLegacyMigration(Handle handle, int version, String script, String sql)
    {
        // Concurrent index builds cannot run in one batch
        handle.createScript(sql).executeAsSeparateStatements();
        handle.execute(
                "INSERT INTO flyway_schema_history (installed_rank, version, description, type, script, installed_by, installed_on, execution_time, success) VALUES (?, ?, 'legacy', 'SQL', ?, 'test', now(), 0, true)",
                version,
                String.valueOf(version),
                script);
    }

    private static String readMigration(String script)
    {
        try {
            return Files.readString(Path.of("src/main/resources/postgresql").resolve(script));
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Test
    public void testAdmissionLedgerAutovacuumOptions()
    {
        // Every admission is inserted PENDING and updated once to COMPLETE, never as a HOT update, so each
        // one leaves a dead entry in the partial index of not-yet-complete admissions. The live set of that
        // index stays tiny while the table grows, so the default proportional trigger lets dead entries
        // accumulate for days and every reader of pending admissions scans them.
        FlywayMigration.migrate(dataStoreConfiguration());
        try {
            List<String> options = jdbi.withHandle(handle -> handle.createQuery(
                            "SELECT unnest(reloptions) FROM pg_class WHERE oid = 'transaction_admission'::regclass")
                    .mapTo(String.class).list());
            assertThat(options).contains("autovacuum_vacuum_scale_factor=0", "autovacuum_vacuum_threshold=20000", "vacuum_index_cleanup=on");
        }
        finally {
            dropAllTables();
        }
    }

    @Override
    protected void verifyGatewaySchema()
    {
        super.verifyGatewaySchema();
        verifyResultSetCount("SELECT name FROM transaction_backend", 0);
        verifyResultSetCount("SELECT transaction_id FROM transaction_binding", 0);
        verifyResultSetCount("SELECT query_id FROM transaction_query", 0);
        verifyResultSetCount("SELECT query_id FROM transaction_query_capability", 0);
        verifyResultSetCount("SELECT admission_id FROM transaction_admission", 0);
        verifyResultSetCount("SELECT routing_group FROM transaction_route", 0);
        verifyResultSetCount("SELECT operation_id FROM transaction_rollout", 0);
        verifyResultSetCount("SELECT pool_id FROM pool", 0);
        verifyResultSetCount("SELECT operation_id FROM pool_operation", 0);
        verifyResultSetCount("SELECT incarnation::text FROM pool_member_certificate", 0);
        verifyResultSetCount("SELECT incarnation::text FROM pool_failure_receipt", 0);
        verifyResultSetCount("SELECT publication_id FROM pool_publication", 0);
        verifyResultSetCount("SELECT publication_id FROM pool_publication_receipt", 0);
        verifyResultSetCount("SELECT tenant FROM pool_tenant_admission", 0);
        verifyResultSetCount("SELECT principal FROM pool_tenant_principal", 0);
    }

    @Override
    protected void dropAllTables()
    {
        jdbi.useHandle(handle -> {
            handle.execute("DROP TABLE IF EXISTS pool_tenant_principal");
            handle.execute("DROP TABLE IF EXISTS pool_publication_receipt");
            handle.execute("DROP TABLE IF EXISTS pool_publication");
            handle.execute("DROP TABLE IF EXISTS pool_tenant_admission");
            handle.execute("DROP TABLE IF EXISTS pool_failure_receipt");
            handle.execute("DROP TABLE IF EXISTS pool_member_certificate");
            handle.execute("DROP TABLE IF EXISTS pool_operation");
            handle.execute("DROP TABLE IF EXISTS transaction_rollout");
            handle.execute("DROP TABLE IF EXISTS transaction_admission");
            handle.execute("DROP TABLE IF EXISTS transaction_query_capability");
            handle.execute("DROP TABLE IF EXISTS transaction_query");
            handle.execute("DROP TABLE IF EXISTS transaction_binding");
            // These tables reference each other, so remove them in one statement.
            handle.execute("DROP TABLE IF EXISTS transaction_backend, pool, transaction_route");
        });
        super.dropAllTables();
    }
}
