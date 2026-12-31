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
package io.trino.gateway.ha.transaction;

import io.trino.gateway.ha.config.HaGatewayConfiguration;
import io.trino.gateway.ha.router.GatewayBackendManager;
import io.trino.gateway.ha.transaction.PoolStore.Guard;
import io.trino.gateway.ha.transaction.PoolStore.Member;
import io.trino.gateway.ha.transaction.PoolStore.PoolException;
import io.trino.gateway.ha.transaction.PoolStore.PoolSpec;
import io.trino.gateway.ha.transaction.PoolStore.Termination;
import io.trino.gateway.ha.transaction.PoolStore.ValidationReceipt;
import io.trino.gateway.ha.transaction.TransactionStore.ResponseObservation;
import org.jdbi.v3.core.Handle;
import org.jdbi.v3.core.Jdbi;
import org.jdbi.v3.core.statement.SqlLogger;
import org.jdbi.v3.core.statement.StatementContext;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.containers.JdbcDatabaseContainer;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static io.trino.gateway.ha.transaction.PoolStore.PoolErrorCode.POOL_APIMODE;
import static io.trino.gateway.ha.transaction.PoolStore.PoolErrorCode.POOL_EVIDENCE_REQUIRED;
import static io.trino.gateway.ha.transaction.PoolStore.PoolErrorCode.POOL_IDENTITY_CONFLICT;
import static io.trino.gateway.ha.transaction.PoolStore.PoolErrorCode.POOL_INTENT_CHANGED;
import static io.trino.gateway.ha.transaction.PoolStore.PoolErrorCode.POOL_IRREVERSIBLE;
import static io.trino.gateway.ha.transaction.PoolStore.PoolErrorCode.POOL_MEMBERSHIP_CHANGED;
import static io.trino.gateway.ha.transaction.PoolStore.PoolErrorCode.POOL_NOT_CERTIFIED;
import static io.trino.gateway.ha.transaction.PoolStore.PoolErrorCode.POOL_NOT_DRAINED;
import static io.trino.gateway.ha.transaction.PoolStore.PoolErrorCode.POOL_PHASE;
import static io.trino.gateway.ha.transaction.PoolStore.PoolErrorCode.POOL_PRINCIPAL_CONFLICT;
import static io.trino.gateway.ha.transaction.PoolStore.PoolErrorCode.POOL_PUBLICATION_BARRIER;
import static io.trino.gateway.ha.transaction.PoolStore.PoolErrorCode.POOL_RECEIPTS_INCOMPLETE;
import static io.trino.gateway.ha.transaction.PoolStore.PoolErrorCode.POOL_REPAIR_BUDGET;
import static io.trino.gateway.ha.transaction.PoolStore.PoolErrorCode.POOL_SERVING_FLOOR;
import static io.trino.gateway.ha.transaction.PoolStore.PoolErrorCode.POOL_STALE_EPOCH;
import static io.trino.gateway.ha.transaction.PoolStore.PoolErrorCode.POOL_STALE_GENERATION;
import static io.trino.gateway.ha.transaction.PoolStore.PoolErrorCode.POOL_SURGE_BUDGET;
import static io.trino.gateway.ha.transaction.PoolStore.PoolErrorCode.POOL_VALIDATION;
import static io.trino.gateway.ha.transaction.PoolStore.PoolErrorCode.TENANT_IDENTITY_UNVERIFIED;
import static io.trino.gateway.ha.util.TestcontainersUtils.createPostgreSqlContainer;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;
import static org.mockito.Mockito.mock;

/// Pooled member lifecycle contract against a real PostgreSQL database.
/// <p>
/// {@code first} and {@code second} are independent store instances with their own connections,
/// standing in for two Gateway processes sharing one database. Concurrency assertions use both.
@TestInstance(PER_CLASS)
@Execution(SAME_THREAD)
@Isolated
class TestPoolStore
{
    private static final String POOL = "pool-a";
    private static final String CHECKS_HASH = "a".repeat(64);
    private static final String AUTH_FINGERPRINT = "b".repeat(64);
    private static final String PLAN_HASH = "c".repeat(64);
    private static final int FRESHNESS = 300;

    private final String schema = "pool_store_test_" + UUID.randomUUID().toString().replace("-", "");
    private JdbcDatabaseContainer<?> container;
    private Jdbi admin;
    private Jdbi database;
    private PoolStore first;
    private PoolStore second;
    private TransactionStore transactions;
    private boolean schemaCreated;
    private long epoch;
    private String fixtureUrl;
    private String fixtureUsername;
    private String fixturePassword;

    @BeforeAll
    void setupDatabase()
            throws IOException
    {
        String url = System.getenv("TX_STORE_TEST_JDBC_URL");
        String username;
        String password;
        if (url == null) {
            container = createPostgreSqlContainer();
            container.start();
            url = container.getJdbcUrl();
            username = container.getUsername();
            password = container.getPassword();
        }
        else {
            username = requireNonNull(System.getenv("TX_STORE_TEST_USERNAME"), "TX_STORE_TEST_USERNAME is required");
            password = System.getenv().getOrDefault("TX_STORE_TEST_PASSWORD", "");
        }
        admin = Jdbi.create(url, username, password);
        admin.useHandle(handle -> handle.execute("CREATE SCHEMA " + schema));
        schemaCreated = true;
        database = Jdbi.create(url + (url.contains("?") ? "&" : "?") + "currentSchema=" + schema, username, password);
        fixtureUrl = url + (url.contains("?") ? "&" : "?") + "currentSchema=" + schema;
        fixtureUsername = username;
        fixturePassword = password;
        for (String version : new String[] {
                "V9__transaction_awareness.sql", "V10__backend_incarnation_history.sql", "V11__query_capabilities.sql",
                "V12__drain_obligation_indexes.sql", "V13__cell_rollout_operations.sql", "V14__pool_member_lifecycle.sql",
                "V15__pool_tenant_principals.sql", "V19__pool_canary_lead.sql", "V20__affinity_tenant_admissions.sql",
        }) {
            try (var migration = requireNonNull(getClass().getResourceAsStream("/postgresql/" + version))) {
                String sql = new String(migration.readAllBytes(), StandardCharsets.UTF_8);
                database.useHandle(handle -> handle.createScript(sql).execute());
            }
        }
        first = new PoolStore(database);
        second = new PoolStore(database);
        transactions = new TransactionStore(database);
    }

    @AfterAll
    void cleanupDatabase()
    {
        try {
            if (schemaCreated) {
                admin.useHandle(handle -> handle.execute("DROP SCHEMA " + schema + " CASCADE"));
            }
        }
        finally {
            if (container != null) {
                container.close();
            }
        }
    }

    @BeforeEach
    void resetLedger()
    {
        database.useHandle(handle -> handle.execute(
                """
                TRUNCATE pool_tenant_principal, pool_publication_receipt, pool_publication, pool_tenant_admission, pool_failure_receipt,
                  pool_member_certificate, pool_operation, pool, transaction_rollout, transaction_route,
                  transaction_admission, transaction_query_capability, transaction_query, transaction_binding, transaction_backend
                """));
        epoch = 7;
        configure(3, 3, 1, 1);
    }

    // --------------------------------------------------------------------------------------------
    // Registration and certified activation
    // --------------------------------------------------------------------------------------------

    @Test
    void registrationCreatesAnUnroutableMemberThatCannotAdmitWork()
    {
        Member member = register("i-1");
        assertThat(member.phase()).isEqualTo("PREPARING");
        assertThat(member.eligible()).isFalse();
        assertThat(member.certifiedRevision()).isNull();
        assertThat(first.eligibleCandidates(POOL)).isEmpty();
        assertThatThrownBy(() -> transactions.admitPooledMember(POOL, "backend-i-1", "owner"))
                .isInstanceOfSatisfying(TransactionStore.StoreException.class,
                        failure -> assertThat(failure.code()).isEqualTo(TransactionStore.ErrorCode.NOT_ACTIVE));
    }

    @Test
    void committedPoolStepWithLostAcknowledgementReplaysItsReceipt()
    {
        AtomicInteger commits = new AtomicInteger();
        Jdbi flaky = Jdbi.create(() -> {
            Connection delegate = DriverManager.getConnection(fixtureUrl, fixtureUsername, fixturePassword);
            return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[] {Connection.class}, (_, method, args) -> {
                if (method.getName().equals("commit") && commits.incrementAndGet() == 1) {
                    delegate.commit();
                    throw new SQLException("synthetic acknowledgement loss", "08006");
                }
                try {
                    return method.invoke(delegate, args);
                }
                catch (InvocationTargetException e) {
                    throw e.getCause();
                }
            });
        });
        Guard guard = guard("op-lost-ack", "register");
        Member member = new PoolStore(flaky).registerMember(POOL, guard, registration("i-1"));
        assertThat(commits).hasValue(2);
        assertThat(second.registerMember(POOL, guard, registration("i-1"))).isEqualTo(member);
        long count = database.withHandle(handle -> handle.createQuery("SELECT count(*) FROM transaction_backend").mapTo(Long.class).one());
        assertThat(count).isEqualTo(1);
    }

    @Test
    void activationRequiresACertificateBoundToTheObservedProcessAndRevision()
    {
        Member member = register("i-1");
        assertThatThrownBy(() -> first.admitMember(
                POOL,
                "i-1",
                guard("op-a", "admit"),
                member.generation(),
                receipt("r-1", "i-1"),
                "node-i-1",
                "other",
                FRESHNESS))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_NOT_CERTIFIED));
        assertThatThrownBy(() -> first.admitMember(
                POOL,
                "i-1",
                guard("op-b", "admit"),
                member.generation(),
                receipt("r-other", "i-1"),
                "node-i-1",
                "coord-i-1",
                FRESHNESS))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_NOT_CERTIFIED));
        assertThatThrownBy(() -> first.admitMember(
                POOL,
                "i-1",
                guard("op-c", "admit"),
                member.generation(),
                new ValidationReceipt(CHECKS_HASH, "r-1", "a-1", "pod-i-1", "boot-other", "node-i-1", "coord-i-1", 4, List.of("image", "workers", "catalog-revision", "auth-revision")),
                "node-i-1",
                "coord-i-1",
                FRESHNESS))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_NOT_CERTIFIED));
        assertThat(first.member(POOL, "i-1").orElseThrow().phase()).isEqualTo("PREPARING");

        Member admitted = admit("i-1");
        assertThat(admitted.phase()).isEqualTo("ACTIVE");
        assertThat(admitted.eligible()).isTrue();
        assertThat(admitted.certifiedRevision()).isEqualTo("r-1");
        assertThat(admitted.generation()).isEqualTo(member.generation() + 1);
        assertThat(first.eligibleCandidates(POOL)).extracting(PoolStore.Candidate::instanceId).containsExactly("i-1");
    }

    @Test
    void aCertificateWithoutReadyWorkersCannotActivate()
    {
        Member member = register("i-1");
        assertThatThrownBy(() -> first.admitMember(
                POOL,
                "i-1",
                guard("op-a", "admit"),
                member.generation(),
                new ValidationReceipt(CHECKS_HASH, "r-1", "a-1", "pod-i-1", "boot-i-1", "node-i-1", "coord-i-1", 0, List.of("image", "workers", "catalog-revision", "auth-revision")),
                "node-i-1",
                "coord-i-1",
                FRESHNESS))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_NOT_CERTIFIED));
    }

    @Test
    void theOperatorChecksAreRecordedVerbatimForReadBack()
    {
        register("i-1");
        admit("i-1");
        List<String> recorded = database.withHandle(handle -> handle.createQuery(
                        "SELECT checks::text FROM pool_member_certificate WHERE config_revision = 'r-1'")
                .mapTo(String.class).list());
        assertThat(recorded).hasSize(1);
        assertThat(recorded.getFirst()).contains("catalog-revision").contains("workers");
    }

    // --------------------------------------------------------------------------------------------
    // Idempotent steps, epochs and generations
    // --------------------------------------------------------------------------------------------

    @Test
    void anIdenticalReplayReturnsTheRecordedResultAndAChangedIntentConflicts()
    {
        Member member = register("i-1");
        Member replay = first.registerMember(POOL, guard("op-i-1-register", "register"), registration("i-1"));
        assertThat(replay.replayed()).isTrue();
        assertThat(replay.incarnation()).isEqualTo(member.incarnation());
        assertThat(first.members(POOL)).hasSize(1);

        assertThatThrownBy(() -> second.registerMember(POOL, new Guard("op-i-1-register", "register", epoch, "d".repeat(64)), registration("i-2")))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_INTENT_CHANGED));
        assertThat(first.members(POOL)).hasSize(1);
    }

    @Test
    void aLostResponseIsResolvedByOperationReadBackRatherThanANewIdentity()
    {
        Member member = register("i-1");
        PoolStore.OperationHistory history = second.operationHistory(POOL, "op-i-1-register");
        assertThat(history.steps()).hasSize(1);
        assertThat(history.steps().getFirst().stepId()).isEqualTo("register");
        assertThat(history.steps().getFirst().result().path("incarnation").asText()).isEqualTo(member.incarnation().toString());
        assertThat(history.steps().getFirst().outcome()).isEqualTo("OK");
    }

    @Test
    void aStaleControllerEpochCannotMutateAndTakeoverIsExplicit()
    {
        Member member = register("i-1");
        long stale = epoch;
        epoch = 9;
        configure(3, 3, 1, 1);
        assertThatThrownBy(() -> second.drainMember(POOL, "i-1", new Guard("op-stale", "drain", stale, PLAN_HASH), member.generation()))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_STALE_EPOCH));
        assertThatThrownBy(() -> second.configurePool(POOL, new Guard("op-lower", "configure", 1, PLAN_HASH), new PoolSpec("POOLED", 3, 3, 1, 1, "r-1", false), false))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_STALE_EPOCH));
        assertThat(first.poolState(POOL).orElseThrow().controllerEpoch()).isEqualTo(9);
    }

    @Test
    void aStaleGenerationCannotDriveATransition()
    {
        register("i-1");
        Member active = admit("i-1");
        assertThatThrownBy(() -> second.drainMember(POOL, "i-1", guard("op-x", "drain"), active.generation() - 1))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_STALE_GENERATION));
        assertThat(first.member(POOL, "i-1").orElseThrow().phase()).isEqualTo("ACTIVE");
    }

    // --------------------------------------------------------------------------------------------
    // Serving floor, surge and repair budgets
    // --------------------------------------------------------------------------------------------

    @Test
    void bootstrapAdmissionIsNotBlockedByTheMinimumServingFloor()
    {
        serving("i-1");
        serving("i-2");
        PoolStore.PoolState state = first.poolState(POOL).orElseThrow();
        assertThat(state.servingMembers()).isEqualTo(2);
        assertThat(state.blocked()).contains("SERVING_BELOW_FLOOR");
        assertThat(serving("i-3").phase()).isEqualTo("ACTIVE");
        assertThat(first.poolState(POOL).orElseThrow().blocked()).doesNotContain("SERVING_BELOW_FLOOR");
    }

    @Test
    void aPlannedDrainCannotTakeThePoolBelowItsServingFloor()
    {
        configure(2, 3, 1, 1);
        serving("i-1");
        serving("i-2");
        serving("i-3");
        assertThat(drain(first, "i-1", "op-drain-1").phase()).isEqualTo("DRAINING");
        assertThatThrownBy(() -> drain(first, "i-2", "op-drain-2"))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_SERVING_FLOOR));
        assertThat(first.member(POOL, "i-2").orElseThrow().phase()).isEqualTo("ACTIVE");
    }

    @Test
    void twoConcurrentPlannedDrainsFromSeparateProcessesCannotSpendTheSameCapacity()
            throws Exception
    {
        configure(2, 3, 1, 1);
        serving("i-1");
        serving("i-2");
        serving("i-3");
        try (var executor = Executors.newFixedThreadPool(2)) {
            CountDownLatch barrier = new CountDownLatch(1);
            var attempts = List.of(
                            executor.submit(() -> attemptDrain(first, "i-1", "op-race-1", barrier)),
                            executor.submit(() -> attemptDrain(second, "i-2", "op-race-2", barrier)))
                    .stream().toList();
            barrier.countDown();
            int winners = 0;
            for (var attempt : attempts) {
                if (attempt.get(30, TimeUnit.SECONDS)) {
                    winners++;
                }
            }
            assertThat(winners).isEqualTo(1);
        }
        assertThat(first.poolState(POOL).orElseThrow().servingMembers()).isEqualTo(2);
    }

    @Test
    void registrationIsBoundedByTheSurgeBudget()
    {
        serving("i-1");
        serving("i-2");
        serving("i-3");
        assertThat(register("i-4").phase()).isEqualTo("PREPARING");
        assertThatThrownBy(() -> register("i-5"))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_SURGE_BUDGET));
    }

    @Test
    void oneRepairIsAllowedBeyondTheSurgeBudgetAndOnlyForAFailedMember()
    {
        serving("i-1");
        serving("i-2");
        serving("i-3");
        register("i-4");
        assertThatThrownBy(() -> register("i-repair-1", "r-1", "i-1"))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_REPAIR_BUDGET));
        suspect("i-1");
        Member repair = register("i-repair-1", "r-1", "i-1");
        assertThat(repair.repair()).isTrue();
        assertThat(repair.repairFor()).isEqualTo("i-1");
        suspect("i-2");
        assertThatThrownBy(() -> register("i-repair-2", "r-1", "i-2"))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_REPAIR_BUDGET));
        assertThat(first.poolState(POOL).orElseThrow().repairInUse()).isEqualTo(1);
    }

    @Test
    void finishedRepairsReleaseTheRepairBudget()
    {
        // A budget of one: every repair after the first is accepted only if the previous one was released.
        configure(3, 3, 1, 1);
        serving("i-1");
        serving("i-2");
        serving("i-3");
        for (int index = 1; index <= 3; index++) {
            String target = "i-" + index;
            String repair = "repair-" + index;
            suspect(target);
            register(repair, "r-1", target);
            admit(repair);
            // Serving, but its target still holds a live slot: the repair is in flight.
            assertThat(first.poolState(POOL).orElseThrow().repairInUse()).isEqualTo(1);
            drainAndRetire(target);
            // The target retired: the repair is an ordinary member now.
            assertThat(first.poolState(POOL).orElseThrow().repairInUse()).isZero();
        }
        assertThat(first.member(POOL, "repair-1").orElseThrow().repair()).isTrue();

        suspect("repair-1");
        Member next = register("repair-4", "r-1", "repair-1");
        assertThat(next.repair()).isTrue();
        assertThat(first.poolState(POOL).orElseThrow().repairInUse()).isEqualTo(1);
    }

    @Test
    void finishedRepairsCountTowardTheSurgeBudget()
    {
        configure(3, 3, 1, 1);
        serving("i-1");
        serving("i-2");
        serving("i-3");
        suspect("i-1");
        register("repair-1", "r-1", "i-1");
        admit("repair-1");
        drainAndRetire("i-1");
        // Three live members, all ordinary now: one surge registration fits, a second does not.
        assertThat(register("i-4").phase()).isEqualTo("PREPARING");
        assertThatThrownBy(() -> register("i-5"))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_SURGE_BUDGET));
    }

    @Test
    void aPreparingRepairStillChargesTheBudgetAfterItsTargetRetires()
    {
        configure(3, 3, 1, 1);
        serving("i-1");
        serving("i-2");
        serving("i-3");
        suspect("i-1");
        register("repair-1", "r-1", "i-1");
        drainAndRetire("i-1");
        assertThat(first.poolState(POOL).orElseThrow().repairInUse()).isEqualTo(1);
        suspect("i-2");
        assertThatThrownBy(() -> register("repair-2", "r-1", "i-2"))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_REPAIR_BUDGET));
    }

    @Test
    void aSuspectedMemberStillConsumesItsLiveComputeSlot()
    {
        serving("i-1");
        serving("i-2");
        serving("i-3");
        register("i-4");
        // Budget is full: three desired plus one surge. A failed probe is not absence, so suspecting
        // members must not silently free slots for unbounded non-repair registrations.
        suspect("i-1");
        suspect("i-2");
        assertThatThrownBy(() -> register("i-5"))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_SURGE_BUDGET));
        assertThat(first.poolState(POOL).orElseThrow().liveMembers()).isEqualTo(4);
        // Recovering capacity goes through the bounded repair budget, once.
        assertThat(register("i-repair-1", "r-1", "i-1").repair()).isTrue();
        assertThatThrownBy(() -> register("i-repair-2", "r-1", "i-2"))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_REPAIR_BUDGET));
    }

    @Test
    void repairsRestoreServingCapacityWithoutDiscardingDrainingWork()
    {
        configure(3, 3, 1, 3);
        for (String id : List.of("i-1", "i-2", "i-3", "i-4")) {
            serving(id);
            transactions.admitPooledMember(POOL, "backend-" + id, "owner");
            suspect(id);
            drain(first, id, "drain-" + id);
        }
        for (int index = 1; index <= 3; index++) {
            String id = "repair-" + index;
            register(id, "r-1", "i-" + index);
            admit(id);
        }
        PoolStore.PoolState restored = second.poolState(POOL).orElseThrow();
        assertThat(restored.servingMembers()).isEqualTo(3);
        assertThat(restored.repairInUse()).isEqualTo(3);
        assertThat(restored.counts().get("DRAINING")).isEqualTo(4);
        for (String id : List.of("i-1", "i-2", "i-3", "i-4")) {
            assertThat(first.obligations(POOL, id).orElseThrow().pendingRequests()).isEqualTo(1);
        }
        assertThatThrownBy(() -> register("extra-repair", "r-1", "i-4"))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_REPAIR_BUDGET));
    }

    @Test
    void repairRegistrationSurvivesTheTargetCompletingItsDrain()
    {
        for (String phase : List.of("DRAINING", "SEALED", "RETIRING", "RETIRED")) {
            resetLedger();
            serving("i-1");
            suspect("i-1");
            drain(first, "i-1", "drain-target");
            if (!phase.equals("DRAINING")) {
                seal("i-1");
            }
            if (phase.equals("RETIRING") || phase.equals("RETIRED")) {
                retire("i-1");
            }
            if (phase.equals("RETIRED")) {
                retired("i-1");
            }
            assertThat(register("repair", "r-1", "i-1").phase()).isEqualTo("PREPARING");
            assertThat(second.member(POOL, "i-1").orElseThrow().phase()).isEqualTo(phase);
        }
    }

    @Test
    void departingRepairsReserveCapacityAndReplayAfterTheDeficitCloses()
    {
        configure(1, 1, 1, 3);
        serving("i-1");
        suspect("i-1");
        drain(first, "i-1", "drain-target");
        serving("i-2");
        assertThatThrownBy(() -> register("repair", "r-1", "i-1"))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_REPAIR_BUDGET));
        suspect("i-2");
        drain(first, "i-2", "drain-second");
        Member preparing = register("repair", "r-1", "i-1");
        assertThatThrownBy(() -> register("extra", "r-1", "i-2"))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_REPAIR_BUDGET));
        admit("repair");
        Member replay = second.registerMember(POOL, guard("op-repair-register", "register"), registration("repair", "r-1", "i-1"));
        assertThat(replay.replayed()).isTrue();
        assertThat(replay.incarnation()).isEqualTo(preparing.incarnation());
    }

    @Test
    void concurrentRepairsCannotReplaceTheSameTargetTwice()
            throws Exception
    {
        configure(3, 3, 1, 3);
        serving("i-1");
        suspect("i-1");
        CountDownLatch start = new CountDownLatch(1);
        try (var executor = Executors.newFixedThreadPool(2)) {
            var attempts = List.of(first, second).stream().map(store -> executor.submit(() -> {
                start.await();
                String id = store == first ? "repair-a" : "repair-b";
                try {
                    store.registerMember(POOL, guard("register-" + id, "register"), registration(id, "r-1", "i-1"));
                    return true;
                }
                catch (PoolException failure) {
                    assertThat(failure.code()).isEqualTo(POOL_REPAIR_BUDGET);
                    return false;
                }
            })).toList();
            start.countDown();
            int accepted = 0;
            for (var attempt : attempts) {
                if (attempt.get(30, TimeUnit.SECONDS)) {
                    accepted++;
                }
            }
            assertThat(accepted).isEqualTo(1);
        }
        assertThat(first.poolState(POOL).orElseThrow().repairInUse()).isEqualTo(1);
    }

    @Test
    void aProvenLostMemberStopsConsumingItsSlotButASuspectedOneDoesNot()
    {
        configure(1, 1, 0, 0);
        serving("i-1");
        assertThatThrownBy(() -> register("i-2"))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_SURGE_BUDGET));
        suspect("i-1");
        assertThatThrownBy(() -> register("i-2"))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_SURGE_BUDGET));
        lost("i-1");
        assertThat(register("i-2").phase()).isEqualTo("PREPARING");
    }

    // --------------------------------------------------------------------------------------------
    // Canary lane
    // --------------------------------------------------------------------------------------------

    @Test
    void leadSurgeAndCanaryRevisionRoundTripAndDefaultToNothing()
    {
        PoolStore.PoolState defaults = first.poolState(POOL).orElseThrow();
        assertThat(defaults.leadSurge()).isZero();
        assertThat(defaults.canaryRevision()).isEmpty();

        PoolSpec spec = new PoolSpec("POOLED", 3, 3, 1, 1, "r-1", false, 2, "r-2");
        PoolStore.PoolState configured = first.configurePool(POOL, guard("op-canary", "configure"), spec, false);
        assertThat(configured.leadSurge()).isEqualTo(2);
        assertThat(configured.canaryRevision()).isEqualTo("r-2");
        PoolStore.PoolState read = second.poolState(POOL).orElseThrow();
        assertThat(read.leadSurge()).isEqualTo(2);
        assertThat(read.canaryRevision()).isEqualTo("r-2");
        assertThat(second.routing(POOL).canaryRevision()).isEqualTo("r-2");

        PoolStore.PoolState replay = second.configurePool(POOL, guard("op-canary", "configure"), spec, false);
        assertThat(replay.replayed()).isTrue();
        assertThat(replay.leadSurge()).isEqualTo(2);
        assertThat(replay.canaryRevision()).isEqualTo("r-2");

        // A result recorded before these fields existed can still be replayed.
        database.useHandle(handle -> handle.execute(
                "UPDATE pool_operation SET result = (result::jsonb - 'leadSurge' - 'leadInUse' - 'canaryServing' - 'canaryRevision')::json WHERE operation_id = 'op-canary'"));
        PoolStore.PoolState olderReplay = second.configurePool(POOL, guard("op-canary", "configure"), spec, false);
        assertThat(olderReplay.leadSurge()).isZero();
        assertThat(olderReplay.canaryRevision()).isEmpty();

        // A spec that omits both fields clears them.
        PoolStore.PoolState cleared = first.configurePool(POOL, guard("op-cleared", "configure"), new PoolSpec("POOLED", 3, 3, 1, 1, "r-1", false), false);
        assertThat(cleared.leadSurge()).isZero();
        assertThat(cleared.canaryRevision()).isEmpty();
        assertThat(second.routing(POOL).canaryRevision()).isEmpty();
    }

    @Test
    void anInvalidLeadSurgeOrCanaryRevisionIsRefusedAndAppliesNothing()
    {
        List<PoolSpec> invalid = List.of(
                new PoolSpec("POOLED", 3, 3, 1, 1, "r-1", false, -1, "r-2"),
                new PoolSpec("POOLED", 3, 3, 1, 1, "r-1", false, 101, "r-2"),
                new PoolSpec("POOLED", 3, 3, 1, 1, "r-1", false, 1, "r".repeat(129)),
                new PoolSpec("POOLED", 3, 3, 1, 1, "r-1", false, 1, "r\n2"));
        for (PoolSpec spec : invalid) {
            assertThatThrownBy(() -> first.configurePool(POOL, guard("op-invalid-" + invalid.indexOf(spec), "configure"), spec, false))
                    .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_VALIDATION));
        }
        PoolStore.PoolState state = first.poolState(POOL).orElseThrow();
        assertThat(state.leadSurge()).isZero();
        assertThat(state.canaryRevision()).isEmpty();
    }

    @Test
    void aLeadIsAcceptedWhenTheMainSurgeCapIsFull()
    {
        configureCanary("r-2", 1);
        serving("i-1");
        serving("i-2");
        serving("i-3");
        register("i-4");
        assertThatThrownBy(() -> register("i-5"))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_SURGE_BUDGET));

        Member lead = registerLead("lead-1", "r-2");
        assertThat(lead.phase()).isEqualTo("PREPARING");
        // The lead takes no main-pool slot: the main cap is as full as before.
        PoolStore.PoolState state = first.poolState(POOL).orElseThrow();
        assertThat(state.liveMembers()).isEqualTo(4);
        assertThat(state.surgeInUse()).isEqualTo(1);
        assertThat(state.leadInUse()).isEqualTo(1);
        assertThatThrownBy(() -> register("i-5"))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_SURGE_BUDGET));
    }

    @Test
    void leadsDoNotSpendTheMainSurgeBudget()
    {
        configureCanary("r-2", 2);
        registerLead("lead-1", "r-2");
        registerLead("lead-2", "r-2");
        serving("i-1");
        serving("i-2");
        serving("i-3");
        register("i-4");
        assertThatThrownBy(() -> register("i-5"))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_SURGE_BUDGET));
    }

    @Test
    void leadsAreLimitedToTheLeadSurgeAndTheirSlotsFreeWhenTheyLeave()
    {
        configureCanary("r-2", 1);
        lead("lead-1", "r-2");
        assertThatThrownBy(() -> registerLead("lead-2", "r-2"))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_SURGE_BUDGET));
        // A suspected lead still occupies its slot, as a suspected member does.
        suspect("lead-1");
        assertThatThrownBy(() -> registerLead("lead-2", "r-2"))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_SURGE_BUDGET));
        lost("lead-1");
        assertThat(registerLead("lead-2", "r-2").phase()).isEqualTo("PREPARING");
    }

    @Test
    void aLeadMustCarryTheCanaryRevisionAndHaveALeadSlot()
    {
        configureCanary("r-2", 1);
        assertThatThrownBy(() -> registerLead("lead-old", "r-1"))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_VALIDATION))
                .hasMessageContaining("canary revision");
        // Only a full set of slots is a budget error.
        registerLead("lead-1", "r-2");
        assertThatThrownBy(() -> registerLead("lead-2", "r-2"))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_SURGE_BUDGET));
        // A pool without a canary takes no lead, not even one with an empty revision.
        configureCanary("", 1);
        assertThatThrownBy(() -> registerLead("lead-none", ""))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_VALIDATION))
                .hasMessageContaining("canaryRevision is empty");
        configureCanary("r-2", 0);
        assertThatThrownBy(() -> registerLead("lead-zero", "r-2"))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_VALIDATION))
                .hasMessageContaining("no lead slots");
    }

    @Test
    void concurrentLeadRegistrationsCannotExceedTheLeadSurge()
            throws Exception
    {
        configureCanary("r-2", 1);
        CountDownLatch start = new CountDownLatch(1);
        try (var executor = Executors.newFixedThreadPool(2)) {
            var attempts = List.of(first, second).stream().map(store -> executor.submit(() -> {
                start.await();
                String id = store == first ? "lead-a" : "lead-b";
                try {
                    store.registerMember(POOL, guard("register-" + id, "register"), registration(id, "r-2", null, true));
                    return true;
                }
                catch (PoolException failure) {
                    assertThat(failure.code()).isEqualTo(POOL_SURGE_BUDGET);
                    return false;
                }
            })).toList();
            start.countDown();
            int accepted = 0;
            for (var attempt : attempts) {
                if (attempt.get(30, TimeUnit.SECONDS)) {
                    accepted++;
                }
            }
            assertThat(accepted).isEqualTo(1);
        }
        assertThat(first.poolState(POOL).orElseThrow().leadInUse()).isEqualTo(1);
    }

    @Test
    void aMainMemberCannotRunTheCanaryRevision()
    {
        configureCanary("r-2", 1);
        serving("i-1");
        assertThatThrownBy(() -> register("main", "r-2", null))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_VALIDATION))
                .hasMessageContaining("lead:true");
        // The repair path is covered too.
        suspect("i-1");
        assertThatThrownBy(() -> register("repair", "r-2", "i-1"))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_VALIDATION))
                .hasMessageContaining("lead:true");
        assertThat(register("repair", "r-1", "i-1").repair()).isTrue();
        assertThat(registerLead("lead-1", "r-2").lead()).isTrue();

        // Once the canary build is the desired revision, it is a normal revision again.
        first.configurePool(POOL, guard("op-promoted", "configure"), new PoolSpec("POOLED", 1, 3, 1, 1, "r-2", false, 1, "r-2"), false);
        assertThat(register("main", "r-2", null).lead()).isFalse();
    }

    @Test
    void aLeadCannotBeARepairAndNoRepairTargetsALead()
    {
        configureCanary("r-2", 1);
        serving("i-1");
        assertThatThrownBy(() -> first.registerMember(POOL, guard("op-lead-repair", "register"), registration("lead-repair", "r-2", "i-1", true)))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_VALIDATION));
        lead("lead-1", "r-2");
        suspect("lead-1");
        // A repair is exempt from the surge budget, so repairing a lead would add a free main member.
        assertThatThrownBy(() -> register("repair", "r-1", "lead-1"))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_REPAIR_BUDGET));
    }

    @Test
    void anActiveLeadNeverMasksARepairCapacityDeficit()
    {
        configureCanary("r-2", 1);
        serving("i-1");
        serving("i-2");
        serving("i-3");
        lead("lead-1", "r-2");
        suspect("i-1");
        drain(first, "i-1", "drain-i-1");
        // Two main members serve and one is missing. The active lead must not make up the third.
        assertThat(register("repair", "r-1", "i-1").repair()).isTrue();
    }

    @Test
    void aLeadNeitherSatisfiesNorIsBlockedByTheServingFloor()
    {
        configureCanary("r-2", 1);
        serving("i-1");
        lead("lead-1", "r-2");
        // The pool is at its floor of one main member, and the lead does not add to it.
        assertThatThrownBy(() -> drain(first, "i-1", "drain-main"))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_SERVING_FLOOR));
        // The floor does not gate the lead either, so a superseded lead can leave at once.
        assertThat(drain(first, "lead-1", "drain-lead").phase()).isEqualTo("DRAINING");
        assertThat(first.poolState(POOL).orElseThrow().servingMembers()).isEqualTo(1);
    }

    @Test
    void aLeadDoesNotSatisfyThePublicationFloor()
    {
        configureCanary("r-2", 1);
        lead("lead-1", "r-2");
        long membership = first.poolState(POOL).orElseThrow().membershipGeneration();
        assertThatThrownBy(() -> first.openPublication(POOL, guard("op-lead-publication", "open"), "pub-lead", "org-1", "r-2", membership, PLAN_HASH))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_SERVING_FLOOR));
    }

    @Test
    void canaryServingCountsActiveMembersOnTheCanaryRevision()
    {
        serving("i-1");
        // A pool without a canary reports none, whatever its members run.
        assertThat(first.poolState(POOL).orElseThrow().canaryServing()).isZero();
        configureCanary("r-2", 1);
        registerLead("lead-1", "r-2");
        assertThat(first.poolState(POOL).orElseThrow().canaryServing()).isZero();
        admit("lead-1", "r-2");
        PoolStore.PoolState state = first.poolState(POOL).orElseThrow();
        assertThat(state.canaryServing()).isEqualTo(1);
        // It is information only: a healthy pool with a canary has no blocked reason.
        assertThat(state.blocked()).isEmpty();
        suspect("lead-1");
        assertThat(first.poolState(POOL).orElseThrow().canaryServing()).isZero();
    }

    @Test
    void leadsStayOutOfThePoolStateCounts()
    {
        configureCanary("r-2", 1);
        serving("i-1");
        lead("lead-1", "r-2");
        suspect("lead-1");
        PoolStore.PoolState state = first.poolState(POOL).orElseThrow();
        assertThat(state.servingMembers()).isEqualTo(1);
        assertThat(state.liveMembers()).isEqualTo(1);
        assertThat(state.counts().get("SUSPECT")).isZero();
        assertThat(state.blocked()).doesNotContain("SUSPECT_MEMBER");
        assertThat(state.leadInUse()).isEqualTo(1);
    }

    @Test
    void theLeadFlagRoundTripsOnMemberState()
    {
        configureCanary("r-2", 1);
        Member lead = registerLead("lead-1", "r-2");
        Member ordinary = register("i-1");
        assertThat(lead.lead()).isTrue();
        assertThat(ordinary.lead()).isFalse();
        assertThat(second.member(POOL, "lead-1").orElseThrow().lead()).isTrue();
        assertThat(second.members(POOL)).extracting(Member::instanceId, Member::lead)
                .containsExactlyInAnyOrder(tuple("lead-1", true), tuple("i-1", false));

        Member replay = second.registerMember(POOL, guard("op-lead-1-register", "register"), registration("lead-1", "r-2", null, true));
        assertThat(replay.replayed()).isTrue();
        assertThat(replay.lead()).isTrue();
        Member admitted = admit("lead-1", "r-2");
        assertThat(admitted.lead()).isTrue();
        assertThat(admitted.eligible()).isTrue();
    }

    @Test
    void anActiveLeadMustAcknowledgeBeforeAPublicationCommits()
    {
        configureCanary("r-2", 1);
        serving("i-1");
        serving("i-2");
        serving("i-3");
        // The lead runs the canary build, which is neither the main revision nor the publication target.
        lead("lead-1", "r-2");
        long membership = first.poolState(POOL).orElseThrow().membershipGeneration();
        PoolStore.Publication opened = first.openPublication(POOL, guard("op-lead-pub", "open"), "pub-lead", "org-1", "rev-2", membership, PLAN_HASH);
        assertThat(opened.requiredMembers()).containsExactly("i-1", "i-2", "i-3", "lead-1");
        for (String instance : List.of("i-1", "i-2", "i-3")) {
            receiptFor("pub-lead", instance, "rev-2");
        }
        assertThat(first.publication(POOL, "pub-lead").orElseThrow().missingMembers()).containsExactly("lead-1");
        assertThatThrownBy(() -> first.commitPublication(POOL, "pub-lead", guard("op-lead-pub", "commit"), membership))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_RECEIPTS_INCOMPLETE));
        // A receipt depends on the process and the target, not on the member's configuration revision.
        receiptFor("pub-lead", "lead-1", "rev-2");
        assertThat(first.commitPublication(POOL, "pub-lead", guard("op-lead-pub", "commit"), membership).phase()).isEqualTo("ADMITTED");
    }

    @Test
    void aCanaryLeadCanJoinWhileAPublicationIsOpenAndIsAcknowledgedExplicitly()
    {
        configureCanary("r-2", 1);
        serving("i-1");
        serving("i-2");
        serving("i-3");
        registerLead("lead-1", "r-2");
        long membership = first.poolState(POOL).orElseThrow().membershipGeneration();
        first.openPublication(POOL, guard("op-lead-pub", "open"), "pub-1", "org-1", "rev-2", membership, PLAN_HASH);

        // The lead cannot carry the target revision, so the barrier lets it join without a receipt.
        assertThat(admit("lead-1", "r-2").phase()).isEqualTo("ACTIVE");
        assertThat(first.publication(POOL, "pub-1").orElseThrow().receipts()).extracting(PoolStore.PublicationReceipt::instanceId).doesNotContain("lead-1");
        // The join changed the membership, so the open publication must be opened again, and the lead is listed as missing.
        assertThatThrownBy(() -> first.commitPublication(POOL, "pub-1", guard("op-lead-pub", "commit"), membership))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_MEMBERSHIP_CHANGED));
        assertThat(first.publication(POOL, "pub-1").orElseThrow().missingMembers()).contains("lead-1");
        first.abandonPublication(POOL, "pub-1", guard("op-lead-pub", "abandon"));

        long reopened = first.poolState(POOL).orElseThrow().membershipGeneration();
        first.openPublication(POOL, guard("op-lead-pub-2", "open"), "pub-2", "org-1", "rev-2", reopened, PLAN_HASH);
        for (String instance : List.of("i-1", "i-2", "i-3", "lead-1")) {
            receiptFor("pub-2", instance, "rev-2");
        }
        assertThat(first.commitPublication(POOL, "pub-2", guard("op-lead-pub-2", "commit"), reopened).phase()).isEqualTo("ADMITTED");
    }

    @Test
    void drainingALeadThatCannotAcknowledgeLetsTheReopenedPublicationCommitWithoutIt()
    {
        configureCanary("r-2", 1);
        serving("i-1");
        serving("i-2");
        serving("i-3");
        lead("lead-1", "r-2");
        long membership = first.poolState(POOL).orElseThrow().membershipGeneration();
        first.openPublication(POOL, guard("op-recover-1", "open"), "pub-1", "org-1", "rev-2", membership, PLAN_HASH);
        for (String instance : List.of("i-1", "i-2", "i-3")) {
            receiptFor("pub-1", instance, "rev-2");
        }
        // The lead never acknowledges, so the publication waits.
        assertThatThrownBy(() -> first.commitPublication(POOL, "pub-1", guard("op-recover-1", "commit"), membership))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_RECEIPTS_INCOMPLETE));
        assertThat(first.publication(POOL, "pub-1").orElseThrow().missingMembers()).containsExactly("lead-1");

        // The operator drains the lead. The floor does not apply to a lead, and the membership change ends the attempt.
        assertThat(drain(first, "lead-1", "drain-lead").phase()).isEqualTo("DRAINING");
        assertThatThrownBy(() -> first.commitPublication(POOL, "pub-1", guard("op-recover-1", "commit"), membership))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_MEMBERSHIP_CHANGED));
        first.abandonPublication(POOL, "pub-1", guard("op-recover-1", "abandon"));

        long reopened = first.poolState(POOL).orElseThrow().membershipGeneration();
        PoolStore.Publication second = first.openPublication(POOL, guard("op-recover-2", "open"), "pub-2", "org-1", "rev-2", reopened, PLAN_HASH);
        assertThat(second.requiredMembers()).containsExactly("i-1", "i-2", "i-3");
        for (String instance : List.of("i-1", "i-2", "i-3")) {
            receiptFor("pub-2", instance, "rev-2");
        }
        assertThat(first.commitPublication(POOL, "pub-2", guard("op-recover-2", "commit"), reopened).phase()).isEqualTo("ADMITTED");
    }

    @Test
    void aSuspectLeadDropsOutOfTheRequiredMembers()
    {
        configureCanary("r-2", 1);
        serving("i-1");
        serving("i-2");
        serving("i-3");
        lead("lead-1", "r-2");
        suspect("lead-1");
        long membership = first.poolState(POOL).orElseThrow().membershipGeneration();
        PoolStore.Publication opened = first.openPublication(POOL, guard("op-suspect-pub", "open"), "pub-1", "org-1", "rev-2", membership, PLAN_HASH);
        assertThat(opened.requiredMembers()).containsExactly("i-1", "i-2", "i-3");
        for (String instance : List.of("i-1", "i-2", "i-3")) {
            receiptFor("pub-1", instance, "rev-2");
        }
        assertThat(first.commitPublication(POOL, "pub-1", guard("op-suspect-pub", "commit"), membership).phase()).isEqualTo("ADMITTED");
    }

    @Test
    void drainingALeadWhileAPublicationIsOpenFailsTheCommit()
    {
        configureCanary("r-2", 1);
        serving("i-1");
        lead("lead-1", "r-2");
        long membership = first.poolState(POOL).orElseThrow().membershipGeneration();
        first.openPublication(POOL, guard("op-lead-pub", "open"), "pub-lead", "org-1", "rev-1", membership, PLAN_HASH);
        receiptFor("pub-lead", "i-1", "rev-1");
        receiptFor("pub-lead", "lead-1", "rev-1");
        drain(first, "lead-1", "drain-lead");
        assertThatThrownBy(() -> first.commitPublication(POOL, "pub-lead", guard("op-lead-pub", "commit"), membership))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_MEMBERSHIP_CHANGED));
    }

    @Test
    void aStepResultRecordedBeforeLeadsExistedDecodesWithDefaults()
    {
        first.configurePool(POOL, guard("op-old-configure", "configure"), new PoolSpec("POOLED", 3, 3, 1, 1, "r-1", false), false);
        first.registerMember(POOL, guard("op-old-register", "register"), registration("i-1"));
        // The fields a replica from before the lead model did not record.
        boolean stateHasFields = database.withHandle(handle -> handle.createQuery(
                        "SELECT jsonb_exists(result, 'leadSurge') AND jsonb_exists(result, 'leadInUse') AND jsonb_exists(result, 'canaryServing') AND jsonb_exists(result, 'canaryRevision') FROM pool_operation WHERE operation_id = 'op-old-configure'")
                .mapTo(Boolean.class).one());
        boolean memberHasField = database.withHandle(handle -> handle.createQuery(
                        "SELECT jsonb_exists(result, 'lead') FROM pool_operation WHERE operation_id = 'op-old-register'")
                .mapTo(Boolean.class).one());
        assertThat(stateHasFields).isTrue();
        assertThat(memberHasField).isTrue();
        database.useHandle(handle -> {
            handle.execute("UPDATE pool_operation SET result = result - 'leadSurge' - 'leadInUse' - 'canaryServing' - 'canaryRevision' WHERE operation_id = 'op-old-configure'");
            handle.execute("UPDATE pool_operation SET result = result - 'lead' WHERE operation_id = 'op-old-register'");
        });

        PoolStore.PoolState state = second.configurePool(POOL, guard("op-old-configure", "configure"), new PoolSpec("POOLED", 3, 3, 1, 1, "r-1", false), false);
        assertThat(state.replayed()).isTrue();
        assertThat(state.leadSurge()).isZero();
        assertThat(state.leadInUse()).isZero();
        assertThat(state.canaryServing()).isZero();
        assertThat(state.canaryRevision()).isEmpty();
        Member member = second.registerMember(POOL, guard("op-old-register", "register"), registration("i-1"));
        assertThat(member.replayed()).isTrue();
        assertThat(member.lead()).isFalse();
    }

    @Test
    void anEqualEpochControllerCannotTakeAuthorityFromTheRecordedOwner()
    {
        first.configurePool(
                POOL,
                new Guard("op-own", "configure", epoch, PLAN_HASH, "controller-a"),
                new PoolSpec("POOLED", 1, 3, 1, 1, "r-1", false),
                false);
        // Same epoch, different controller: refused, so two controllers cannot both act at epoch N.
        assertThatThrownBy(() -> second.configurePool(
                POOL,
                new Guard("op-steal", "configure", epoch, PLAN_HASH, "controller-b"),
                new PoolSpec("POOLED", 2, 3, 1, 1, "r-1", false),
                false))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_STALE_EPOCH));
        assertThatThrownBy(() -> second.registerMember(POOL, new Guard("op-steal-member", "register", epoch, PLAN_HASH, "controller-b"), registration("i-1")))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_STALE_EPOCH));
        // The recorded owner still works, and an explicit takeover raises the epoch.
        assertThatCode(() -> first.registerMember(POOL, new Guard("op-own-member", "register", epoch, PLAN_HASH, "controller-a"), registration("i-1")))
                .doesNotThrowAnyException();
        second.configurePool(
                POOL,
                new Guard("op-takeover", "configure", epoch + 1, PLAN_HASH, "controller-b"),
                new PoolSpec("POOLED", 1, 3, 1, 1, "r-1", false),
                false);
        assertThat(first.poolState(POOL).orElseThrow().controllerEpoch()).isEqualTo(epoch + 1);
        assertThatThrownBy(() -> first.registerMember(POOL, new Guard("op-old-owner", "register", epoch, PLAN_HASH, "controller-a"), registration("i-2")))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_STALE_EPOCH));
    }

    @Test
    void aRecordedStepResolvesAfterAnotherControllerTakesAuthority()
    {
        // The intent hash excludes the authority envelope on purpose, so the next leader reissuing the
        // same step resolves what its predecessor committed instead of conflicting with it forever.
        Member member = first.registerMember(POOL, new Guard("op-resume", "register", epoch, PLAN_HASH, "controller-a"), registration("i-1"));
        epoch = epoch + 1;
        second.configurePool(
                POOL,
                new Guard("op-takeover", "configure", epoch, PLAN_HASH, "controller-b"),
                new PoolSpec("POOLED", 3, 3, 1, 1, "r-1", false),
                false);

        Member replay = second.registerMember(POOL, new Guard("op-resume", "register", epoch, PLAN_HASH, "controller-b"), registration("i-1"));
        assertThat(replay.replayed()).isTrue();
        assertThat(replay.incarnation()).isEqualTo(member.incarnation());
        assertThat(first.members(POOL)).hasSize(1);

        // The old controller can still read back its own committed step, but cannot apply anything new.
        Member staleReplay = first.registerMember(POOL, new Guard("op-resume", "register", epoch - 1, PLAN_HASH, "controller-a"), registration("i-1"));
        assertThat(staleReplay.replayed()).isTrue();
        assertThatThrownBy(() -> first.registerMember(POOL, new Guard("op-stale-new", "register", epoch - 1, PLAN_HASH, "controller-a"), registration("i-2")))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_STALE_EPOCH));
        // A changed intent under a recorded step identity is still a conflict, whoever presents it.
        assertThatThrownBy(() -> second.registerMember(POOL, new Guard("op-resume", "register", epoch, "d".repeat(64), "controller-b"), registration("i-3")))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_INTENT_CHANGED));
    }

    @Test
    void aConfigurationStepResolvesOnlyForTheAuthorityThatRecordedIt()
    {
        first.configurePool(
                POOL,
                new Guard("op-cfg", "configure", epoch, PLAN_HASH, "controller-a"),
                new PoolSpec("POOLED", 2, 3, 1, 1, "r-1", false),
                false);
        assertThat(first.poolState(POOL).orElseThrow().minServing()).isEqualTo(2);

        // The same controller retrying its own call resolves to the recorded result.
        PoolStore.PoolState replay = first.configurePool(
                POOL,
                new Guard("op-cfg", "configure", epoch, PLAN_HASH, "controller-a"),
                new PoolSpec("POOLED", 2, 3, 1, 1, "r-1", false),
                false);
        assertThat(replay.replayed()).isTrue();
        assertThat(replay.controllerEpoch()).isEqualTo(epoch);

        // Reissued under a different authority it must NOT resolve: returning the earlier result would
        // report an epoch that was never acquired. Taking authority needs its own step identity.
        assertThatThrownBy(() -> second.configurePool(
                POOL,
                new Guard("op-cfg", "configure", epoch + 5, PLAN_HASH, "controller-b"),
                new PoolSpec("POOLED", 2, 3, 1, 1, "r-1", false),
                false))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_INTENT_CHANGED));
        assertThat(first.poolState(POOL).orElseThrow().controllerEpoch()).isEqualTo(epoch);

        // With its own step identity the takeover applies, and the new epoch is real.
        PoolStore.PoolState taken = second.configurePool(
                POOL,
                new Guard("op-cfg-takeover", "configure", epoch + 5, PLAN_HASH, "controller-b"),
                new PoolSpec("POOLED", 2, 3, 1, 1, "r-1", false),
                false);
        assertThat(taken.replayed()).isFalse();
        assertThat(taken.controllerEpoch()).isEqualTo(epoch + 5);
    }

    // --------------------------------------------------------------------------------------------
    // Authoritative principal mapping
    // --------------------------------------------------------------------------------------------

    @Test
    void serviceGrantsUsePreviouslyPublishedRootBinding()
    {
        first.configurePool(POOL, guard("op-service-gate", "configure"), new PoolSpec("POOLED", 3, 3, 1, 1, "r-1", true), true);
        serving("i-1");
        serving("i-2");
        serving("i-3");
        first.publishTenantPrincipals(POOL, "org-unrelated", guard("op-root-binding", "principals"), "rev-1", List.of("warehouse-one", "warehouse-one.svc_reporter"));
        long membership = first.poolState(POOL).orElseThrow().membershipGeneration();
        first.openPublication(POOL, guard("op-root-publication", "open"), "pub-root", "org-unrelated", "rev-1", membership, PLAN_HASH);
        receiptFor("pub-root", "i-1", "rev-1");
        receiptFor("pub-root", "i-2", "rev-1");
        receiptFor("pub-root", "i-3", "rev-1");
        first.commitPublication(POOL, "pub-root", guard("op-root-publication", "commit"), membership);
        assertThatCode(() -> transactions.admitPooledMember(
                POOL,
                "backend-i-1",
                "owner",
                new TransactionStore.TenantGate("warehouse-one.svc_" + "a".repeat(24)))).doesNotThrowAnyException();
    }

    private record LegacyTenantAdmission(
            int protocolVersion,
            String poolId,
            String tenant,
            String state,
            String admittedRevision,
            String publicationId,
            String principalRevision,
            int principalCount,
            String principalsHash,
            List<String> principals,
            boolean replayed) {}

    @Test
    void recordedPrincipalPublicationCanBeDecodedByAnOldReplica()
            throws Exception
    {
        first.publishTenantPrincipals(POOL, "org-1", guard("op-legacy-step", "principals"), "rev-1", List.of("warehouse-one"));
        String recorded = database.withHandle(handle -> handle.createQuery("SELECT result::text FROM pool_operation WHERE operation_id = 'op-legacy-step'").mapTo(String.class).one());
        LegacyTenantAdmission decoded = new ObjectMapper().readValue(recorded, LegacyTenantAdmission.class);
        assertThat(decoded.principalRevision()).isEqualTo("rev-1");
        assertThat(second.publishTenantPrincipals(POOL, "org-1", guard("op-legacy-step", "principals"), "rev-1", List.of("warehouse-one")).replayed()).isTrue();
    }

    @Test
    void serviceCredentialsUseExistingPublicationAndAdmission()
            throws Exception
    {
        first.configurePool(POOL, guard("op-service-gate", "configure"), new PoolSpec("POOLED", 3, 3, 1, 1, "r-1", true), true);
        serving("i-1");
        serving("i-2");
        serving("i-3");
        PoolLifecycleService service = new PoolLifecycleService(
                new HaGatewayConfiguration(),
                database,
                mock(TransactionAwarenessService.class),
                mock(GatewayBackendManager.class),
                mock(TransactionLifecycleStats.class));
        ObjectMapper json = new ObjectMapper();
        PoolStore.TenantAdmission published = service.publishTenantPrincipals(POOL, "org-1", json.readTree(
                """
                {"operationId":"op-service-publish","stepId":"principals","controllerEpoch":7,
                 "revision":"rev-1","principals":["warehouse-one","warehouse-one.svc_reporter"]}
                """));
        assertThat(json.valueToTree(published).has("service_principal_prefix")).isFalse();
        assertThatThrownBy(() -> transactions.admitPooledMember(
                POOL,
                "backend-i-1",
                "owner",
                new TransactionStore.TenantGate("warehouse-one.svc_" + "a".repeat(24))))
                .isInstanceOfSatisfying(TransactionStore.StoreException.class, failure -> assertThat(failure.code()).isEqualTo(TransactionStore.ErrorCode.TENANT_NOT_ADMITTED));
        long membership = first.poolState(POOL).orElseThrow().membershipGeneration();
        first.openPublication(POOL, guard("op-service-publication", "open"), "pub-service", "org-1", "rev-1", membership, PLAN_HASH);
        receiptFor("pub-service", "i-1", "rev-1");
        receiptFor("pub-service", "i-2", "rev-1");
        receiptFor("pub-service", "i-3", "rev-1");
        first.commitPublication(POOL, "pub-service", guard("op-service-publication", "commit"), membership);
        assertThatCode(() -> transactions.admitPooledMember(
                POOL,
                "backend-i-1",
                "owner",
                new TransactionStore.TenantGate("warehouse-one.svc_" + "a".repeat(24)))).doesNotThrowAnyException();
        assertThatCode(() -> transactions.admitPooledMember(
                POOL, "backend-i-1", "owner", new TransactionStore.TenantGate("warehouse-one.svc_reporter"))).doesNotThrowAnyException();
        for (String principal : List.of(
                "warehouse-one.svc_" + "a".repeat(23),
                "warehouse-one.svc_" + "a".repeat(25),
                "warehouse-one.svc_" + "A".repeat(24),
                "warehouse-one.alice",
                "warehouse-two.svc_" + "a".repeat(24),
                "svc_" + "a".repeat(24))) {
            assertThatThrownBy(() -> transactions.admitPooledMember(POOL, "backend-i-1", "owner", new TransactionStore.TenantGate(principal)))
                    .isInstanceOfSatisfying(TransactionStore.StoreException.class, failure -> assertThat(failure.code()).isEqualTo(TransactionStore.ErrorCode.TENANT_NOT_ADMITTED));
        }
        second.revokeTenant(POOL, "org-1", guard("op-service-revoke", "revoke"), "test revocation");
        assertThatThrownBy(() -> transactions.admitPooledMember(
                POOL,
                "backend-i-1",
                "owner",
                new TransactionStore.TenantGate("warehouse-one.svc_" + "a".repeat(24))))
                .isInstanceOfSatisfying(TransactionStore.StoreException.class, failure -> assertThat(failure.code()).isEqualTo(TransactionStore.ErrorCode.TENANT_NOT_ADMITTED));
    }

    @Test
    void revokedTenantIsRejectedInsideAnOpenTransaction()
    {
        first.configurePool(POOL, guard("op-tx-gate", "configure"), new PoolSpec("POOLED", 3, 3, 1, 1, "r-1", true), true);
        serving("i-1");
        serving("i-2");
        serving("i-3");
        first.publishTenantPrincipals(POOL, "org-1", guard("op-tx-publish", "publish"), "rev-1", List.of("warehouse-one", "warehouse-one.alice"));
        admitServiceTenant("org-1", "rev-1");

        TransactionStore.TenantGate gate = new TransactionStore.TenantGate("warehouse-one.alice");
        TransactionStore.Admission start = transactions.admitPooledMember(POOL, "backend-i-1", "owner", gate);
        String txId = "00000000-0000-0000-0000-000000000099";
        transactions.recordResponse(start.id(), new ResponseObservation("20260918_120000_00099_abcde", txId, false, false, 120));

        // While admitted, an in-transaction statement with the tenant's gate succeeds.
        TransactionStore.Admission whileAdmitted = transactions.admitTransaction(txId, "owner", gate);
        assertThat(whileAdmitted.backend().name()).isEqualTo("backend-i-1");
        transactions.recordResponse(whileAdmitted.id(), new ResponseObservation("20260918_120000_00100_abcde", null, false, true, 0));

        // Missing gate fails closed when tenant admission is enabled.
        assertThatThrownBy(() -> transactions.admitTransaction(txId, "owner"))
                .isInstanceOfSatisfying(TransactionStore.StoreException.class, failure -> assertThat(failure.code()).isEqualTo(TransactionStore.ErrorCode.TENANT_NOT_ADMITTED));

        // After revocation, further statements inside the already-open transaction are rejected.
        second.revokeTenant(POOL, "org-1", guard("op-tx-revoke", "revoke"), "tenant revoked");
        assertThatThrownBy(() -> transactions.admitTransaction(txId, "owner", gate))
                .isInstanceOfSatisfying(TransactionStore.StoreException.class, failure -> assertThat(failure.code()).isEqualTo(TransactionStore.ErrorCode.TENANT_NOT_ADMITTED));
    }

    @Test
    void rootReplacementAndReplayKeepOneAtomicTenantMapping()
    {
        first.configurePool(POOL, guard("op-root-gate", "configure"), new PoolSpec("POOLED", 3, 3, 1, 1, "r-1", true), true);
        serving("i-1");
        serving("i-2");
        serving("i-3");
        first.publishTenantPrincipals(POOL, "org-1", guard("op-service-1", "publish"), "rev-1", List.of("warehouse-one"));
        assertThat(second.publishTenantPrincipals(POOL, "org-1", guard("op-service-1", "publish"), "rev-1", List.of("warehouse-one")).replayed()).isTrue();
        admitServiceTenant("org-1", "rev-1");
        first.publishTenantPrincipals(POOL, "org-1", guard("op-service-2", "publish"), "rev-2", List.of("warehouse-new"));
        assertThat(second.tenantAdmission(POOL, "org-1").orElseThrow().principals()).containsExactly("warehouse-new");
        assertThatThrownBy(() -> transactions.admitPooledMember(
                POOL, "backend-i-1", "owner", new TransactionStore.TenantGate("warehouse-one.svc_" + "a".repeat(24))))
                .isInstanceOfSatisfying(TransactionStore.StoreException.class, failure -> assertThat(failure.code()).isEqualTo(TransactionStore.ErrorCode.TENANT_NOT_ADMITTED));
    }

    @Test
    void serviceRootConflictsWithExactGrantMappingInEitherPublicationOrder()
    {
        first.configurePool(POOL, guard("op-conflict-gate", "configure"), new PoolSpec("POOLED", 3, 3, 1, 1, "r-1", true), true);
        serving("i-1");
        serving("i-2");
        serving("i-3");
        String grant = "warehouse-one.svc_" + "a".repeat(24);
        first.publishTenantPrincipals(POOL, "org-1", guard("op-root-1", "publish"), "rev-1", List.of("warehouse-one"));
        second.publishTenantPrincipals(POOL, "org-2", guard("op-exact-1", "publish"), "rev-1", List.of(grant));
        admitServiceTenant("org-1", "rev-1");
        admitServiceTenant("org-2", "rev-1");
        assertThatThrownBy(() -> transactions.admitPooledMember(POOL, "backend-i-1", "owner", new TransactionStore.TenantGate(grant)))
                .isInstanceOfSatisfying(TransactionStore.StoreException.class, failure -> assertThat(failure.code()).isEqualTo(TransactionStore.ErrorCode.TENANT_NOT_ADMITTED));
        String otherGrant = "warehouse-two.svc_" + "b".repeat(24);
        second.publishTenantPrincipals(POOL, "org-3", guard("op-exact-2", "publish"), "rev-1", List.of(otherGrant));
        first.publishTenantPrincipals(POOL, "org-4", guard("op-root-2", "publish"), "rev-1", List.of("warehouse-two"));
        admitServiceTenant("org-3", "rev-1");
        admitServiceTenant("org-4", "rev-1");
        assertThatThrownBy(() -> transactions.admitPooledMember(POOL, "backend-i-1", "owner", new TransactionStore.TenantGate(otherGrant)))
                .isInstanceOfSatisfying(TransactionStore.StoreException.class, failure -> assertThat(failure.code()).isEqualTo(TransactionStore.ErrorCode.TENANT_NOT_ADMITTED));
    }

    private void admitServiceTenant(String tenant, String revision)
    {
        long membership = first.poolState(POOL).orElseThrow().membershipGeneration();
        String publication = "pub-" + tenant;
        first.openPublication(POOL, guard("op-" + publication, "open"), publication, tenant, revision, membership, PLAN_HASH);
        for (String instance : List.of("i-1", "i-2", "i-3")) {
            first.recordPublicationReceipt(
                    POOL,
                    publication,
                    guard("op-" + publication, "receipt-" + instance),
                    instance,
                    "pod-" + instance,
                    "boot-" + instance,
                    revision,
                    AUTH_FINGERPRINT);
        }
        first.commitPublication(POOL, publication, guard("op-" + publication, "commit"), membership);
    }

    @Test
    void concurrentRootClaimsCannotAdmitTwoTenants()
            throws Exception
    {
        try (var executor = Executors.newFixedThreadPool(2)) {
            CountDownLatch start = new CountDownLatch(1);
            var firstClaim = executor.submit(() -> claimRoot(first, "org-1", start));
            var secondClaim = executor.submit(() -> claimRoot(second, "org-2", start));
            start.countDown();
            assertThat(List.of(firstClaim.get(10, TimeUnit.SECONDS), secondClaim.get(10, TimeUnit.SECONDS))).containsExactlyInAnyOrder(true, false);
        }
    }

    private boolean claimRoot(PoolStore store, String tenant, CountDownLatch start)
            throws InterruptedException
    {
        start.await();
        try {
            store.publishTenantPrincipals(POOL, tenant, guard("op-service-" + tenant, "publish"), "rev-1", List.of("warehouse-one"));
            return true;
        }
        catch (PoolException e) {
            assertThat(e.code()).isEqualTo(POOL_PRINCIPAL_CONFLICT);
            return false;
        }
    }

    @Test
    void serviceCredentialsRequireTheBoundedDatabaseNameGrammar()
    {
        first.configurePool(POOL, guard("op-grammar-gate", "configure"), new PoolSpec("POOLED", 3, 3, 1, 1, "r-1", true), true);
        serving("i-1");
        serving("i-2");
        serving("i-3");
        List<String> invalidRoots = List.of("Warehouse", "-warehouse", "warehouse-", "warehouse.child", "warehouse_1", "a".repeat(64));
        List<String> roots = new ArrayList<>(invalidRoots);
        roots.add("1");
        first.publishTenantPrincipals(POOL, "org-1", guard("op-grammar", "publish"), "rev-1", roots);
        admitServiceTenant("org-1", "rev-1");
        for (String root : invalidRoots) {
            assertThatThrownBy(() -> transactions.admitPooledMember(
                    POOL, "backend-i-1", "owner", new TransactionStore.TenantGate(root + ".svc_" + "a".repeat(24))))
                    .isInstanceOfSatisfying(TransactionStore.StoreException.class, failure -> assertThat(failure.code()).isEqualTo(TransactionStore.ErrorCode.TENANT_NOT_ADMITTED));
        }
        assertThatCode(() -> transactions.admitPooledMember(
                POOL, "backend-i-1", "owner", new TransactionStore.TenantGate("1.svc_" + "a".repeat(24)))).doesNotThrowAnyException();
    }

    @Test
    void aTenantsPrincipalSetIsPublishedWholeAndReadBack()
    {
        PoolStore.TenantAdmission published = first.publishTenantPrincipals(
                POOL,
                "org-1",
                guard("op-p1", "principals"),
                "rev-1",
                List.of("warehouse-one", "warehouse-one.alice", "warehouse-one.bob"));
        // A write result is recorded as an idempotent step, so it echoes the count and digest rather
        // than the set; the read path returns the set itself.
        assertThat(published.principalCount()).isEqualTo(3);
        assertThat(published.principals()).isEmpty();
        assertThat(published.principalRevision()).isEqualTo("rev-1");
        assertThat(published.state()).isEqualTo("PENDING");
        assertThat(first.tenantAdmission(POOL, "org-1").orElseThrow().principals())
                .containsExactly("warehouse-one", "warehouse-one.alice", "warehouse-one.bob");
        assertThat(first.tenantAdmission(POOL, "org-1").orElseThrow().principalsHash()).isEqualTo(published.principalsHash());

        // Republishing replaces the set: a removed login stops being dispatchable.
        PoolStore.TenantAdmission replaced = first.publishTenantPrincipals(
                POOL,
                "org-1",
                guard("op-p2", "principals"),
                "rev-2",
                List.of("warehouse-one", "warehouse-one.alice"));
        assertThat(replaced.principalCount()).isEqualTo(2);
        assertThat(replaced.principalRevision()).isEqualTo("rev-2");
        assertThat(second.tenantAdmission(POOL, "org-1").orElseThrow().principals())
                .containsExactly("warehouse-one", "warehouse-one.alice");
    }

    @Test
    void aTenantIdentifierUnrelatedToItsWarehouseNameIsHonoured()
    {
        // The tenant key is the controller's own identifier. It is not a prefix of any principal, and a
        // principal's leading label is not the tenant, so only the published mapping connects them.
        first.publishTenantPrincipals(
                POOL,
                "1f3a9c27-org",
                guard("op-p1", "principals"),
                "rev-1",
                List.of("warehouse-nine", "warehouse-nine.alice"));
        PoolStore.TenantAdmission admission = first.tenantAdmission(POOL, "1f3a9c27-org").orElseThrow();
        assertThat(admission.tenant()).isEqualTo("1f3a9c27-org");
        assertThat(admission.principals()).containsExactly("warehouse-nine", "warehouse-nine.alice");
    }

    @Test
    void aLargePrincipalSetIsPublishedWithoutHoldingThePoolLockPerPrincipal()
    {
        // The publication holds the same pool row lock that every query admission takes, so the number
        // of round trips must not grow with the tenant's login count. A realistic warehouse has one
        // bare login plus one per user.
        List<String> principals = new java.util.ArrayList<>();
        for (int warehouse = 0; warehouse < 500; warehouse++) {
            principals.add("warehouse-" + warehouse);
            for (int user = 0; user < 9; user++) {
                principals.add("warehouse-" + warehouse + ".user-" + user);
            }
        }
        // A duplicate must not become a second insert of the same key in one statement.
        principals.add("warehouse-0");
        assertThat(principals).hasSize(5001);

        java.util.List<String> executed = java.util.Collections.synchronizedList(new java.util.ArrayList<>());
        database.getConfig(org.jdbi.v3.core.statement.SqlStatements.class).setSqlLogger(
                new org.jdbi.v3.core.statement.SqlLogger()
                {
                    @Override
                    public void logAfterExecution(org.jdbi.v3.core.statement.StatementContext context)
                    {
                        executed.add(context.getRenderedSql() == null ? "" : context.getRenderedSql());
                    }
                });
        PoolStore.TenantAdmission published;
        try {
            published = first.publishTenantPrincipals(POOL, "org-1", guard("op-p1", "principals"), "rev-1", principals);
        }
        finally {
            database.getConfig(org.jdbi.v3.core.statement.SqlStatements.class)
                    .setSqlLogger(org.jdbi.v3.core.statement.SqlLogger.NOP_SQL_LOGGER);
        }

        long inserts = executed.stream().filter(sql -> sql.contains("INSERT INTO pool_tenant_principal")).count();
        assertThat(inserts).isEqualTo(1);
        // The whole publication, lock acquisition and read-back included, stays a fixed statement count.
        assertThat(executed).hasSizeLessThan(16);
        assertThat(published.principalCount()).isEqualTo(5000);
        assertThat(published.principalRevision()).isEqualTo("rev-1");
        // The recorded step result must stay bounded, so the write echoes a digest and the read path
        // returns the set. Both describe the same published mapping.
        PoolStore.TenantAdmission read = second.tenantAdmission(POOL, "org-1").orElseThrow();
        assertThat(read.principals()).hasSize(5000).contains("warehouse-0", "warehouse-499.user-8");
        assertThat(read.principalsHash()).isEqualTo(published.principalsHash());
        // Replaying the publication resolves from the recorded step instead of failing on its size.
        PoolStore.TenantAdmission replayed = second.publishTenantPrincipals(
                POOL, "org-1", guard("op-p1", "principals"), "rev-1", principals);
        assertThat(replayed.replayed()).isTrue();
        assertThat(replayed.principalsHash()).isEqualTo(published.principalsHash());

        // Replacement semantics are unchanged at this size: removed logins disappear, kept ones take the
        // new revision, and the set is exactly what was published last.
        PoolStore.TenantAdmission replaced = first.publishTenantPrincipals(
                POOL, "org-1", guard("op-p2", "principals"), "rev-2", List.of("warehouse-0", "warehouse-0.user-0", "warehouse-new"));
        assertThat(replaced.principalCount()).isEqualTo(3);
        assertThat(replaced.principalRevision()).isEqualTo("rev-2");
        assertThat(second.tenantAdmission(POOL, "org-1").orElseThrow().principals())
                .containsExactly("warehouse-0", "warehouse-0.user-0", "warehouse-new");
        // Publishing a set never admits the tenant.
        assertThat(replaced.state()).isEqualTo("PENDING");
    }

    @Test
    void aPrincipalWithABackslashOrNonAsciiBytesIsPublishedAndDigestedExactly()
    {
        // The coordinator's password store may legitimately hold either, so the digest must encode the
        // principal's bytes rather than interpret them. Escape-interpreting the text would fail the
        // whole publication for one permitted name.
        List<String> principals = List.of("alice\\smith", "domain\\\\user", "björn.müller", "warehouse-one");
        PoolStore.TenantAdmission published = first.publishTenantPrincipals(
                POOL, "org-1", guard("op-p1", "principals"), "rev-1", principals);
        assertThat(published.principalCount()).isEqualTo(4);
        assertThat(published.principalsHash()).hasSize(64);
        // The stored names keep their exact bytes.
        assertThat(second.tenantAdmission(POOL, "org-1").orElseThrow().principals())
                .containsExactlyInAnyOrderElementsOf(principals);
        // The digest is over the sorted names joined by a newline, encoded as UTF-8.
        String expected = database.withHandle(handle -> handle.createQuery(
                        "SELECT encode(sha256(convert_to(:joined, 'UTF8')), 'hex')")
                .bind("joined", String.join("\n", principals.stream().sorted().toList()))
                .mapTo(String.class).one());
        assertThat(published.principalsHash()).isEqualTo(expected);
        // A read of an unrelated tenant is unaffected and reports no digest at all.
        assertThat(first.tenantAdmission(POOL, "org-2")).isEmpty();
    }

    @Test
    void aPrincipalCannotBelongToTwoTenantsOfOnePool()
    {
        first.publishTenantPrincipals(POOL, "org-1", guard("op-p1", "principals"), "rev-1", List.of("warehouse-one"));
        assertThatThrownBy(() -> first.publishTenantPrincipals(POOL, "org-2", guard("op-p2", "principals"), "rev-1", List.of("warehouse-one")))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_PRINCIPAL_CONFLICT));
        assertThat(first.tenantAdmission(POOL, "org-1").orElseThrow().principals()).containsExactly("warehouse-one");
    }

    @Test
    void aPrincipalThatCouldNotReachAPasswordFileIsRefused()
    {
        // A name with a credential separator or a control character could never be projected into the
        // coordinator's password file, so publishing it would bind a principal that cannot authenticate.
        assertThatThrownBy(() -> first.publishTenantPrincipals(
                POOL,
                "org-1",
                guard("op-p1", "principals"),
                "rev-1",
                List.of("warehouse-one:injected")))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_VALIDATION));
        assertThatThrownBy(() -> first.publishTenantPrincipals(
                POOL,
                "org-1",
                guard("op-p2", "principals"),
                "rev-1",
                List.of("warehouse-one\nroot")))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_VALIDATION));
        assertThatThrownBy(() -> first.publishTenantPrincipals(POOL, "org-1", guard("op-p3", "principals"), "rev-1", List.of()))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_VALIDATION));
    }

    @Test
    void theSameStepIdentityInAnotherPoolIsNotAReplay()
    {
        register("i-1");
        database.useHandle(handle -> handle.execute("INSERT INTO transaction_route (routing_group) VALUES ('pool-b') ON CONFLICT DO NOTHING"));
        first.configurePool("pool-b", guard("op-configure-b", "configure"), new PoolSpec("POOLED", 1, 3, 1, 1, "r-1", false), false);
        Member other = first.registerMember("pool-b", guard("op-i-1-register", "register"),
                new PoolStore.MemberRegistration(
                        "i-1",
                        "backend-b-i-1",
                        "http://b-i-1.example.test",
                        "http://b-i-1.example.test",
                        "pod-b-i-1",
                        "boot-b-i-1",
                        "r-1",
                        null,
                        "node-b-i-1",
                        "coord-b-i-1"));
        assertThat(other.replayed()).isFalse();
        assertThat(other.poolId()).isEqualTo("pool-b");
        assertThat(first.member(POOL, "i-1").orElseThrow().incarnation()).isNotEqualTo(other.incarnation());
    }

    @Test
    void aStaleValidationReceiptCannotCertifyAMemberUntilItIsRevalidated()
    {
        Member member = register("i-1");
        // A first admission attempt records the operator's validation and then fails the process check.
        assertThatThrownBy(() -> first.admitMember(
                POOL,
                "i-1",
                guard("op-first-try", "admit"),
                member.generation(),
                receipt("r-1", "i-1"),
                "node-i-1",
                "wrong",
                FRESHNESS))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_NOT_CERTIFIED));
        // Age that recorded validation. Resending the identical receipt cannot re-date it.
        database.useHandle(handle -> handle.execute(
                "INSERT INTO pool_member_certificate (incarnation, config_revision, certificate_hash, auth_revision, pod_uid, boot_id,"
                        + " node_id, coordinator_id, ready_workers, checks, operation_id, issued_at)"
                        + " SELECT incarnation, 'r-1', '" + CHECKS_HASH + "', 'a-1', pod_uid, boot_id, node_id, coordinator_id, 4,"
                        + " '[\"image\"]'::jsonb, 'op-stale', clock_timestamp() - interval '2 hours'"
                        + " FROM transaction_backend WHERE instance_id = 'i-1'"
                        + " ON CONFLICT (incarnation, config_revision) DO UPDATE SET issued_at = clock_timestamp() - interval '2 hours'"));
        assertThatThrownBy(() -> first.admitMember(
                POOL,
                "i-1",
                guard("op-stale-admit", "admit"),
                member.generation(),
                receipt("r-1", "i-1"),
                "node-i-1",
                "coord-i-1",
                300))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_NOT_CERTIFIED));
        assertThat(first.member(POOL, "i-1").orElseThrow().phase()).isEqualTo("PREPARING");

        // Genuine revalidation carries different evidence, so it re-dates the record and certifies.
        ValidationReceipt revalidated = new ValidationReceipt(
                "d".repeat(64),
                "r-1",
                "a-1",
                "pod-i-1",
                "boot-i-1",
                "node-i-1",
                "coord-i-1",
                4,
                List.of("image", "workers", "catalog-revision", "auth-revision"));
        assertThat(first.admitMember(POOL, "i-1", guard("op-fresh-admit", "admit"), member.generation(), revalidated, "node-i-1", "coord-i-1", 300).phase())
                .isEqualTo("ACTIVE");
    }

    @Test
    void aReceiptMissingARequiredCheckCannotCertifyAMember()
    {
        Member member = register("i-1");
        ValidationReceipt partial = new ValidationReceipt(
                CHECKS_HASH,
                "r-1",
                "a-1",
                "pod-i-1",
                "boot-i-1",
                "node-i-1",
                "coord-i-1",
                4,
                List.of("image", "workers"));
        assertThatThrownBy(() -> first.admitMember(POOL, "i-1", guard("op-partial", "admit"), member.generation(), partial, "node-i-1", "coord-i-1", FRESHNESS))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_NOT_CERTIFIED));
        ValidationReceipt empty = new ValidationReceipt(CHECKS_HASH, "r-1", "a-1", "pod-i-1", "boot-i-1", "node-i-1", "coord-i-1", 4, List.of());
        assertThatThrownBy(() -> first.admitMember(POOL, "i-1", guard("op-empty", "admit"), member.generation(), empty, "node-i-1", "coord-i-1", FRESHNESS))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_NOT_CERTIFIED));
        assertThat(first.member(POOL, "i-1").orElseThrow().phase()).isEqualTo("PREPARING");
    }

    @Test
    void aReplacementWithANewIdentityIsNotBlockedByAnEarlierRetirement()
    {
        configure(1, 3, 1, 1);
        serving("i-keep");
        serving("i-1");
        drainAndRetire("i-1");
        // Permanent identity and endpoint uniqueness must not deadlock replacement: the operator names
        // every instance-scoped object, including the coordinator Service, after a never-reused
        // instance identity, so a replacement arrives with a new identity and a new endpoint.
        Member replacement = register("i-1-replacement");
        assertThat(replacement.phase()).isEqualTo("PREPARING");
        assertThat(admit("i-1-replacement").phase()).isEqualTo("ACTIVE");
    }

    @Test
    void aFailedMemberIsReplacedThroughTheRepairBudgetAfterFailureRetirement()
    {
        configure(1, 1, 0, 1);
        serving("i-1");
        suspect("i-1");
        lost("i-1");
        Member failureRetiring = retire("i-1");
        assertThat(failureRetiring.retirementKind()).isEqualTo("FAILED");
        retired("i-1");
        Member repair = register("i-2", "r-1", "i-1");
        assertThat(repair.repair()).isTrue();
        assertThat(admit("i-2").phase()).isEqualTo("ACTIVE");
        // The failure receipt and its outstanding obligations survive the replacement.
        assertThat(first.failureReceipt(POOL, "i-1").orElseThrow().evidence()).isEqualTo("PROCESS_TERMINATED");
    }

    // --------------------------------------------------------------------------------------------
    // Drain, seal and irreversible retirement
    // --------------------------------------------------------------------------------------------

    @Test
    void sealingRequiresEveryObligationToEndAndADrainKeepsBoundWorkAdmissible()
    {
        configure(1, 3, 1, 1);
        serving("i-keep");
        serving("i-1");
        TransactionStore.Admission admission = transactions.admitPooledMember(POOL, "backend-i-1", "owner");
        transactions.recordResponse(admission.id(), new ResponseObservation("20260918_120000_00001_abcde", "00000000-0000-0000-0000-000000000001", false, false, 120));
        drain(first, "i-1", "op-drain");

        assertThatThrownBy(() -> seal("i-1"))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_NOT_DRAINED));
        // New independent work stops, but a statement inside the bound transaction is still admitted.
        assertThatThrownBy(() -> transactions.admitPooledMember(POOL, "backend-i-1", "owner"))
                .isInstanceOfSatisfying(TransactionStore.StoreException.class,
                        failure -> assertThat(failure.code()).isEqualTo(TransactionStore.ErrorCode.NOT_ACTIVE));
        TransactionStore.Admission inTransaction = transactions.admitTransaction("00000000-0000-0000-0000-000000000001", "owner");
        assertThat(inTransaction.backend().name()).isEqualTo("backend-i-1");

        transactions.recordResponse(
                inTransaction.id(),
                new ResponseObservation("20260918_120000_00002_abcde", null, true, true, 0));
        transactions.recordResponse(
                transactions.admitQuery("20260918_120000_00001_abcde", Optional.of("owner"), Optional.empty()).id(),
                new ResponseObservation("20260918_120000_00001_abcde", null, false, true, 0));
        List<String> open = database.withHandle(handle -> handle.createQuery(
                "SELECT admission_id::text FROM transaction_admission WHERE state <> 'COMPLETE'").mapTo(String.class).list());
        assertThat(open).isEmpty();
        Member sealed = seal("i-1");
        assertThat(sealed.phase()).isEqualTo("SEALED");
        assertThat(sealed.drained()).isTrue();
        var observed = first.obligations(POOL, "i-1").orElseThrow();
        assertThat(observed.readyToSeal()).isEqualTo(sealed.readyToSeal()).isFalse();
        assertThat(observed.drained()).isEqualTo(sealed.drained()).isTrue();
        assertThat(observed.pendingRequests()).isEqualTo(sealed.pendingRequests()).isZero();
        assertThat(observed.openTransactions()).isEqualTo(sealed.openTransactions()).isZero();
        assertThat(observed.activeQueries()).isEqualTo(sealed.activeQueries()).isZero();
    }

    @Test
    void aRetirementClaimIsIrreversibleAndItsIdentitiesAreNeverReused()
    {
        configure(1, 3, 1, 1);
        serving("i-keep");
        serving("i-1");
        drain(first, "i-1", "op-drain");
        seal("i-1");
        Member retiring = retire("i-1");
        assertThat(retiring.phase()).isEqualTo("RETIRING");
        assertThat(retiring.retirementKind()).isEqualTo("DRAINED");

        long generation = retiring.generation();
        assertThatThrownBy(() -> second.drainMember(POOL, "i-1", guard("op-resume-drain", "drain"), generation))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_IRREVERSIBLE));
        assertThatThrownBy(() -> second.suspectMember(POOL, "i-1", guard("op-resume-suspect", "suspect"), generation, "probe"))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_IRREVERSIBLE));
        assertThatThrownBy(() -> second.admitMember(POOL, "i-1", guard("op-resume-admit", "admit"), generation, receipt("r-1", "i-1"), "node-i-1", "coord-i-1", FRESHNESS))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_IRREVERSIBLE));
        assertThatThrownBy(() -> second.retireMember(POOL, "i-1", guard("op-retire-again", "retire"), generation))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_IRREVERSIBLE));

        assertThat(retired("i-1").phase()).isEqualTo("RETIRED");
        // A fresh operation identity cannot resurrect the instance identity either.
        assertThatThrownBy(() -> first.registerMember(POOL, guard("op-reuse-instance", "register"), registration("i-1")))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_IDENTITY_CONFLICT));
        assertThatThrownBy(() -> first.registerMember(POOL, guard("op-reuse-endpoint", "register"),
                new PoolStore.MemberRegistration(
                        "i-9",
                        "backend-i-9",
                        "http://i-1.example.test",
                        "http://i-1.example.test",
                        "pod-i-9",
                        "boot-i-9",
                        "r-1",
                        null,
                        "node-i-9",
                        "coord-i-9")))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_IDENTITY_CONFLICT));
    }

    @Test
    void retirementCompletionRequiresAnExplicitResourceAbsenceAssertion()
    {
        configure(1, 3, 1, 1);
        serving("i-keep");
        serving("i-1");
        drain(first, "i-1", "op-drain");
        seal("i-1");
        Member retiring = retire("i-1");
        assertThatThrownBy(() -> first.retiredMember(POOL, "i-1", guard("op-no-assertion", "retired"), retiring.generation(), false))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_EVIDENCE_REQUIRED));
        assertThat(first.member(POOL, "i-1").orElseThrow().phase()).isEqualTo("RETIRING");
    }

    @Test
    void aNeverAdmittedCandidateCanRetireButAnAdmittingOneCannot()
    {
        configure(1, 3, 1, 1);
        register("i-1");
        assertThat(retire("i-1").phase()).isEqualTo("RETIRING");

        serving("i-2");
        transactions.admitPooledMember(POOL, "backend-i-2", "owner");
        Member member = first.member(POOL, "i-2").orElseThrow();
        assertThatThrownBy(() -> first.retireMember(POOL, "i-2", guard("op-retire-active", "retire"), member.generation()))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_PHASE));
    }

    // --------------------------------------------------------------------------------------------
    // Bounded failure recovery
    // --------------------------------------------------------------------------------------------

    @Test
    void lossNeedsEvidenceForTheExactIncarnationAndPreservesObligations()
    {
        configure(1, 3, 1, 1);
        serving("i-1");
        transactions.admitPooledMember(POOL, "backend-i-1", "owner");
        Member active = first.member(POOL, "i-1").orElseThrow();
        assertThatThrownBy(() -> first.lostMember(
                POOL,
                "i-1",
                guard("op-skip-suspect", "lost"),
                active.generation(),
                "PROCESS_TERMINATED",
                new Termination("pod-i-1", "boot-i-1", "node-i-1", "coord-i-1", "kubernetes-pod-absent", "now"),
                false,
                null))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_PHASE));

        Member suspected = suspect("i-1");
        assertThat(suspected.phase()).isEqualTo("SUSPECT");
        assertThatThrownBy(() -> transactions.admitPooledMember(POOL, "backend-i-1", "owner"))
                .isInstanceOfSatisfying(TransactionStore.StoreException.class,
                        failure -> assertThat(failure.code()).isEqualTo(TransactionStore.ErrorCode.NOT_ACTIVE));

        assertThatThrownBy(() -> first.lostMember(
                POOL,
                "i-1",
                guard("op-wrong-boot", "lost"),
                suspected.generation(),
                "PROCESS_TERMINATED",
                new Termination("pod-i-1", "boot-other", "node-i-1", "coord-i-1", "kubernetes-pod-absent", "now"),
                false,
                null))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_EVIDENCE_REQUIRED));
        assertThatThrownBy(() -> first.lostMember(
                POOL,
                "i-1",
                guard("op-no-evidence", "lost"),
                suspected.generation(),
                "PROCESS_TERMINATED",
                null,
                false,
                null))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_EVIDENCE_REQUIRED));

        Member declared = lost("i-1");
        assertThat(declared.phase()).isEqualTo("LOST");
        assertThat(declared.drained()).isFalse();
        assertThat(declared.pendingRequests()).isEqualTo(1);
        PoolStore.FailureReceipt receipt = first.failureReceipt(POOL, "i-1").orElseThrow();
        assertThat(receipt.evidence()).isEqualTo("PROCESS_TERMINATED");
        assertThat(receipt.outstandingAdmissions()).isEqualTo(1);

        Member failureRetiring = retire("i-1");
        assertThat(failureRetiring.retirementKind()).isEqualTo("FAILED");
        assertThat(failureRetiring.drained()).isFalse();
    }

    @Test
    void aPossiblyLiveProcessNeedsExplicitDestructiveAuthorization()
    {
        configure(1, 3, 1, 1);
        serving("i-1");
        Member suspected = suspect("i-1");
        assertThatThrownBy(() -> first.lostMember(
                POOL,
                "i-1",
                guard("op-partition", "lost"),
                suspected.generation(),
                "DESTRUCTIVE_OVERRIDE",
                null,
                false,
                "network partition"))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_EVIDENCE_REQUIRED));
        Member declared = first.lostMember(
                POOL,
                "i-1",
                guard("op-partition-authorized", "lost"),
                suspected.generation(),
                "DESTRUCTIVE_OVERRIDE",
                null,
                true,
                "operator authorized removal of a partitioned coordinator");
        assertThat(declared.phase()).isEqualTo("LOST");
        assertThat(first.failureReceipt(POOL, "i-1").orElseThrow().evidence()).isEqualTo("DESTRUCTIVE_OVERRIDE");
    }

    @Test
    void aSuspectMemberThatNeverRecoveredIsReplacedThroughTheDrainPath()
    {
        // Replacing a persistently unhealthy member must not require claiming its process ended. A
        // suspect drains, keeps everything pinned to it, and never returns to service.
        configure(2, 3, 1, 1);
        serving("i-keep-1");
        serving("i-keep-2");
        serving("i-1");
        TransactionStore.Admission admission = transactions.admitPooledMember(POOL, "backend-i-1", "owner");
        transactions.recordResponse(admission.id(), new ResponseObservation("20260918_120000_00007_abcde", null, false, false, 120));
        Member suspected = suspect("i-1");
        assertThat(suspected.phase()).isEqualTo("SUSPECT");
        assertThat(first.poolState(POOL).orElseThrow().blocked()).contains("SUSPECT_MEMBER");

        long membershipBeforeDrain = first.poolState(POOL).orElseThrow().membershipGeneration();
        Member draining = second.drainMember(POOL, "i-1", guard("op-suspect-drain", "drain"), suspected.generation());
        assertThat(draining.phase()).isEqualTo("DRAINING");
        assertThat(draining.eligible()).isFalse();
        assertThat(draining.generation()).isEqualTo(suspected.generation() + 1);
        // A suspect was already outside the serving set, so this is not a membership change.
        assertThat(first.poolState(POOL).orElseThrow().membershipGeneration()).isEqualTo(membershipBeforeDrain);
        PoolStore.PoolState afterDrain = second.poolState(POOL).orElseThrow();
        assertThat(afterDrain.servingMembers()).isEqualTo(2);
        assertThat(afterDrain.counts().get("SUSPECT")).isZero();
        assertThat(afterDrain.counts().get("DRAINING")).isEqualTo(1);
        assertThat(afterDrain.blocked()).doesNotContain("SUSPECT_MEMBER");

        // Pinned work survives, new independent work does not land there, and there is no way back.
        TransactionStore.Admission continued =
                transactions.admitQuery("20260918_120000_00007_abcde", Optional.of("owner"), Optional.empty());
        assertThat(continued.backend().name()).isEqualTo("backend-i-1");
        assertThat(second.eligibleCandidates(POOL)).extracting(PoolStore.Candidate::instanceId)
                .containsExactlyInAnyOrder("i-keep-1", "i-keep-2");
        assertThatThrownBy(() -> transactions.admitPooledMember(POOL, "backend-i-1", "owner"))
                .isInstanceOfSatisfying(TransactionStore.StoreException.class,
                        failure -> assertThat(failure.code()).isEqualTo(TransactionStore.ErrorCode.NOT_ACTIVE));
        assertThatThrownBy(() -> first.admitMember(
                POOL,
                "i-1",
                guard("op-suspect-readmit", "admit"),
                draining.generation(),
                receipt("r-1", "i-1"),
                "node-i-1",
                "coord-i-1",
                FRESHNESS))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_PHASE));

        // It seals only once its obligations are really gone, so this never reports a drain it did not do.
        assertThatThrownBy(() -> seal("i-1"))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_NOT_DRAINED));
        transactions.recordResponse(continued.id(), new ResponseObservation("20260918_120000_00007_abcde", null, false, true, 0));
        Member sealed = seal("i-1");
        assertThat(sealed.phase()).isEqualTo("SEALED");
        assertThat(sealed.drained()).isTrue();
        assertThat(retire("i-1").retirementKind()).isEqualTo("DRAINED");
    }

    @Test
    void drainingASuspectIsNotGatedByTheFloorWhileAPlannedDrainStillIs()
    {
        // A suspect holds no serving capacity, so its drain cannot be what takes the pool below the
        // floor. A planned drain of a member that is actually serving still is.
        configure(2, 3, 1, 1);
        serving("i-1");
        serving("i-2");
        serving("i-3");
        Member suspected = suspect("i-3");
        assertThat(first.poolState(POOL).orElseThrow().servingMembers()).isEqualTo(2);
        assertThatThrownBy(() -> drain(first, "i-2", "op-planned-below-floor"))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_SERVING_FLOOR));
        assertThat(first.drainMember(POOL, "i-3", guard("op-suspect-floor", "drain"), suspected.generation()).phase())
                .isEqualTo("DRAINING");
        assertThat(first.poolState(POOL).orElseThrow().servingMembers()).isEqualTo(2);
        assertThatThrownBy(() -> drain(second, "i-1", "op-planned-still-refused"))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_SERVING_FLOOR));
    }

    @Test
    void onlyAnActiveOrSuspectMemberCanBeDrainedAndARetirementClaimStillCannotBe()
    {
        configure(1, 3, 1, 1);
        serving("i-keep");
        Member preparing = register("i-1");
        assertThatThrownBy(() -> first.drainMember(POOL, "i-1", guard("op-drain-preparing", "drain"), preparing.generation()))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_PHASE));
        admit("i-1");
        Member draining = drain(first, "i-1", "op-drain-once");
        assertThatThrownBy(() -> first.drainMember(POOL, "i-1", guard("op-drain-twice", "drain"), draining.generation()))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_PHASE));
        seal("i-1");
        Member retiring = retire("i-1");
        assertThatThrownBy(() -> first.drainMember(POOL, "i-1", guard("op-drain-retiring", "drain"), retiring.generation()))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_IRREVERSIBLE));
    }

    @Test
    void aSuspectDrainIsFencedByGenerationAndAuthority()
    {
        configure(1, 3, 1, 1);
        serving("i-1");
        serving("i-keep");
        Member suspected = suspect("i-1");
        assertThatThrownBy(() -> second.drainMember(POOL, "i-1", guard("op-stale-generation", "drain"), suspected.generation() - 1))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_STALE_GENERATION));
        assertThatThrownBy(() -> second.drainMember(
                POOL, "i-1", new Guard("op-stale-epoch", "drain", epoch - 1, PLAN_HASH), suspected.generation()))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_STALE_EPOCH));
        assertThat(first.member(POOL, "i-1").orElseThrow().phase()).isEqualTo("SUSPECT");
        Member draining = second.drainMember(POOL, "i-1", guard("op-suspect-drain", "drain"), suspected.generation());
        // The recorded step resolves from either replica, so a lost response is not a second drain.
        Member replayed = first.drainMember(POOL, "i-1", guard("op-suspect-drain", "drain"), suspected.generation());
        assertThat(replayed.replayed()).isTrue();
        assertThat(replayed.generation()).isEqualTo(draining.generation());
    }

    @Test
    void aLostMemberNeedsItsFailureReceiptBeforeRetirement()
    {
        configure(1, 3, 1, 1);
        serving("i-1");
        Member suspected = suspect("i-1");
        database.useHandle(handle -> handle.createUpdate("UPDATE transaction_backend SET state = 'LOST' WHERE instance_id = 'i-1'").execute());
        assertThatThrownBy(() -> first.retireMember(POOL, "i-1", guard("op-retire-unreceipted", "retire"), suspected.generation()))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_EVIDENCE_REQUIRED));
    }

    // --------------------------------------------------------------------------------------------
    // Publication barrier and tenant admission
    // --------------------------------------------------------------------------------------------

    @Test
    void commitNeedsAReceiptFromEveryActiveMemberAndOpensTheGateAtomically()
    {
        serving("i-1");
        serving("i-2");
        serving("i-3");
        long membership = first.poolState(POOL).orElseThrow().membershipGeneration();
        PoolStore.Publication publication = first.openPublication(POOL, guard("op-pub", "open"), "pub-1", "tenant-a", "r-2", membership, PLAN_HASH);
        assertThat(publication.phase()).isEqualTo("OPEN");
        assertThat(publication.requiredMembers()).containsExactly("i-1", "i-2", "i-3");
        assertThat(publication.tenantState()).isEqualTo("PENDING");

        receiptFor("pub-1", "i-1", "r-2");
        receiptFor("pub-1", "i-2", "r-2");
        assertThatThrownBy(() -> second.commitPublication(POOL, "pub-1", guard("op-pub", "commit"), membership))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_RECEIPTS_INCOMPLETE));
        assertThat(first.tenantAdmission(POOL, "tenant-a").orElseThrow().state()).isEqualTo("PENDING");

        receiptFor("pub-1", "i-3", "r-2");
        PoolStore.Publication committed = first.commitPublication(POOL, "pub-1", guard("op-pub", "commit"), membership);
        assertThat(committed.phase()).isEqualTo("ADMITTED");
        assertThat(committed.missingMembers()).isEmpty();
        assertThat(first.tenantAdmission(POOL, "tenant-a").orElseThrow().state()).isEqualTo("ADMITTED");
        assertThat(first.tenantAdmission(POOL, "tenant-a").orElseThrow().admittedRevision()).isEqualTo("r-2");
        assertThat(first.poolState(POOL).orElseThrow().admittedRevision()).isEqualTo("r-2");

        PoolStore.Publication replay = second.commitPublication(POOL, "pub-1", guard("op-pub", "commit"), membership);
        assertThat(replay.phase()).isEqualTo("ADMITTED");
        assertThatThrownBy(() -> second.abandonPublication(POOL, "pub-1", guard("op-pub", "abandon")))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_IRREVERSIBLE));
    }

    @Test
    void aReceiptMustMatchTheMembersCurrentProcessAndTheTargetRevision()
    {
        serving("i-1");
        serving("i-2");
        serving("i-3");
        long membership = first.poolState(POOL).orElseThrow().membershipGeneration();
        first.openPublication(POOL, guard("op-pub", "open"), "pub-1", "tenant-a", "r-2", membership, PLAN_HASH);
        assertThatThrownBy(() -> first.recordPublicationReceipt(POOL, "pub-1", guard("op-pub", "stale-revision"), "i-1", "pod-i-1", "boot-i-1", "r-1", AUTH_FINGERPRINT))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_PUBLICATION_BARRIER));
        assertThatThrownBy(() -> first.recordPublicationReceipt(POOL, "pub-1", guard("op-pub", "stale-process"), "i-1", "pod-i-1", "boot-other", "r-2", AUTH_FINGERPRINT))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_PUBLICATION_BARRIER));
    }

    @Test
    void aMemberJoiningDuringTheBarrierMustAcknowledgeTheTargetRevision()
    {
        serving("i-1");
        serving("i-2");
        serving("i-3");
        long membership = first.poolState(POOL).orElseThrow().membershipGeneration();
        first.openPublication(POOL, guard("op-pub", "open"), "pub-1", "tenant-a", "r-2", membership, PLAN_HASH);
        register("i-4", "r-1", null);
        Member joining = first.member(POOL, "i-4").orElseThrow();
        assertThatThrownBy(() -> first.admitMember(POOL, "i-4", guard("op-join-stale", "admit"), joining.generation(), receipt("r-1", "i-4"), "node-i-4", "coord-i-4", FRESHNESS))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_PUBLICATION_BARRIER));

        database.useHandle(handle -> handle.createUpdate("UPDATE transaction_backend SET config_revision = 'r-2' WHERE instance_id = 'i-4'").execute());
        Member admitted = first.admitMember(POOL, "i-4", guard("op-join-fresh", "admit"), joining.generation(), receipt("r-2", "i-4"), "node-i-4", "coord-i-4", FRESHNESS);
        assertThat(admitted.phase()).isEqualTo("ACTIVE");
        // The join is itself a receipt, so it cannot slip past the barrier unacknowledged.
        assertThat(first.publication(POOL, "pub-1").orElseThrow().receipts())
                .extracting(PoolStore.PublicationReceipt::instanceId).contains("i-4");
        assertThatThrownBy(() -> first.commitPublication(POOL, "pub-1", guard("op-pub", "commit"), membership))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_MEMBERSHIP_CHANGED));
    }

    @Test
    void aMembershipChangeDuringThePublicationBlocksItsCommit()
    {
        configure(2, 3, 1, 1);
        serving("i-1");
        serving("i-2");
        serving("i-3");
        long membership = first.poolState(POOL).orElseThrow().membershipGeneration();
        first.openPublication(POOL, guard("op-pub", "open"), "pub-1", "tenant-a", "r-2", membership, PLAN_HASH);
        receiptFor("pub-1", "i-1", "r-2");
        receiptFor("pub-1", "i-2", "r-2");
        receiptFor("pub-1", "i-3", "r-2");
        drain(second, "i-3", "op-drain-during-publication");
        assertThatThrownBy(() -> first.commitPublication(POOL, "pub-1", guard("op-pub", "commit"), membership))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_MEMBERSHIP_CHANGED));
        assertThat(first.tenantAdmission(POOL, "tenant-a").orElseThrow().state()).isEqualTo("PENDING");
    }

    @Test
    void commitIsRefusedWhenTheAdmittingSetFallsBelowTheServingFloor()
    {
        serving("i-1");
        serving("i-2");
        assertThatThrownBy(() -> first.openPublication(
                POOL,
                guard("op-pub", "open"),
                "pub-1",
                "tenant-a",
                "r-2",
                first.poolState(POOL).orElseThrow().membershipGeneration(),
                PLAN_HASH))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_SERVING_FLOOR));
    }

    @Test
    void theTenantGateCannotBeEnabledWithoutAVerifiedTenantIdentity()
    {
        assertThatThrownBy(() -> first.configurePool(
                POOL,
                guard("op-gate", "configure"),
                new PoolSpec("POOLED", 3, 3, 1, 1, "r-1", true),
                false))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(TENANT_IDENTITY_UNVERIFIED));
        assertThat(first.poolState(POOL).orElseThrow().tenantAdmissionEnabled()).isFalse();
        assertThatCode(() -> first.configurePool(
                POOL,
                guard("op-gate-verified", "configure"),
                new PoolSpec("POOLED", 3, 3, 1, 1, "r-1", true),
                true)).doesNotThrowAnyException();
    }

    @Test
    void revocationClosesTheGateAndAbandonsAnOpenPublication()
    {
        serving("i-1");
        serving("i-2");
        serving("i-3");
        long membership = first.poolState(POOL).orElseThrow().membershipGeneration();
        first.openPublication(POOL, guard("op-pub", "open"), "pub-1", "tenant-a", "r-2", membership, PLAN_HASH);
        PoolStore.TenantAdmission revoked = first.revokeTenant(POOL, "tenant-a", guard("op-revoke", "revoke"), "security revocation");
        assertThat(revoked.state()).isEqualTo("REVOKED");
        assertThat(revoked.admittedRevision()).isNull();
        assertThat(first.publication(POOL, "pub-1").orElseThrow().phase()).isEqualTo("ABANDONED");
    }

    // --------------------------------------------------------------------------------------------
    // Coupling with legacy routing, admission and monitoring
    // --------------------------------------------------------------------------------------------

    @Test
    void legacyConfigurationIsRefusedWithoutChangingPoolAuthority()
    {
        var empty = first.poolState(POOL).orElseThrow();
        assertThatThrownBy(() -> first.configurePool(
                POOL,
                new Guard("op-legacy-empty", "configure", epoch + 1, PLAN_HASH, "another-controller"),
                new PoolSpec("LEGACY", 3, 3, 1, 1, "r-1", false),
                false))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_APIMODE));
        assertThat(first.poolState(POOL).orElseThrow()).isEqualTo(empty);

        serving("i-1");
        var serving = first.poolState(POOL).orElseThrow();
        assertThatThrownBy(() -> first.configurePool(
                POOL,
                guard("op-legacy", "configure"),
                new PoolSpec("LEGACY", 3, 3, 1, 1, "r-1", false),
                false))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_APIMODE));
        assertThat(first.poolState(POOL).orElseThrow()).isEqualTo(serving);
    }

    @Test
    void cordonRejectsLaterWorkAndPreservesEveryRacingAdmission()
            throws Exception
    {
        configure(1, 3, 1, 1);
        serving("i-keep");
        serving("i-1");
        transactions.admitPooledMember(POOL, "backend-i-1", "owner");
        int totalAccepted;
        try (var executor = Executors.newFixedThreadPool(2)) {
            CountDownLatch admitting = new CountDownLatch(1);
            var drainAttempt = executor.submit(() -> {
                admitting.await();
                return drain(second, "i-1", "op-drain-during-admission").phase();
            });
            var admissions = executor.submit(() -> {
                admitting.countDown();
                int accepted = 0;
                for (int attempt = 0; attempt < 40; attempt++) {
                    try {
                        transactions.admitPooledMember(POOL, "backend-i-1", "owner");
                        accepted++;
                    }
                    catch (TransactionStore.StoreException expected) {
                        assertThat(expected.code()).isEqualTo(TransactionStore.ErrorCode.NOT_ACTIVE);
                    }
                }
                return accepted;
            });
            assertThat(drainAttempt.get(30, TimeUnit.SECONDS)).isEqualTo("DRAINING");
            totalAccepted = 1 + admissions.get(30, TimeUnit.SECONDS);
        }
        assertThatThrownBy(() -> transactions.admitPooledMember(POOL, "backend-i-1", "owner"))
                .isInstanceOfSatisfying(TransactionStore.StoreException.class, failure -> assertThat(failure.code()).isEqualTo(TransactionStore.ErrorCode.NOT_ACTIVE));
        assertThat(first.obligations(POOL, "i-1").orElseThrow().pendingRequests()).isEqualTo(totalAccepted);
        assertThatThrownBy(() -> seal("i-1"))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_NOT_DRAINED));
    }

    @Test
    void twoProcessesCannotBothActivateTheSameMember()
            throws Exception
    {
        register("i-1");
        Member member = first.member(POOL, "i-1").orElseThrow();
        try (var executor = Executors.newFixedThreadPool(2)) {
            CountDownLatch barrier = new CountDownLatch(1);
            var attempts = List.of(
                            executor.submit(() -> attemptAdmit(first, member.generation(), "op-admit-race-1", barrier)),
                            executor.submit(() -> attemptAdmit(second, member.generation(), "op-admit-race-2", barrier)))
                    .stream().toList();
            barrier.countDown();
            int winners = 0;
            for (var attempt : attempts) {
                if (attempt.get(30, TimeUnit.SECONDS)) {
                    winners++;
                }
            }
            assertThat(winners).isEqualTo(1);
        }
        assertThat(first.member(POOL, "i-1").orElseThrow().generation()).isEqualTo(member.generation() + 1);
        assertThat(first.poolState(POOL).orElseThrow().membershipGeneration()).isEqualTo(1);
    }

    @Test
    void retiredAndLostMembersLeaveMonitoringSelection()
    {
        configure(1, 3, 1, 1);
        serving("i-1");
        serving("i-2");
        serving("i-3");
        assertThat(first.unmonitoredBackendNames()).isEmpty();
        suspect("i-1");
        assertThat(first.unmonitoredBackendNames()).isEmpty();
        lost("i-1");
        assertThat(first.unmonitoredBackendNames()).containsExactly("backend-i-1");
        drain(first, "i-2", "op-drain-2");
        seal("i-2");
        retire("i-2");
        assertThat(first.unmonitoredBackendNames()).containsExactlyInAnyOrder("backend-i-1", "backend-i-2");
        retired("i-2");
        assertThat(second.unmonitoredBackendNames()).containsExactlyInAnyOrder("backend-i-1", "backend-i-2");
    }

    @Test
    void anIrreversiblyRetiredMemberRejectsContinuationsWhileADrainingOneAcceptsThem()
    {
        configure(1, 3, 1, 1);
        serving("i-keep");
        serving("i-1");
        TransactionStore.Admission admission = transactions.admitPooledMember(POOL, "backend-i-1", "owner");
        transactions.recordResponse(admission.id(), new ResponseObservation("20260918_120000_00003_abcde", null, false, false, 120));
        drain(first, "i-1", "op-drain");
        assertThatCode(() -> transactions.admitQuery("20260918_120000_00003_abcde", Optional.of("owner"), Optional.empty()))
                .doesNotThrowAnyException();
        database.useHandle(handle -> handle.createUpdate("UPDATE transaction_backend SET state = 'RETIRING' WHERE instance_id = 'i-1'").execute());
        assertThatThrownBy(() -> transactions.admitQuery("20260918_120000_00003_abcde", Optional.of("owner"), Optional.empty()))
                .isInstanceOfSatisfying(TransactionStore.StoreException.class, failure -> assertThat(failure.code()).isEqualTo(TransactionStore.ErrorCode.SEALED));
    }

    // --------------------------------------------------------------------------------------------
    // Helpers
    // --------------------------------------------------------------------------------------------

    private boolean attemptDrain(PoolStore store, String instanceId, String operationId, CountDownLatch barrier)
            throws InterruptedException
    {
        barrier.await();
        try {
            drain(store, instanceId, operationId);
            return true;
        }
        catch (PoolException e) {
            assertThat(e.code()).isEqualTo(POOL_SERVING_FLOOR);
            return false;
        }
    }

    private boolean attemptAdmit(PoolStore store, long generation, String operationId, CountDownLatch barrier)
            throws InterruptedException
    {
        barrier.await();
        try {
            store.admitMember(
                    POOL,
                    "i-1",
                    new Guard(operationId, "admit", epoch, PLAN_HASH),
                    generation,
                    receipt("r-1", "i-1"),
                    "node-i-1",
                    "coord-i-1",
                    FRESHNESS);
            return true;
        }
        catch (PoolException e) {
            assertThat(e.code()).isEqualTo(POOL_STALE_GENERATION);
            return false;
        }
    }

    // A statement submission whose router process stopped before recording any outcome leaves a PENDING
    // admission with no query identity. Neither the superseded proof nor query reconciliation can reach
    // it, so it blocked the drain for as long as the member existed.
    @Test
    void orphanedSubmissionBlocksTheDrainUntilAnIdleReceiptSettlesIt()
    {
        configure(1, 1, 1, 1);
        serving("i-keep");
        serving("i-1");
        TransactionStore.Admission orphan = transactions.admitPooledMember(POOL, "backend-i-1", "owner");
        Member draining = drain(first, "i-1", "op-drain");
        assertThat(first.member(POOL, "i-1").orElseThrow().pendingRequests()).isEqualTo(1);
        assertThatThrownBy(() -> seal("i-1"))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_NOT_DRAINED));

        // Too young: it may still be in flight, so it is not even a candidate.
        assertThat(candidates("i-1")).isEmpty();

        age(orphan.id());
        List<UUID> listed = candidates("i-1");
        assertThat(listed).containsExactly(orphan.id());
        assertThat(reconcileAbandoned(second, "i-1", "old", draining.generation(), "node-i-1", "coord-i-1", listed).reconciled()).isEqualTo(1);
        String settled = database.withHandle(handle -> handle.createQuery("SELECT state || ':' || observation FROM transaction_admission WHERE admission_id = :id")
                .bind("id", orphan.id()).mapTo(String.class).one());
        assertThat(settled).isEqualTo("COMPLETE:ABANDONED");
        // The same step replays its recorded result.
        assertThat(reconcileAbandoned(first, "i-1", "old", draining.generation(), "node-i-1", "coord-i-1", listed).reconciled()).isEqualTo(1);
        assertThat(candidates("i-1")).isEmpty();
        assertThat(seal("i-1").phase()).isEqualTo("SEALED");
    }

    // Eligibility is fixed when candidates are listed, before the idle observation. An admission that
    // becomes old enough only later may have been in flight at the observation and started work after
    // it, so a late retry of that receipt must not settle it.
    @Test
    void aDelayedRetryDoesNotSettleAnAdmissionThatAgedAfterTheObservation()
    {
        configure(1, 3, 1, 1);
        serving("i-keep");
        serving("i-1");
        TransactionStore.Admission orphan = transactions.admitPooledMember(POOL, "backend-i-1", "owner");
        TransactionStore.Admission start = transactions.admitPooledMember(POOL, "backend-i-1", "owner");
        transactions.recordResponse(start.id(), new ResponseObservation("20260918_120000_00021_abcde", null, false, false, 120));
        Member draining = drain(first, "i-1", "op-drain");
        age(orphan.id());
        List<UUID> listed = candidates("i-1");
        assertThat(listed).containsExactly(orphan.id());

        // Admitted after the listing, then old enough by the time the receipt is retried.
        TransactionStore.Admission later = transactions.admitQuery("20260918_120000_00021_abcde", Optional.of("owner"), Optional.empty());
        age(later.id());

        assertThat(reconcileAbandoned(second, "i-1", "late-retry", draining.generation(), "node-i-1", "coord-i-1", listed).reconciled()).isEqualTo(1);
        String state = database.withHandle(handle -> handle.createQuery("SELECT state FROM transaction_admission WHERE admission_id = :id")
                .bind("id", later.id()).mapTo(String.class).one());
        assertThat(state).isEqualTo("PENDING");
        // It becomes a candidate only through a fresh listing, which a fresh idle observation must follow.
        assertThat(candidates("i-1")).containsExactly(later.id());
    }

    @Test
    void anUnprovenUncertainAdmissionIsSettledByAnIdleReceipt()
    {
        configure(1, 1, 1, 1);
        serving("i-keep");
        serving("i-1");
        TransactionStore.Admission failed = transactions.admitPooledMember(POOL, "backend-i-1", "owner");
        // A response reached recording but could not be recorded, so it is never settled as superseded.
        transactions.markUncertain(failed.id(), false);
        assertThat(transactions.settleSupersededAdmissions(10).settled()).isEmpty();
        Member draining = drain(first, "i-1", "op-drain");
        age(failed.id());

        assertThat(reconcileAbandoned(second, "i-1", "uncertain", draining.generation(), "node-i-1", "coord-i-1", candidates("i-1")).reconciled()).isEqualTo(1);
        assertThat(seal("i-1").phase()).isEqualTo("SEALED");
    }

    @Test
    void abandonedAdmissionsAreSettledOnlyOnADrainingMemberOfTheVerifiedProcess()
    {
        configure(1, 1, 1, 1);
        serving("i-keep");
        Member active = serving("i-1");
        TransactionStore.Admission orphan = transactions.admitPooledMember(POOL, "backend-i-1", "owner");
        age(orphan.id());

        // A serving member still admits statements, so nothing it holds is listed or settled.
        assertThatThrownBy(() -> candidates("i-1"))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_PHASE));
        assertThatThrownBy(() -> reconcileAbandoned(second, "i-1", "active", active.generation(), "node-i-1", "coord-i-1", List.of(orphan.id())))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_PHASE));
        Member draining = drain(first, "i-1", "op-drain");
        List<UUID> listed = candidates("i-1");
        // A receipt from another coordinator process proves nothing about this one.
        assertThatThrownBy(() -> reconcileAbandoned(second, "i-1", "other-process", draining.generation(), "node-i-1", "coord-other", listed))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_IDENTITY_CONFLICT));
        assertThatThrownBy(() -> reconcileAbandoned(second, "i-1", "stale", draining.generation() - 1, "node-i-1", "coord-i-1", listed))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_STALE_GENERATION));
        assertThatThrownBy(() -> reconcileAbandoned(second, "i-1", "none", draining.generation(), "node-i-1", "coord-i-1", List.of()))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_VALIDATION));
        assertThat(first.member(POOL, "i-1").orElseThrow().pendingRequests()).isEqualTo(1);
    }

    // An admission inside an open transaction is never a candidate: the open transaction is itself an
    // obligation, released only by its own lifecycle.
    @Test
    void anAdmissionOfAnOpenTransactionIsNeverSettledAsAbandoned()
    {
        configure(1, 3, 1, 1);
        serving("i-keep");
        serving("i-1");
        TransactionStore.Admission start = transactions.admitPooledMember(POOL, "backend-i-1", "owner");
        transactions.recordResponse(start.id(), new ResponseObservation("20260918_120000_00011_abcde", "00000000-0000-0000-0000-000000000011", false, false, 120));
        Member draining = drain(first, "i-1", "op-drain");
        TransactionStore.Admission inTransaction = transactions.admitTransaction("00000000-0000-0000-0000-000000000011", "owner");
        age(inTransaction.id());

        assertThat(candidates("i-1")).isEmpty();
        assertThat(reconcileAbandoned(second, "i-1", "open-transaction", draining.generation(), "node-i-1", "coord-i-1", List.of(inTransaction.id())).reconciled()).isZero();
        assertThat(first.member(POOL, "i-1").orElseThrow().pendingRequests()).isEqualTo(1);
    }

    @Test
    void reconciliationPreservesRetentionAndRejectsAnInterveningCompletedPoll()
    {
        configure(1, 1, 1, 1);
        serving("i-keep");
        serving("i-1");
        var admission = transactions.admitPooledMember(POOL, "backend-i-1", "owner");
        String queryId = "20260101_000000_00001_abcde";
        transactions.recordResponse(admission.id(), new ResponseObservation(queryId, null, false, false, 120));
        Member draining = drain(first, "i-1", "op-drain");
        var snapshot = first.drainCandidates(POOL, "i-1", "");
        assertThat(snapshot).containsExactly(new PoolStore.DrainCandidate(queryId, 1));
        var poll = transactions.admitQuery(queryId, Optional.of("owner"), Optional.empty());
        assertThat(second.drainCandidates(POOL, "i-1", "")).isEmpty();
        assertThat(second.reconcileQueries(
                POOL,
                "i-1",
                guard("op-reconcile", "pending"),
                draining.generation(),
                "node-i-1",
                "coord-i-1",
                snapshot,
                120).reconciled()).isZero();
        transactions.recordResponse(poll.id(), new ResponseObservation(queryId, null, false, false, 120));
        assertThat(second.reconcileQueries(
                POOL,
                "i-1",
                guard("op-reconcile", "stale"),
                draining.generation(),
                "node-i-1",
                "coord-i-1",
                snapshot,
                120).reconciled()).isZero();
        var fresh = second.drainCandidates(POOL, "i-1", "");
        assertThat(first.reconcileQueries(
                POOL,
                "i-1",
                guard("op-reconcile", "fresh"),
                draining.generation(),
                "node-i-1",
                "coord-i-1",
                fresh,
                120).reconciled()).isEqualTo(1);
        assertThat(second.drainCandidates(POOL, "i-1", "")).isEmpty();
        assertThatThrownBy(() -> seal("i-1"))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_NOT_DRAINED));
        assertThat(second.reconcileQueries(
                POOL,
                "i-1",
                guard("op-reconcile", "fresh"),
                draining.generation(),
                "node-i-1",
                "coord-i-1",
                fresh,
                120).reconciled()).isEqualTo(1);
    }

    @Test
    void phantomQueriesReconcileWhileAnotherQueryIsStillPolled()
    {
        configure(1, 1, 1, 1);
        serving("i-keep");
        serving("i-1");
        // A long query whose client keeps polling: one continuation is always in flight.
        String live = "20260101_000000_00010_abcde";
        transactions.recordResponse(transactions.admitPooledMember(POOL, "backend-i-1", "owner").id(), new ResponseObservation(live, null, false, false, 120));
        // Queries whose clients stopped polling before the final page: every admission completed, none was terminal.
        List<String> phantoms = List.of("20260101_000000_00011_abcde", "20260101_000000_00012_abcde");
        for (String phantom : phantoms) {
            transactions.recordResponse(transactions.admitPooledMember(POOL, "backend-i-1", "owner").id(), new ResponseObservation(phantom, null, false, false, 120));
            for (int poll = 0; poll < 3; poll++) {
                transactions.recordResponse(transactions.admitQuery(phantom, Optional.of("owner"), Optional.empty()).id(), new ResponseObservation(phantom, null, false, false, 120));
            }
        }
        var inFlight = transactions.admitQuery(live, Optional.of("owner"), Optional.empty());
        Member draining = drain(first, "i-1", "op-drain");
        assertThat(first.obligations(POOL, "i-1").orElseThrow().pendingRequests()).isEqualTo(1);

        var candidates = first.drainCandidates(POOL, "i-1", "");
        assertThat(candidates).containsExactly(new PoolStore.DrainCandidate(phantoms.get(0), 4), new PoolStore.DrainCandidate(phantoms.get(1), 4));
        // A fabricated receipt for the polled query is never honored while its request is in flight.
        List<PoolStore.DrainCandidate> receipts = new ArrayList<>(candidates);
        receipts.add(new PoolStore.DrainCandidate(live, 2));
        assertThat(second.reconcileQueries(POOL, "i-1", guard("op-reconcile", "phantoms"), draining.generation(), "node-i-1", "coord-i-1", receipts, 120).reconciled()).isEqualTo(2);
        assertThat(first.obligations(POOL, "i-1").orElseThrow().activeQueries()).isEqualTo(3);
        assertThat(transactions.getQuery(live).orElseThrow().terminal()).isFalse();
        phantoms.forEach(phantom -> assertThat(transactions.getQuery(phantom).orElseThrow().terminal()).isTrue());
        assertThat(first.drainCandidates(POOL, "i-1", "")).isEmpty();

        // Once its request completes, the query is an ordinary candidate whose absence the controller must still attest.
        transactions.recordResponse(inFlight.id(), new ResponseObservation(live, null, false, false, 120));
        assertThat(first.drainCandidates(POOL, "i-1", "")).containsExactly(new PoolStore.DrainCandidate(live, 2));
        // A rejected request is a recorded outcome and does not pin its query.
        transactions.rejectAdmission(transactions.admitQuery(live, Optional.of("owner"), Optional.empty()).id());
        assertThat(first.drainCandidates(POOL, "i-1", "")).containsExactly(new PoolStore.DrainCandidate(live, 3));
    }

    @Test
    void candidateThatGainsAnAdmissionAfterSelectionIsNotReconciled()
    {
        configure(1, 1, 1, 1);
        serving("i-keep");
        serving("i-1");
        String queryId = "20260101_000000_00013_abcde";
        transactions.recordResponse(transactions.admitPooledMember(POOL, "backend-i-1", "owner").id(), new ResponseObservation(queryId, null, false, false, 120));
        // Another query keeps a request in flight for the whole test.
        String other = "20260101_000000_00014_abcde";
        transactions.recordResponse(transactions.admitPooledMember(POOL, "backend-i-1", "owner").id(), new ResponseObservation(other, null, false, false, 120));
        transactions.admitQuery(other, Optional.of("owner"), Optional.empty());
        Member draining = drain(first, "i-1", "op-drain");
        var snapshot = first.drainCandidates(POOL, "i-1", "");
        assertThat(snapshot).containsExactly(new PoolStore.DrainCandidate(queryId, 1));

        var poll = transactions.admitQuery(queryId, Optional.of("owner"), Optional.empty());
        assertThat(second.reconcileQueries(POOL, "i-1", guard("op-reconcile", "pending"), draining.generation(), "node-i-1", "coord-i-1", snapshot, 120).reconciled()).isZero();
        transactions.recordResponse(poll.id(), new ResponseObservation(queryId, null, false, false, 120));
        assertThat(second.reconcileQueries(POOL, "i-1", guard("op-reconcile", "completed"), draining.generation(), "node-i-1", "coord-i-1", snapshot, 120).reconciled()).isZero();
        var uncertain = transactions.admitQuery(queryId, Optional.of("owner"), Optional.empty());
        transactions.markUncertain(uncertain.id(), false);
        assertThat(first.drainCandidates(POOL, "i-1", "")).isEmpty();
        assertThat(second.reconcileQueries(
                POOL,
                "i-1",
                guard("op-reconcile", "uncertain"),
                draining.generation(),
                "node-i-1",
                "coord-i-1",
                List.of(new PoolStore.DrainCandidate(queryId, 3)),
                120).reconciled()).isZero();
        assertThat(transactions.getQuery(queryId).orElseThrow().terminal()).isFalse();
    }

    @Test
    void reconciliationNeverClosesTransactionsOrAcceptsAnotherProcess()
    {
        configure(1, 1, 1, 1);
        serving("i-keep");
        serving("i-1");
        var admission = transactions.admitPooledMember(POOL, "backend-i-1", "owner");
        String queryId = "20260101_000000_00002_abcde";
        transactions.recordResponse(admission.id(), new ResponseObservation(queryId, "transaction-a", false, false, 120));
        Member draining = drain(first, "i-1", "op-drain");
        assertThat(first.drainCandidates(POOL, "i-1", "")).isEmpty();
        var fabricated = List.of(new PoolStore.DrainCandidate(queryId, 1));
        assertThatThrownBy(() -> second.reconcileQueries(
                POOL,
                "i-1",
                guard("op-reconcile", "restart"),
                draining.generation(),
                "node-i-1",
                "different-process",
                fabricated,
                120))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_IDENTITY_CONFLICT));
        assertThatThrownBy(() -> second.reconcileQueries(
                POOL,
                "i-1",
                guard("op-reconcile", "generation"),
                draining.generation() - 1,
                "node-i-1",
                "coord-i-1",
                fabricated,
                120))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_STALE_GENERATION));
        assertThat(second.reconcileQueries(
                POOL,
                "i-1",
                guard("op-reconcile", "transaction"),
                draining.generation(),
                "node-i-1",
                "coord-i-1",
                fabricated,
                120).reconciled()).isZero();
        assertThat(first.obligations(POOL, "i-1").orElseThrow().openTransactions()).isEqualTo(1);
        assertThat(first.obligations(POOL, "i-1").orElseThrow().activeQueries()).isEqualTo(1);
    }

    private void receiptFor(String publicationId, String instanceId, String revision)
    {
        first.recordPublicationReceipt(
                POOL,
                publicationId,
                guard("op-" + publicationId, "receipt-" + instanceId),
                instanceId,
                "pod-" + instanceId,
                "boot-" + instanceId,
                revision,
                AUTH_FINGERPRINT);
    }

    private void configure(int minServing, int desired, int surge, int repair)
    {
        first.configurePool(
                POOL,
                guard("op-configure-" + epoch + "-" + minServing + "-" + desired + "-" + surge + "-" + repair, "configure"),
                new PoolSpec("POOLED", minServing, desired, surge, repair, "r-1", false),
                false);
    }

    private void configureCanary(String canaryRevision, int leadSurge)
    {
        first.configurePool(
                POOL,
                guard("op-configure-canary-" + epoch + "-" + canaryRevision + "-" + leadSurge, "configure"),
                new PoolSpec("POOLED", 1, 3, 1, 1, "r-1", false, leadSurge, canaryRevision),
                false);
    }

    private Guard guard(String operationId, String stepId)
    {
        return new Guard(operationId, stepId, epoch, PLAN_HASH);
    }

    private PoolStore.MemberRegistration registration(String instanceId)
    {
        return registration(instanceId, "r-1", null);
    }

    private PoolStore.MemberRegistration registration(String instanceId, String configRevision, String repairFor)
    {
        return registration(instanceId, configRevision, repairFor, false);
    }

    private PoolStore.MemberRegistration registration(String instanceId, String configRevision, String repairFor, boolean lead)
    {
        return new PoolStore.MemberRegistration(
                instanceId,
                "backend-" + instanceId,
                "http://" + instanceId + ".example.test",
                "http://" + instanceId + ".example.test",
                "pod-" + instanceId,
                "boot-" + instanceId,
                configRevision,
                repairFor,
                "node-" + instanceId,
                "coord-" + instanceId,
                lead);
    }

    private ValidationReceipt receipt(String configRevision, String instanceId)
    {
        return new ValidationReceipt(
                CHECKS_HASH,
                configRevision,
                "a-1",
                "pod-" + instanceId,
                "boot-" + instanceId,
                "node-" + instanceId,
                "coord-" + instanceId,
                4,
                List.of("image", "workers", "catalog-revision", "auth-revision", "operational-connection"));
    }

    private Member register(String instanceId)
    {
        return register(instanceId, "r-1", null);
    }

    private Member register(String instanceId, String configRevision, String repairFor)
    {
        return first.registerMember(POOL, guard("op-" + instanceId + "-register", "register"), registration(instanceId, configRevision, repairFor));
    }

    private Member registerLead(String instanceId, String configRevision)
    {
        return first.registerMember(POOL, guard("op-" + instanceId + "-register", "register"), registration(instanceId, configRevision, null, true));
    }

    /// An active lead.
    private Member lead(String instanceId, String configRevision)
    {
        registerLead(instanceId, configRevision);
        return admit(instanceId, configRevision);
    }

    private Member admit(String instanceId)
    {
        return admit(instanceId, "r-1");
    }

    private Member admit(String instanceId, String configRevision)
    {
        Member member = first.member(POOL, instanceId).orElseThrow();
        return first.admitMember(
                POOL,
                instanceId,
                guard("op-" + instanceId + "-admit-" + configRevision, "admit"),
                member.generation(),
                receipt(configRevision, instanceId),
                "node-" + instanceId,
                "coord-" + instanceId,
                FRESHNESS);
    }

    private Member serving(String instanceId)
    {
        register(instanceId);
        return admit(instanceId);
    }

    private Member drain(PoolStore store, String instanceId, String operationId)
    {
        Member member = store.member(POOL, instanceId).orElseThrow();
        return store.drainMember(POOL, instanceId, new Guard(operationId, "drain", epoch, PLAN_HASH), member.generation());
    }

    private PoolStore.ReconciliationResult reconcileAbandoned(PoolStore store, String instanceId, String stepId, long generation, String nodeId, String coordinatorId, List<UUID> admissions)
    {
        return store.reconcileAbandonedAdmissions(POOL, instanceId, guard("op-abandoned", stepId), generation, nodeId, coordinatorId, admissions, 60_000);
    }

    private List<UUID> candidates(String instanceId)
    {
        return first.abandonedAdmissionCandidates(POOL, instanceId, 60_000);
    }

    // Moves an admission past the abandonment age, as if its request had outlived any lifetime.
    private void age(UUID admissionId)
    {
        database.useHandle(handle -> handle.createUpdate("UPDATE transaction_admission SET created_at = clock_timestamp() - interval '1 hour' WHERE admission_id = :id")
                .bind("id", admissionId).execute());
    }

    private Member seal(String instanceId)
    {
        Member member = first.member(POOL, instanceId).orElseThrow();
        return first.sealMember(POOL, instanceId, guard("op-" + instanceId + "-seal", "seal"), member.generation());
    }

    private Member suspect(String instanceId)
    {
        Member member = first.member(POOL, instanceId).orElseThrow();
        return first.suspectMember(POOL, instanceId, guard("op-" + instanceId + "-suspect", "suspect"), member.generation(), "probe-failed");
    }

    private Member lost(String instanceId)
    {
        Member member = first.member(POOL, instanceId).orElseThrow();
        return first.lostMember(
                POOL,
                instanceId,
                guard("op-" + instanceId + "-lost", "lost"),
                member.generation(),
                "PROCESS_TERMINATED",
                new Termination(
                        "pod-" + instanceId,
                        "boot-" + instanceId,
                        "node-" + instanceId,
                        "coord-" + instanceId,
                        "kubernetes-pod-absent",
                        "2026-09-18T12:00:00Z"),
                false,
                null);
    }

    private Member retire(String instanceId)
    {
        Member member = first.member(POOL, instanceId).orElseThrow();
        return first.retireMember(POOL, instanceId, guard("op-" + instanceId + "-retire", "retire"), member.generation());
    }

    private void drainAndRetire(String instanceId)
    {
        drain(first, instanceId, "op-" + instanceId + "-drain-retire");
        seal(instanceId);
        retire(instanceId);
        retired(instanceId);
    }

    private Member retired(String instanceId)
    {
        Member member = first.member(POOL, instanceId).orElseThrow();
        return first.retiredMember(POOL, instanceId, guard("op-" + instanceId + "-retired", "retired"), member.generation(), true);
    }

    @ParameterizedTest
    @ValueSource(strings = {"response", "uncertain", "rejected"})
    void completionDoesNotWaitForThePooledLifecycleRow(String outcome)
            throws Exception
    {
        configure(1, 1, 1, 1);
        Member member = serving("i-1");
        var admission = transactions.admitPooledMember(POOL, member.backendName(), "owner");
        try (var executor = Executors.newSingleThreadExecutor(); Handle lifecycle = database.open()) {
            lifecycle.begin();
            lifecycle.createQuery("SELECT incarnation FROM transaction_backend WHERE incarnation = :id FOR NO KEY UPDATE")
                    .bind("id", member.incarnation()).mapTo(UUID.class).one();
            TransactionStore.admissionBarrier(lifecycle, member.incarnation(), true);
            var completion = executor.submit(() -> {
                switch (outcome) {
                    case "response" -> transactions.recordResponse(admission.id(), new ResponseObservation("query-before-drain", "transaction-before-drain", false, false, 120));
                    case "uncertain" -> transactions.markUncertain(admission.id(), false);
                    case "rejected" -> transactions.rejectAdmission(admission.id());
                    default -> throw new IllegalArgumentException("Unknown test outcome");
                }
            });
            completion.get(2, TimeUnit.SECONDS);
            lifecycle.rollback();
        }
        var obligations = first.obligations(POOL, "i-1").orElseThrow();
        assertThat(obligations.pendingRequests()).isEqualTo(outcome.equals("uncertain") ? 1 : 0);
        assertThat(obligations.openTransactions()).isEqualTo(outcome.equals("response") ? 1 : 0);
        assertThat(obligations.activeQueries()).isEqualTo(outcome.equals("response") ? 1 : 0);
    }

    @Test
    void cordonAllowsAnAlreadyAdmittedTransactionToCommit()
            throws Exception
    {
        configure(1, 1, 1, 1);
        serving("i-keep");
        Member member = serving("i-1");
        try (var executor = Executors.newSingleThreadExecutor(); Handle admission = database.open()) {
            admission.begin();
            admission.createQuery("SELECT routing_group FROM transaction_route WHERE routing_group = :pool FOR SHARE")
                    .bind("pool", POOL).mapTo(String.class).one();
            admission.createQuery("SELECT incarnation FROM transaction_backend WHERE incarnation = :id FOR KEY SHARE")
                    .bind("id", member.incarnation()).mapTo(UUID.class).one();
            admission.createUpdate("INSERT INTO transaction_admission (admission_id, incarnation, owner_hash, state) VALUES (:id, :backend, 'owner', 'PENDING')")
                    .bind("id", UUID.randomUUID()).bind("backend", member.incarnation()).execute();
            var cordon = executor.submit(() -> second.drainMember(POOL, "i-1", guard("op-cordon-race", "drain"), member.generation()));
            assertThat(cordon.get(2, TimeUnit.SECONDS).phase()).isEqualTo("DRAINING");
            admission.commit();
        }
        assertThat(first.obligations(POOL, "i-1").orElseThrow().pendingRequests()).isEqualTo(1);
        assertThatThrownBy(() -> transactions.admitPooledMember(POOL, member.backendName(), "owner"))
                .isInstanceOfSatisfying(TransactionStore.StoreException.class, failure -> assertThat(failure.code()).isEqualTo(TransactionStore.ErrorCode.NOT_ACTIVE));
        assertThatThrownBy(() -> seal("i-1"))
                .isInstanceOfSatisfying(PoolException.class, failure -> assertThat(failure.code()).isEqualTo(POOL_NOT_DRAINED));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void sealTakesAFreshSnapshotAfterWaitingForOldOrNewAdmission(boolean oldGateway)
            throws Exception
    {
        configure(1, 1, 1, 1);
        serving("i-keep");
        serving("i-1");
        Member member = drain(first, "i-1", "op-before-snapshot");
        PoolStore repeatableReadDefault = new PoolStore(repeatableReadDatabase());
        try (var executor = Executors.newSingleThreadExecutor(); Handle admission = database.open()) {
            admission.begin();
            int pid = admission.createQuery("SELECT pg_backend_pid()").mapTo(Integer.class).one();
            admission.createQuery("SELECT incarnation FROM transaction_backend WHERE incarnation = :id FOR " + (oldGateway ? "SHARE" : "KEY SHARE"))
                    .bind("id", member.incarnation()).mapTo(UUID.class).one();
            if (!oldGateway) {
                TransactionStore.admissionBarrier(admission, member.incarnation(), false);
            }
            var seal = executor.submit(() -> repeatableReadDefault.sealMember(POOL, "i-1", guard("op-snapshot-seal", "seal"), member.generation()));
            awaitDatabaseWaiter(pid);
            admission.createUpdate("INSERT INTO transaction_admission (admission_id, incarnation, owner_hash, state) VALUES (:id, :backend, 'owner', 'PENDING')")
                    .bind("id", UUID.randomUUID()).bind("backend", member.incarnation()).execute();
            admission.commit();
            assertThatThrownBy(() -> seal.get(5, TimeUnit.SECONDS)).satisfies(failure ->
                    assertThat(failure.getCause()).isInstanceOfSatisfying(PoolException.class, error -> assertThat(error.code()).isEqualTo(POOL_NOT_DRAINED)));
        }
        assertThat(first.member(POOL, "i-1").orElseThrow().phase()).isEqualTo("DRAINING");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void admissionRechecksTheCommittedSealWithAnOldOrNewSealer(boolean oldGateway)
            throws Exception
    {
        configure(1, 1, 1, 1);
        serving("i-keep");
        Member member = serving("i-1");
        var firstAdmission = transactions.admitPooledMember(POOL, member.backendName(), "owner");
        transactions.recordResponse(firstAdmission.id(), new ResponseObservation("expired-query", null, false, true, 0));
        drain(first, "i-1", "op-before-late-poll");
        TransactionStore repeatableReadDefault = new TransactionStore(repeatableReadDatabase());
        try (var executor = Executors.newSingleThreadExecutor(); Handle seal = database.open()) {
            seal.begin();
            int pid = seal.createQuery("SELECT pg_backend_pid()").mapTo(Integer.class).one();
            seal.createQuery("SELECT incarnation FROM transaction_backend WHERE incarnation = :id FOR " + (oldGateway ? "UPDATE" : "NO KEY UPDATE"))
                    .bind("id", member.incarnation()).mapTo(UUID.class).one();
            if (!oldGateway) {
                TransactionStore.admissionBarrier(seal, member.incarnation(), true);
            }
            var admission = executor.submit(() -> repeatableReadDefault.admitQuery("expired-query", Optional.of("owner"), Optional.empty()));
            awaitDatabaseWaiter(pid);
            seal.createUpdate("UPDATE transaction_backend SET state = 'SEALED', generation = generation + 1 WHERE incarnation = :id")
                    .bind("id", member.incarnation()).execute();
            seal.commit();
            assertThatThrownBy(() -> admission.get(5, TimeUnit.SECONDS)).satisfies(failure ->
                    assertThat(failure.getCause()).isInstanceOfSatisfying(TransactionStore.StoreException.class, error -> assertThat(error.code()).isEqualTo(TransactionStore.ErrorCode.SEALED)));
        }
        assertThat(first.obligations(POOL, "i-1").orElseThrow().pendingRequests()).isZero();
    }

    @Test
    void candidateEnumerationFencesConcurrentAdmissions()
            throws Exception
    {
        configure(1, 1, 1, 1);
        serving("i-keep");
        Member member = serving("i-1");
        var admission = transactions.admitPooledMember(POOL, member.backendName(), "owner");
        transactions.recordResponse(admission.id(), new ResponseObservation("candidate-query", null, false, false, 120));
        drain(first, "i-1", "op-before-enumeration");
        CountDownLatch checkedPending = new CountDownLatch(1);
        CountDownLatch resumeScan = new CountDownLatch(1);
        AtomicInteger scannerPid = new AtomicInteger();
        Jdbi pausedDatabase = Jdbi.create(fixtureUrl, fixtureUsername, fixturePassword);
        pausedDatabase.setSqlLogger(new SqlLogger()
        {
            @Override
            public void logAfterExecution(StatementContext context)
            {
                // Pause the scan once it holds the admission barrier.
                if (context.getRawSql().equals("SELECT pg_advisory_xact_lock(:namespace, :identity)")) {
                    try (var statement = context.getConnection().createStatement(); var result = statement.executeQuery("SELECT pg_backend_pid()")) {
                        result.next();
                        scannerPid.set(result.getInt(1));
                        checkedPending.countDown();
                        if (!resumeScan.await(10, TimeUnit.SECONDS)) {
                            throw new AssertionError("Candidate scan was not released");
                        }
                    }
                    catch (SQLException | InterruptedException e) {
                        throw new RuntimeException(e);
                    }
                }
            }
        });
        try (var executor = Executors.newFixedThreadPool(2)) {
            try {
                var candidates = executor.submit(() -> new PoolStore(pausedDatabase).drainCandidates(POOL, "i-1", ""));
                assertThat(checkedPending.await(5, TimeUnit.SECONDS)).isTrue();
                var poll = executor.submit(() -> transactions.admitQuery("candidate-query", Optional.of("owner"), Optional.empty()));
                awaitDatabaseWaiter(scannerPid.get());
                resumeScan.countDown();
                assertThat(candidates.get(5, TimeUnit.SECONDS)).containsExactly(new PoolStore.DrainCandidate("candidate-query", 1));
                transactions.rejectAdmission(poll.get(5, TimeUnit.SECONDS).id());
            }
            finally {
                resumeScan.countDown();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void oldSealerStillObservesAnObligationDuringNewCompletion(boolean createsQuery)
            throws Exception
    {
        configure(1, 1, 1, 1);
        serving("i-keep");
        Member member = serving("i-1");
        var initial = transactions.admitPooledMember(POOL, member.backendName(), "owner");
        if (!createsQuery) {
            transactions.recordResponse(initial.id(), new ResponseObservation("mixed-query", null, false, false, 120));
        }
        var request = createsQuery ? initial : transactions.admitQuery("mixed-query", Optional.of("owner"), Optional.empty());
        drain(first, "i-1", "op-before-old-seal");
        try (var executor = Executors.newSingleThreadExecutor(); Handle oldSealer = database.open()) {
            oldSealer.begin();
            int pid = oldSealer.createQuery("SELECT pg_backend_pid()").mapTo(Integer.class).one();
            oldSealer.createQuery("SELECT incarnation FROM transaction_backend WHERE incarnation = :id FOR UPDATE")
                    .bind("id", member.incarnation()).mapTo(UUID.class).one();
            var completion = executor.submit(() -> transactions.recordResponse(request.id(), new ResponseObservation("mixed-query", null, false, true, 120)));
            if (createsQuery) {
                awaitDatabaseWaiter(pid);
            }
            else {
                completion.get(2, TimeUnit.SECONDS);
            }
            long obligations = oldSealer.createQuery(TransactionStore.DRAIN_STATUS_SQL).bind("id", member.incarnation())
                    .map((rs, _) -> rs.getLong("pending") + rs.getLong("transactions") + rs.getLong("queries")).one();
            assertThat(obligations).isPositive();
            oldSealer.rollback();
            completion.get(5, TimeUnit.SECONDS);
        }
        assertThat(first.obligations(POOL, "i-1").orElseThrow().activeQueries()).isEqualTo(1);
    }

    private Jdbi repeatableReadDatabase()
    {
        return Jdbi.create(() -> {
            Connection connection = DriverManager.getConnection(fixtureUrl, fixtureUsername, fixturePassword);
            connection.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
            return connection;
        });
    }

    private void awaitDatabaseWaiter(int blockingPid)
            throws InterruptedException
    {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            boolean blocked = database.withHandle(handle -> handle.createQuery("SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE :pid = ANY (pg_blocking_pids(pid)))")
                    .bind("pid", blockingPid).mapTo(Boolean.class).one());
            if (blocked) {
                return;
            }
            Thread.sleep(10);
        }
        throw new AssertionError("The operation did not reach the admission barrier");
    }
}
