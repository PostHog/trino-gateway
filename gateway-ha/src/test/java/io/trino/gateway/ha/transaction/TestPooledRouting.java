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

import io.airlift.http.client.HttpClient;
import io.airlift.http.client.HttpClientConfig;
import io.airlift.http.client.StringResponseHandler.StringResponse;
import io.airlift.http.client.jetty.JettyHttpClient;
import io.trino.gateway.ha.clustermonitor.ClusterStats;
import io.trino.gateway.ha.clustermonitor.ExternalLoad;
import io.trino.gateway.ha.clustermonitor.FakePrometheus;
import io.trino.gateway.ha.clustermonitor.PrometheusClusterLoadSource;
import io.trino.gateway.ha.clustermonitor.TrinoStatus;
import io.trino.gateway.ha.config.DataStoreConfiguration;
import io.trino.gateway.ha.config.HaGatewayConfiguration;
import io.trino.gateway.ha.config.MonitorConfiguration;
import io.trino.gateway.ha.config.ProxyBackendConfiguration;
import io.trino.gateway.ha.config.RoutingConfiguration;
import io.trino.gateway.ha.handler.schema.RoutingTargetResponse;
import io.trino.gateway.ha.router.GatewayBackendManager;
import io.trino.gateway.ha.router.HostnameRoutingGroupSelector;
import io.trino.gateway.ha.router.RoutingGroupSelector;
import io.trino.gateway.ha.router.RoutingManager;
import io.trino.gateway.ha.router.schema.RoutingSelectorResponse;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.ws.rs.WebApplicationException;
import okhttp3.mockwebserver.MockResponse;
import org.jdbi.v3.core.Jdbi;
import org.jdbi.v3.core.statement.SqlLogger;
import org.jdbi.v3.core.statement.StatementContext;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.Isolated;
import org.testcontainers.containers.JdbcDatabaseContainer;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static io.trino.gateway.ha.util.TestcontainersUtils.createPostgreSqlContainer;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.jdbi.v3.core.statement.SqlLogger.NOP_SQL_LOGGER;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Pooled eligibility and bounded pre-dispatch reselection, wired end to end: a real
 * {@link TransactionAwarenessService} resolves real requests against a real PostgreSQL lifecycle
 * state. Only the coordinator HTTP probe and the backend registry are test doubles.
 */
@TestInstance(PER_CLASS)
@Execution(SAME_THREAD)
@Isolated
class TestPooledRouting
{
    private static final String POOL = "pool-a";
    private static final String PLAN_HASH = "c".repeat(64);
    private static final String DOMAIN = "dw.example.test";
    private static final String CANARY_DOMAIN = "canary.example.test";
    private static final String CANARY_HOST = "acme." + CANARY_DOMAIN;

    private static final String AUTHORIZATION = "Basic " + Base64.getEncoder().encodeToString("tenant:secret".getBytes(UTF_8));

    private final String schema = "pool_routing_test_" + UUID.randomUUID().toString().replace("-", "");
    private JdbcDatabaseContainer<?> container;
    private Jdbi admin;
    private Jdbi database;
    private PoolStore pools;
    private HaGatewayConfiguration configuration;
    private TransactionAwarenessService service;
    private TransactionLifecycleStats lifecycleStats;
    private GatewayBackendManager backendManager;
    private RoutingManager routingManager;
    private HttpClient httpClient;
    private RoutingGroupSelector selector;
    private boolean schemaCreated;
    private long epoch;
    private int configurations;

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
        for (String version : new String[] {
                "V7__transaction_awareness.sql", "V8__backend_incarnation_history.sql", "V9__query_capabilities.sql",
                "V10__drain_obligation_indexes.sql", "V11__cell_rollout_operations.sql", "V12__pool_member_lifecycle.sql",
                "V13__pool_tenant_principals.sql", "V17__pool_canary_lead.sql", "V18__affinity_tenant_admissions.sql",
        }) {
            try (var migration = requireNonNull(getClass().getResourceAsStream("/postgresql/" + version))) {
                String sql = new String(migration.readAllBytes(), StandardCharsets.UTF_8);
                database.useHandle(handle -> handle.createScript(sql).execute());
            }
        }
        pools = new PoolStore(database);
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
    void setupService()
    {
        database.useHandle(handle -> handle.execute(
                """
                TRUNCATE pool_tenant_principal, pool_publication_receipt, pool_publication, pool_tenant_admission, pool_failure_receipt,
                  pool_member_certificate, pool_operation, pool, transaction_rollout, transaction_route,
                  transaction_admission, transaction_query_capability, transaction_query, transaction_binding, transaction_backend
                """));
        epoch = 3;
        configuration = new HaGatewayConfiguration();
        DataStoreConfiguration dataStore = new DataStoreConfiguration();
        dataStore.setJdbcUrl("jdbc:postgresql://localhost/pooled_routing_test");
        configuration.setDataStore(dataStore);
        configuration.getTransactionAwareness().setEnabled(true);
        configuration.getTransactionAwareness().setIdentityKey("synthetic-identity-key-for-pooled-routing-tests");
        configuration.getTransactionAwareness().setAdminToken("synthetic-admin-token-for-pooled-routing-tests");
        configuration.getTransactionAwareness().getPool().setEnabled(true);
        configuration.getTransactionAwareness().getPool().setMaxPreDispatchCandidates(3);
        configuration.getTransactionAwareness().getPool().setCanaryHostDomains(List.of(CANARY_DOMAIN));
        backendManager = mock(GatewayBackendManager.class);
        routingManager = mock(RoutingManager.class);
        httpClient = mock(HttpClient.class);
        selector = mock(RoutingGroupSelector.class);
        when(selector.findRoutingDestination(any())).thenReturn(new RoutingSelectorResponse(POOL));
        when(routingManager.getBackEndHealth(anyString())).thenReturn(Optional.of(TrinoStatus.HEALTHY));
        lifecycleStats = new TransactionLifecycleStats();
        service = new TransactionAwarenessService(configuration, database, backendManager, httpClient, selector, lifecycleStats);
        service.setRoutingManager(routingManager);
        pools.configurePool(
                POOL,
                guard("op-configure", "configure"),
                new PoolStore.PoolSpec("POOLED", 1, 3, 1, 1, "r-1", false),
                false);
    }

    @AfterEach
    void shutdownService()
    {
        service.shutdown();
    }

    @Test
    void newWorkOnlyReachesCertifiedActiveMembersAndSpreadsAcrossThem()
    {
        member("i-1", true);
        member("i-2", true);
        member("i-3", false);
        probeSucceeds();

        Set<String> selected = new HashSet<>();
        for (int attempt = 0; attempt < 30; attempt++) {
            selected.add(resolve().routingDestination().clusterHost());
        }
        assertThat(selected).containsExactlyInAnyOrder("http://i-1.example.test", "http://i-2.example.test");
    }

    @Test
    void aPreparingMemberIsNeverSelectedEvenWhenItIsTheOnlyBackend()
    {
        member("i-1", false);
        probeSucceeds();
        assertThatThrownBy(this::resolve).isInstanceOfSatisfying(WebApplicationException.class, failure -> {
            assertThat(failure.getResponse().getStatus()).isEqualTo(503);
            assertThat(failure.getResponse().getHeaderString("X-Trino-Gateway-Error")).isEqualTo("ROUTING_STATE_NOT_ACTIVE");
        });
    }

    @Test
    void aDrainingMemberLeavesTheCandidateListWithoutAnAvoidableError()
    {
        member("i-1", true);
        member("i-2", true);
        probeSucceeds();
        drain("i-1");

        for (int attempt = 0; attempt < 10; attempt++) {
            assertThat(resolve().routingDestination().clusterHost()).isEqualTo("http://i-2.example.test");
        }
    }

    @Test
    void anInactiveLegacyRegistrationStillRoutesOnceTheMemberIsCertified()
    {
        // A pooled member's legacy registration is created inactive and is never activated through the
        // legacy route: doing so would make it routable with no certified admission. Eligibility comes
        // only from the pooled protocol, so an inactive registration must still route after admit.
        member("i-1", true);
        registerBackendsInactive();
        probeSucceeds();
        for (int attempt = 0; attempt < 5; attempt++) {
            assertThat(resolve().routingDestination().clusterHost()).isEqualTo("http://i-1.example.test");
        }
    }

    @Test
    void aMemberWithNoLegacyRegistrationAtAllIsNotSelected()
    {
        member("i-1", true);
        member("i-2", true);
        probeSucceeds();
        // i-1 has no Gateway backend registration, so the Gateway has no endpoint record for it.
        when(backendManager.getAllBackends()).thenReturn(List.of(backend("i-2")));
        for (int attempt = 0; attempt < 10; attempt++) {
            assertThat(resolve().routingDestination().clusterHost()).isEqualTo("http://i-2.example.test");
        }
    }

    @Test
    void cachedHealthOnlyOrdersCandidatesAndCannotExcludeAnEligibleMember()
    {
        member("i-1", true);
        probeSucceeds();
        when(routingManager.getBackEndHealth(anyString())).thenReturn(Optional.of(TrinoStatus.UNHEALTHY));
        assertThat(resolve().routingDestination().clusterHost()).isEqualTo("http://i-1.example.test");
        when(routingManager.getBackEndHealth(anyString())).thenReturn(Optional.empty());
        assertThat(resolve().routingDestination().clusterHost()).isEqualTo("http://i-1.example.test");
    }

    @Test
    void loadAwareRoutingSendsMoreWorkToLessLoadedHealthyMembers()
    {
        enableLoadAwareRouting();
        member("i-1", true);
        member("i-2", true);
        member("i-3", true);
        probeSucceeds();
        // Loads: i-2 = 2 * 1.05 = 2.1, i-1 = 5, i-3 = 10 * 1.9 = 19.
        stats("i-1", 5, 0, 0, 100);
        stats("i-2", 0, 2, 5, 100);
        stats("i-3", 0, 10, 90, 100);
        service.setRandom(new Random(7));
        AtomicLong clockNanos = new AtomicLong(1_000_000_000L);
        service.setNanoTime(clockNanos::get);

        // Across arrivals spaced past local-penalty decay, inverse-load top-2 weighting sends more work
        // to i-2 (2.1) than i-1 (5.0), and zero work to heavily loaded i-3 (19.0).
        Map<String, Integer> spaced = new HashMap<>();
        for (int attempt = 0; attempt < 150; attempt++) {
            clockNanos.addAndGet(java.util.concurrent.TimeUnit.MINUTES.toNanos(5));
            spaced.merge(resolve().routingDestination().clusterHost(), 1, Integer::sum);
        }
        assertThat(spaced.getOrDefault("http://i-2.example.test", 0)).isGreaterThan(spaced.getOrDefault("http://i-1.example.test", 0));
        assertThat(spaced.getOrDefault("http://i-1.example.test", 0)).isPositive();
        assertThat(spaced.getOrDefault("http://i-3.example.test", 0)).isZero();

        // Across a sustained instantaneous burst without a stats refresh, i-3 receives zero early work
        // and local dispatch accounting equalizes total effective load so both less-loaded cells absorb
        // more work than heavily loaded i-3.
        clockNanos.addAndGet(java.util.concurrent.TimeUnit.MINUTES.toNanos(5));
        Map<String, Integer> burst = new HashMap<>();
        for (int attempt = 0; attempt < 15; attempt++) {
            burst.merge(resolve().routingDestination().clusterHost(), 1, Integer::sum);
        }
        assertThat(burst.getOrDefault("http://i-3.example.test", 0)).isZero();
        for (int attempt = 15; attempt < 300; attempt++) {
            burst.merge(resolve().routingDestination().clusterHost(), 1, Integer::sum);
        }
        int leastLoaded = burst.getOrDefault("http://i-2.example.test", 0);
        int middle = burst.getOrDefault("http://i-1.example.test", 0);
        int mostLoaded = burst.getOrDefault("http://i-3.example.test", 0);
        assertThat(leastLoaded).isGreaterThan(mostLoaded);
        assertThat(middle).isGreaterThan(mostLoaded);
    }

    @Test
    void loadAwareRoutingCountsRunningQueriesThatReserveLittleMemory()
    {
        enableLoadAwareRouting();
        member("i-1", true);
        member("i-2", true);
        member("i-3", true);
        probeSucceeds();
        // CPU-bound queries reserve almost no memory. Loads: i-3 = 0, i-2 = 1, i-1 = 6 * 1.0009.
        stats("i-1", 0, 6, 9, 10_000);
        stats("i-2", 0, 1, 0, 10_000);
        stats("i-3", 0, 0, 0, 10_000);
        service.setRandom(new Random(7));
        AtomicLong clockNanos = new AtomicLong(1_000_000_000L);
        service.setNanoTime(clockNanos::get);

        // With decay between arrivals, the idle member (0 running) is always picked first.
        for (int attempt = 0; attempt < 10; attempt++) {
            clockNanos.addAndGet(java.util.concurrent.TimeUnit.MINUTES.toNanos(5));
            assertThat(resolve().routingDestination().clusterHost()).isEqualTo("http://i-3.example.test");
        }

        // During an instantaneous burst, early arrivals fill i-3 and i-2 before i-1 (6 running),
        // and over 300 arrivals both less-loaded cells absorb more work than busy i-1.
        clockNanos.addAndGet(java.util.concurrent.TimeUnit.MINUTES.toNanos(5));
        assertThat(resolve().routingDestination().clusterHost()).isEqualTo("http://i-3.example.test");
        Map<String, Integer> selected = new HashMap<>();
        selected.put("http://i-3.example.test", 1);
        for (int attempt = 1; attempt < 6; attempt++) {
            selected.merge(resolve().routingDestination().clusterHost(), 1, Integer::sum);
        }
        assertThat(selected.getOrDefault("http://i-1.example.test", 0)).isZero();
        for (int attempt = 6; attempt < 300; attempt++) {
            selected.merge(resolve().routingDestination().clusterHost(), 1, Integer::sum);
        }
        int idle = selected.getOrDefault("http://i-3.example.test", 0);
        int single = selected.getOrDefault("http://i-2.example.test", 0);
        int busy = selected.getOrDefault("http://i-1.example.test", 0);
        assertThat(idle).isGreaterThan(busy);
        assertThat(single).isGreaterThan(busy);

        // Between single (1 running) and busy (6 running) with i-3 unhealthy, single gets the clear majority.
        when(routingManager.getBackEndHealth("backend-i-3")).thenReturn(Optional.of(TrinoStatus.UNHEALTHY));
        Map<String, Integer> loadedPair = new HashMap<>();
        for (int attempt = 0; attempt < 100; attempt++) {
            clockNanos.addAndGet(java.util.concurrent.TimeUnit.MINUTES.toNanos(5));
            loadedPair.merge(resolve().routingDestination().clusterHost(), 1, Integer::sum);
        }
        assertThat(loadedPair.getOrDefault("http://i-2.example.test", 0))
                .isGreaterThan(3 * loadedPair.getOrDefault("http://i-1.example.test", 0));
    }

    @Test
    void loadAwareRoutingNormalizesByPrometheusWorkerCountAndDecaysLocalPenalty()
            throws Exception
    {
        enableLoadAwareRouting();
        member("i-1", true);
        member("i-2", true);
        probeSucceeds();
        AtomicLong clockNanos = new AtomicLong(1_000_000_000L);
        service.setNanoTime(clockNanos::get);
        service.setRandom(new Random(17));
        try (FakePrometheus prometheus = new FakePrometheus();
                JettyHttpClient client = new JettyHttpClient(new HttpClientConfig())) {
            // i-1 has 4 running / 8 workers = 0.5; i-2 has 3 running / 4 workers = 0.75.
            prometheus.vector("queued", Map.of("backend-i-1", "0", "backend-i-2", "0"));
            prometheus.vector("running", Map.of("backend-i-1", "4", "backend-i-2", "3"));
            prometheus.vector("workers", Map.of("backend-i-1", "8", "backend-i-2", "4"));
            MonitorConfiguration monitor = new MonitorConfiguration();
            monitor.setLoadPrometheusUrl(prometheus.baseUrl());
            monitor.setLoadQueuedQueriesQuery("queued");
            monitor.setLoadRunningQueriesQuery("running");
            monitor.setLoadWorkerCountQuery("workers");
            List<ClusterStats> enriched = new PrometheusClusterLoadSource(client, monitor, true).enrich(List.of(
                    healthOnly("backend-i-1"), healthOnly("backend-i-2")));
            for (ClusterStats stats : enriched) {
                when(routingManager.getClusterStats(stats.clusterId())).thenReturn(Optional.of(stats));
            }
            // i-1 has 4 running / 8 workers = 0.5; i-2 has 3 running / 4 workers = 0.75.
            // Across arrivals spaced past local-penalty decay, inverse-load top-2 weighting sends more
            // work to i-1 (lower per-worker load) while still spreading some work to i-2.
            Map<String, Integer> counts = new HashMap<>();
            for (int i = 0; i < 60; i++) {
                clockNanos.addAndGet(java.util.concurrent.TimeUnit.MINUTES.toNanos(5));
                counts.merge(resolve().routingDestination().clusterHost(), 1, Integer::sum);
            }
            assertThat(counts.getOrDefault("http://i-1.example.test", 0))
                    .isGreaterThan(counts.getOrDefault("http://i-2.example.test", 0));
            assertThat(counts.getOrDefault("http://i-2.example.test", 0)).isPositive();
        }
    }

    @Test
    void loadAwareRoutingSpreadsNewWorkInsteadOfHerdingOnTheLeastLoadedMember()
    {
        enableLoadAwareRouting();
        for (int member = 1; member <= 3; member++) {
            member("i-" + member, true);
        }
        probeSucceeds();
        stats("i-1", 0, 0, 0, 100);
        stats("i-2", 1, 0, 0, 100);
        stats("i-3", 2, 0, 0, 100);
        service.setRandom(new Random(11));
        Set<String> selected = new HashSet<>();
        for (int attempt = 0; attempt < 60; attempt++) {
            selected.add(resolve().routingDestination().clusterHost());
        }
        // Strict lowest-load order selects only i-1 until the stats refresh.
        assertThat(selected).contains("http://i-1.example.test", "http://i-2.example.test");
    }

    @Test
    void loadAwareRoutingSpreadsNewWorkInATwoMemberPool()
    {
        enableLoadAwareRouting();
        member("i-1", true);
        member("i-2", true);
        probeSucceeds();
        stats("i-1", 0, 0, 0, 100);
        stats("i-2", 5, 0, 0, 100);
        service.setRandom(new Random(5));
        Map<String, Integer> selected = new HashMap<>();
        for (int attempt = 0; attempt < 200; attempt++) {
            selected.merge(resolve().routingDestination().clusterHost(), 1, Integer::sum);
        }
        // The more loaded member is first only when both draws select it (1/4).
        assertThat(selected.getOrDefault("http://i-2.example.test", 0)).isPositive();
        assertThat(selected.getOrDefault("http://i-1.example.test", 0)).isGreaterThan(selected.getOrDefault("http://i-2.example.test", 0));
    }

    @Test
    void loadAwareRoutingUsesThePrometheusLoadSourceAndUnknownLoadSortsLast()
            throws Exception
    {
        enableLoadAwareRouting();
        member("i-1", true);
        member("i-2", true);
        member("i-3", true);
        probeSucceeds();
        try (FakePrometheus prometheus = new FakePrometheus();
                JettyHttpClient client = new JettyHttpClient(new HttpClientConfig())) {
            prometheus.vector("queued", Map.of("backend-i-1", "9", "backend-i-2", "0"));
            prometheus.vector("running", Map.of("backend-i-1", "0", "backend-i-2", "2"));
            MonitorConfiguration monitor = new MonitorConfiguration();
            monitor.setLoadPrometheusUrl(prometheus.baseUrl());
            monitor.setLoadQueuedQueriesQuery("queued");
            monitor.setLoadRunningQueriesQuery("running");
            // The health monitor (for example INFO_API) gives health only. i-3 has no series.
            List<ClusterStats> enriched = new PrometheusClusterLoadSource(client, monitor, true).enrich(List.of(
                    healthOnly("backend-i-1"), healthOnly("backend-i-2"), healthOnly("backend-i-3")));
            for (ClusterStats stats : enriched) {
                assertThat(stats.trinoStatus()).isEqualTo(TrinoStatus.HEALTHY);
                when(routingManager.getClusterStats(stats.clusterId())).thenReturn(Optional.of(stats));
            }
            service.setRandom(new Random(3));
            Map<String, Integer> counts = new HashMap<>();
            for (int attempt = 0; attempt < 270; attempt++) {
                counts.merge(resolve().routingDestination().clusterHost(), 1, Integer::sum);
            }
            // Loads: i-2 = 2, i-1 = 9, i-3 unknown (bounded exploration share).
            assertThat(counts.getOrDefault("http://i-2.example.test", 0)).isGreaterThan(counts.getOrDefault("http://i-1.example.test", 0));
            assertThat(counts.getOrDefault("http://i-1.example.test", 0)).isGreaterThan(counts.getOrDefault("http://i-3.example.test", 0));
            assertThat(counts.getOrDefault("http://i-3.example.test", 0)).isPositive();
            // The source fails: all loads are unknown, and routing still spreads over all members.
            prometheus.respond("queued", () -> new MockResponse().setResponseCode(503));
            for (ClusterStats stats : new PrometheusClusterLoadSource(client, monitor, true).enrich(enriched)) {
                assertThat(stats.trinoStatus()).isEqualTo(TrinoStatus.HEALTHY);
                when(routingManager.getClusterStats(stats.clusterId())).thenReturn(Optional.of(stats));
            }
            Set<String> selected = new HashSet<>();
            for (int attempt = 0; attempt < 60; attempt++) {
                selected.add(resolve().routingDestination().clusterHost());
            }
            assertThat(selected).hasSize(3);
        }
    }

    private static ClusterStats healthOnly(String name)
    {
        return ClusterStats.builder(name).trinoStatus(TrinoStatus.HEALTHY).routingGroup(POOL).build();
    }

    @Test
    void loadAwareRoutingSpreadsEqualLoadsAndKeepsHealthFirst()
    {
        enableLoadAwareRouting();
        member("i-1", true);
        member("i-2", true);
        member("i-3", true);
        probeSucceeds();
        stats("i-1", 1, 0, 0, 100);
        stats("i-2", 1, 0, 0, 100);
        stats("i-3", 0, 0, 0, 100);
        when(routingManager.getBackEndHealth("backend-i-3")).thenReturn(Optional.of(TrinoStatus.UNHEALTHY));
        Set<String> selected = new HashSet<>();
        for (int attempt = 0; attempt < 40; attempt++) {
            selected.add(resolve().routingDestination().clusterHost());
        }
        assertThat(selected).containsExactlyInAnyOrder("http://i-1.example.test", "http://i-2.example.test");
    }

    @Test
    void loadAwareRoutingPrefersMembersWithStatsAndNeverFailsWithoutThem()
    {
        enableLoadAwareRouting();
        member("i-1", true);
        member("i-2", true);
        probeSucceeds();
        stats("i-2", 50, 50, 100, 100);
        service.setRandom(new Random(13));
        Map<String, Integer> counts = new HashMap<>();
        for (int attempt = 0; attempt < 100; attempt++) {
            counts.merge(resolve().routingDestination().clusterHost(), 1, Integer::sum);
        }
        // Unknown load is the highest load: i-1 is first only when both draws select it (1/4).
        assertThat(counts.getOrDefault("http://i-2.example.test", 0)).isGreaterThan(2 * counts.getOrDefault("http://i-1.example.test", 0));
        when(routingManager.getClusterStats(anyString())).thenReturn(Optional.empty());
        Set<String> selected = new HashSet<>();
        for (int attempt = 0; attempt < 30; attempt++) {
            selected.add(resolve().routingDestination().clusterHost());
        }
        assertThat(selected).containsExactlyInAnyOrder("http://i-1.example.test", "http://i-2.example.test");
    }

    @Test
    void disabledLoadAwareRoutingIgnoresLoad()
    {
        member("i-1", true);
        member("i-2", true);
        probeSucceeds();
        stats("i-1", 100, 100, 100, 100);
        stats("i-2", 0, 0, 0, 100);
        Set<String> selected = new HashSet<>();
        for (int attempt = 0; attempt < 30; attempt++) {
            selected.add(resolve().routingDestination().clusterHost());
        }
        assertThat(selected).containsExactlyInAnyOrder("http://i-1.example.test", "http://i-2.example.test");
    }

    @Test
    void reselectionIsBoundedAndOnlyHappensBeforeDispatch()
    {
        member("i-1", true);
        member("i-2", true);
        member("i-3", true);
        member("i-4", true);
        probeSucceeds();
        // Every member stops admitting between the advisory snapshot and the admission attempt.
        database.useHandle(handle -> handle.createUpdate("UPDATE transaction_backend SET state = 'DRAINING' WHERE pool_id = :pool")
                .bind("pool", POOL).execute());

        assertThatThrownBy(this::resolve).isInstanceOfSatisfying(WebApplicationException.class, failure -> {
            assertThat(failure.getResponse().getStatus()).isEqualTo(503);
            assertThat(failure.getResponse().getHeaderString("X-Trino-Gateway-Error")).isEqualTo("ROUTING_STATE_NOT_ACTIVE");
        });
        // Bounded: at most maxPreDispatchCandidates attempts, and no admission row survives a rejection.
        long admissions = database.withHandle(handle -> handle.createQuery("SELECT count(*) FROM transaction_admission").mapTo(Long.class).one());
        assertThat(admissions).isZero();
    }

    @Test
    void aSuccessfulAdmissionRecordsExactlyOneDurableAdmissionForTheSelectedIncarnation()
    {
        member("i-1", true);
        probeSucceeds();
        RoutingTargetResponse response = resolve();
        assertThat(response.routingDestination().clusterHost()).isEqualTo("http://i-1.example.test");
        List<String> incarnations = database.withHandle(handle -> handle.createQuery(
                """
                SELECT b.instance_id FROM transaction_admission a JOIN transaction_backend b USING (incarnation)
                """).mapTo(String.class).list());
        assertThat(incarnations).containsExactly("i-1");
    }

    @Test
    void aRestartedCoordinatorProcessCannotServeTheOldIncarnation()
    {
        member("i-1", true);
        probeReturns("{\"coordinator\":true,\"starting\":false,\"nodeId\":\"node-i-1\",\"coordinatorId\":\"zzzzz\"}");
        assertThatThrownBy(this::resolve).isInstanceOfSatisfying(
                WebApplicationException.class,
                failure -> assertThat(failure.getResponse().getStatus()).isEqualTo(409));
    }

    @Test
    void aNonPooledGroupCannotFallBackToAnActiveLegacyBackend()
    {
        database.useHandle(handle -> handle.createUpdate("UPDATE pool SET api_mode = 'LEGACY' WHERE pool_id = :pool").bind("pool", POOL).execute());
        ProxyBackendConfiguration backend = backend("legacy");
        when(backendManager.getBackendByName("backend-legacy")).thenReturn(Optional.of(backend));
        when(backendManager.getAllBackends()).thenReturn(List.of(backend));
        probeReturns("{\"coordinator\":true,\"starting\":false,\"nodeId\":\"node-legacy\",\"coordinatorId\":\"abcde\"}");

        assertThatThrownBy(this::resolve).isInstanceOfSatisfying(WebApplicationException.class, failure -> {
            assertThat(failure.getResponse().getStatus()).isEqualTo(503);
            assertThat(failure.getResponse().getHeaderString("X-Trino-Gateway-Error")).isEqualTo("ROUTING_STATE_NOT_ACTIVE");
        });
        long admissions = database.withHandle(handle -> handle.createQuery("SELECT count(*) FROM transaction_admission").mapTo(Long.class).one());
        assertThat(admissions).isZero();
    }

    // --------------------------------------------------------------------------------------------
    // Deny-only tenant admission restriction

    @Test
    void tenantAffinityUsesThePublishedTenantAcrossLoginsAndIgnoresQuotaQueues()
            throws Exception
    {
        // Keep the legacy queue-sensitive scorer available for operational logins.
        configuration.getRouting().setLoadAwarePooledRoutingEnabled(true);
        configuration.getRouting().setOrgAffinityPooledRoutingEnabled(true);
        enableTenantGate();
        member("i-1", true);
        member("i-2", true);
        member("i-3", true);
        probeSucceeds();
        publishPrincipals("org-42", "acme", "acme.root", "acme.analyst", "acme.user");
        admitTenant("org-42");
        try (FakePrometheus prometheus = new FakePrometheus();
                JettyHttpClient client = new JettyHttpClient(new HttpClientConfig())) {
            prometheus.vector("queued", Map.of("backend-i-1", "4", "backend-i-2", "0", "backend-i-3", "100"));
            prometheus.vector("running", Map.of("backend-i-1", "2", "backend-i-2", "0", "backend-i-3", "10"));
            prometheus.vector("reserved", Map.of("backend-i-1", "20", "backend-i-2", "20", "backend-i-3", "95"));
            prometheus.vector("max", Map.of("backend-i-1", "100", "backend-i-2", "100", "backend-i-3", "100"));
            double now = System.currentTimeMillis() / 1000.0;
            prometheus.vector("raw", now, Map.of("backend-i-1", "0.20", "backend-i-2", "0.20", "backend-i-3", "0.20"));
            prometheus.vector("timestamp", now, Map.of("backend-i-1", String.valueOf(now), "backend-i-2", String.valueOf(now), "backend-i-3", String.valueOf(now)));
            MonitorConfiguration monitor = new MonitorConfiguration();
            monitor.setLoadPrometheusUrl(prometheus.baseUrl());
            monitor.setLoadQueuedQueriesQuery("queued");
            monitor.setLoadRunningQueriesQuery("running");
            monitor.setLoadReservedMemoryQuery("reserved");
            monitor.setLoadMaxMemoryQuery("max");
            monitor.setLoadRawMemoryPressureQuery("raw");
            monitor.setLoadRawMemoryPressureTimestampQuery("timestamp");
            PrometheusClusterLoadSource source = new PrometheusClusterLoadSource(client, monitor, true, true);
            List<ClusterStats> health = List.of("i-1", "i-2", "i-3").stream()
                    .map(name -> healthOnly("backend-" + name).toBuilder().proxyTo("http://" + name + ".example.test").build())
                    .toList();
            // The quota-blocked home reports 95% CPU in its legacy memory signal and 20% real memory.
            publishStats(source.enrich(health));
            publishStats(source.enrich(health));
        }

        for (String user : List.of("root", "analyst", "svc_" + "a".repeat(24))) {
            assertThat(resolveAs(user, "acme." + DOMAIN, Map.of()).routingDestination().clusterHost())
                    .isEqualTo("http://i-3.example.test");
        }
        assertThat(resolveAs("acme.user", "trino." + DOMAIN, Map.of()).routingDestination().clusterHost())
                .isEqualTo("http://i-3.example.test");
        expectTenantAuthChallenge(() -> resolveAs("acme.unknown", "trino." + DOMAIN, Map.of()));
    }

    @Test
    void distinctScrapesSpillWithATrailingSlashAndARetryToHomeIsAHomeHit()
            throws Exception
    {
        configuration.getRouting().setOrgAffinityPooledRoutingEnabled(true);
        enableTenantGate();
        for (String name : List.of("i-1", "i-2", "i-3")) {
            member(name, true);
        }
        publishPrincipals("org-42", "acme", "acme.analyst");
        admitTenant("org-42");
        probeSucceeds();
        try (FakePrometheus prometheus = new FakePrometheus();
                JettyHttpClient client = new JettyHttpClient(new HttpClientConfig())) {
            MonitorConfiguration monitor = new MonitorConfiguration();
            monitor.setLoadPrometheusUrl(prometheus.baseUrl());
            monitor.setLoadRawMemoryPressureQuery("raw");
            monitor.setLoadRawMemoryPressureTimestampQuery("timestamp");
            var source = new PrometheusClusterLoadSource(client, monitor, false, true);
            var stats = List.of("i-1", "i-2", "i-3").stream()
                    .map(name -> healthOnly("backend-" + name).toBuilder().proxyTo("http://" + name + ".example.test/").build())
                    .toList();
            long epoch = System.currentTimeMillis() / 1000 - 3;
            Map<String, String> pressure = Map.of("backend-i-1", "0.20", "backend-i-2", "0.20", "backend-i-3", "0.95");
            for (long evaluation : List.of(epoch, epoch, epoch + 1)) {
                prometheus.vector("raw", (double) evaluation, pressure);
                prometheus.vector("timestamp", (double) evaluation, scrapeTimes(epoch));
                publishStats(source.enrich(stats));
            }
            assertThat(resolveAs("analyst", "acme." + DOMAIN, Map.of()).routingDestination().clusterHost()).isEqualTo("http://i-3.example.test");

            prometheus.vector("raw", (double) (epoch + 2), pressure);
            prometheus.vector("timestamp", (double) (epoch + 2), scrapeTimes(epoch + 2));
            publishStats(source.enrich(stats));
            assertThat(resolveAs("analyst", "acme." + DOMAIN, Map.of()).routingDestination().clusterHost()).isEqualTo("http://i-1.example.test");
        }

        AtomicBoolean drained = new AtomicBoolean();
        when(backendManager.getAllBackends()).thenAnswer(_ -> {
            if (drained.compareAndSet(false, true)) {
                drain("i-1");
            }
            return List.of(backend("i-1"), backend("i-2"), backend("i-3"));
        });
        assertThat(resolveAs("analyst", "acme." + DOMAIN, Map.of()).routingDestination().clusterHost()).isEqualTo("http://i-3.example.test");
        assertThat(lifecycleStats.getAffinityHomeHits().getTotalCount()).isEqualTo(2);
        assertThat(lifecycleStats.getAffinityMemoryPressureSpillovers().getTotalCount()).isEqualTo(1);
        assertThat(lifecycleStats.getAffinityUnavailablePrimarySpillovers().getTotalCount()).isZero();
    }

    private static Map<String, String> scrapeTimes(long epochSeconds)
    {
        String timestamp = String.valueOf(epochSeconds);
        return Map.of("backend-i-1", timestamp, "backend-i-2", timestamp, "backend-i-3", timestamp);
    }

    @Test
    void affinitySkipsUnavailableMembersAndRetriesAPreDispatchDrain()
    {
        configuration.getRouting().setOrgAffinityPooledRoutingEnabled(true);
        enableTenantGate();
        for (String instance : List.of("i-1", "i-2", "i-3")) {
            member(instance, true);
        }
        publishPrincipals("org-42", "acme", "acme.analyst");
        admitTenant("org-42");
        probeSucceeds();

        when(routingManager.getBackEndHealth("backend-i-3")).thenReturn(Optional.of(TrinoStatus.UNHEALTHY));
        assertThat(resolveAs("analyst", "acme." + DOMAIN, Map.of()).routingDestination().clusterHost()).isEqualTo("http://i-1.example.test");
        when(routingManager.getBackEndHealth("backend-i-3")).thenReturn(Optional.of(TrinoStatus.HEALTHY));
        when(routingManager.getClusterStats("backend-i-3")).thenReturn(Optional.of(healthOnly("backend-i-3").toBuilder()
                .externalLoad(Optional.of(new ExternalLoad(
                        OptionalInt.empty(),
                        OptionalInt.empty(),
                        OptionalLong.empty(),
                        OptionalLong.empty(),
                        OptionalInt.of(0))))
                .build()));
        assertThat(resolveAs("analyst", "acme." + DOMAIN, Map.of()).routingDestination().clusterHost()).isEqualTo("http://i-1.example.test");
        when(routingManager.getClusterStats("backend-i-3")).thenReturn(Optional.empty());
        assertThat(resolveAs("analyst", "acme." + DOMAIN, Map.of()).routingDestination().clusterHost()).isEqualTo("http://i-3.example.test");

        AtomicBoolean drained = new AtomicBoolean();
        when(backendManager.getAllBackends()).thenAnswer(_ -> {
            if (drained.compareAndSet(false, true)) {
                drain("i-3");
            }
            return List.of(backend("i-1"), backend("i-2"), backend("i-3"));
        });
        List<String> bindingReads = new ArrayList<>();
        database.setSqlLogger(new SqlLogger()
        {
            @Override
            public void logAfterExecution(StatementContext context)
            {
                if (context.getRenderedSql().contains("pool_tenant_principal")) {
                    bindingReads.add(context.getRenderedSql());
                }
            }
        });
        try {
            assertThat(resolveAs("analyst", "acme." + DOMAIN, Map.of()).routingDestination().clusterHost()).isEqualTo("http://i-1.example.test");
            assertThat(bindingReads).satisfiesExactly(
                    sql -> assertThat(sql).contains("transaction_backend", "pool_tenant_principal"),
                    sql -> assertThat(sql).contains("pool_tenant_admission", "pool_tenant_principal"));
        }
        finally {
            database.setSqlLogger(NOP_SQL_LOGGER);
        }
        // The drained home is excluded at the next snapshot, and the second choice is unhealthy.
        when(routingManager.getBackEndHealth("backend-i-1")).thenReturn(Optional.of(TrinoStatus.UNHEALTHY));
        assertThat(resolveAs("analyst", "acme." + DOMAIN, Map.of()).routingDestination().clusterHost()).isEqualTo("http://i-2.example.test");
    }

    @Test
    void affinityUsesTheSameCanonicalTenantOnTheCanaryLane()
    {
        configuration.getRouting().setOrgAffinityPooledRoutingEnabled(true);
        enableTenantGate();
        pools.configurePool(
                POOL,
                guard("op-affinity-canary", "configure"),
                new PoolStore.PoolSpec("POOLED", 1, 3, 1, 1, "r-1", true, 2, "r-2"),
                true);
        member("i-3", true);
        lead("lead-1", true, "r-2");
        lead("lead-2", true, "r-2");
        publishPrincipals("org-42", "acme", "acme.root", "acme.analyst");
        admitTenant("org-42");
        probeSucceeds();

        assertThat(resolveAs("analyst", "acme." + DOMAIN, Map.of()).routingDestination().clusterHost()).isEqualTo("http://i-3.example.test");
        for (String user : List.of("root", "analyst", "svc_" + "a".repeat(24))) {
            assertThat(resolveAs(user, CANARY_HOST, Map.of()).routingDestination().clusterHost()).isEqualTo("http://lead-1.example.test");
        }
    }

    @Test
    void unboundBasicAndBearerLoginsUseLegacyOrderingWhenTenantAdmissionIsOff()
    {
        configuration.getRouting().setOrgAffinityPooledRoutingEnabled(true);
        configuration.getRouting().setLoadAwarePooledRoutingEnabled(true);
        configureTenantIdentity();
        restartService();
        member("i-1", true);
        member("i-2", true);
        probeSucceeds();
        stats("i-1", 30, 30, 0, 100);
        stats("i-2", 0, 0, 0, 100);
        assertThat(resolveAs("acme.unknown", DOMAIN, Map.of()).routingDestination().clusterHost()).isEqualTo("http://i-2.example.test");
        assertThat(resolveAs("__trino_ops", DOMAIN, Map.of()).routingDestination().clusterHost()).isEqualTo("http://i-2.example.test");
        Map<String, List<String>> bearer = Map.of("Authorization", List.of("Bearer unbound"));
        RoutingTargetResponse response = service.resolve(request(bearer));
        assertThat(response.routingDestination().clusterHost()).isEqualTo("http://i-2.example.test");
        service.completeRequest(response.modifiedRequest());
        assertThat(admissionCount()).isEqualTo(3);

        enableTenantGate();
        expectTenantAuthChallenge(() -> service.resolve(request(bearer)));
        expectTenantAuthChallenge(() -> resolveAs("acme.unknown", DOMAIN, Map.of()));
        assertThat(admissionCount()).isEqualTo(3);
        assertThat(lifecycleStats.getAffinityTenantRejections().getTotalCount()).isEqualTo(2);
    }

    @Test
    void emptyAffinityLaneReturnsTheSameStatusForMappedAndUnmappedCredentials()
    {
        configuration.getRouting().setOrgAffinityPooledRoutingEnabled(true);
        enableTenantGate();
        publishPrincipals("org-42", "acme", "acme.analyst");
        admitTenant("org-42");
        for (String principal : List.of("analyst", "unknown")) {
            expectStatus(503, "ROUTING_STATE_NOT_ACTIVE", () -> resolveAs(principal, "acme." + DOMAIN, Map.of()));
        }
    }

    @Test
    void aPoolWithAffinityAndNoTenantAdmissionRoutesUnboundLogins()
    {
        configuration.getRouting().setOrgAffinityPooledRoutingEnabled(true);
        configureTenantIdentity();
        restartService();
        member("i-1", true);
        probeSucceeds();
        assertThat(resolveAs("unbound", DOMAIN, Map.of()).routingDestination().clusterHost()).isEqualTo("http://i-1.example.test");
        assertThat(admissionCount()).isEqualTo(1);
    }

    @Test
    void aBindingChangedDuringSelectionMustObtainANewAffinityDecision()
    {
        configuration.getRouting().setOrgAffinityPooledRoutingEnabled(true);
        enableTenantGate();
        member("i-1", true);
        publishPrincipals("org-42", "acme", "acme.analyst");
        admitTenant("org-42");
        admitTenant("org-43");
        probeSucceeds();

        AtomicBoolean changed = new AtomicBoolean();
        when(backendManager.getAllBackends()).thenAnswer(_ -> {
            if (changed.compareAndSet(false, true)) {
                pools.publishTenantPrincipals(POOL, "org-42", guard("op-remove-user", "principals"), "rev-2", List.of("acme"));
                publishPrincipals("org-43", "other", "acme.analyst");
            }
            return List.of(backend("i-1"));
        });

        assertThat(resolveAs("analyst", "acme." + DOMAIN, Map.of()).routingDestination().clusterHost()).isEqualTo("http://i-1.example.test");
        assertThat(admissionCount()).isEqualTo(1);
        assertThat(lifecycleStats.getAffinityBindingChanges().getTotalCount()).isEqualTo(1);
    }

    @Test
    void aSecondBindingChangeReturnsRetryable503WithoutAdmitting()
    {
        configuration.getRouting().setOrgAffinityPooledRoutingEnabled(true);
        enableTenantGate();
        member("i-1", true);
        publishPrincipals("org-42", "acme", "acme.analyst");
        publishPrincipals("org-43", "other");
        admitTenant("org-42");
        admitTenant("org-43");
        probeSucceeds();

        AtomicInteger selections = new AtomicInteger();
        when(backendManager.getAllBackends()).thenAnswer(_ -> {
            int selection = selections.incrementAndGet();
            if (selection <= 2) {
                String oldTenant = selection == 1 ? "org-42" : "org-43";
                String newTenant = selection == 1 ? "org-43" : "org-42";
                pools.publishTenantPrincipals(POOL, oldTenant, guard("op-remove-" + selection, "principals"), "rev-2", List.of("anchor-" + oldTenant));
                pools.publishTenantPrincipals(POOL, newTenant, guard("op-bind-" + selection, "principals"), "rev-2", List.of("acme.analyst", "anchor-" + newTenant));
            }
            return List.of(backend("i-1"));
        });

        expectStatus(503, "ROUTING_STATE_TENANT_BINDING_CHANGED", () -> resolveAs("analyst", "acme." + DOMAIN, Map.of()));
        assertThat(selections.get()).isEqualTo(2);
        assertThat(lifecycleStats.getAffinityBindingChanges().getTotalCount()).isEqualTo(2);
        assertThat(admissionCount()).isZero();
    }

    @Test
    void affinityCountsOnlyTheSubmittedDispatch()
    {
        configuration.getRouting().setOrgAffinityPooledRoutingEnabled(true);
        enableTenantGate();
        member("i-1", true);
        publishPrincipals("org-42", "acme", "acme.analyst");
        admitTenant("org-42");
        probeSucceeds();

        var headers = Map.of(
                "Host", List.of("acme." + DOMAIN),
                "Authorization", List.of("Basic " + Base64.getEncoder().encodeToString("analyst:secret".getBytes(UTF_8))));
        var abandoned = service.resolve(request(headers));
        service.requestRejectedBeforeDispatch(abandoned.modifiedRequest());
        assertThat(lifecycleStats.getAffinityHomeHits().getTotalCount()).isZero();

        resolveAs("analyst", "acme." + DOMAIN, Map.of());
        assertThat(lifecycleStats.getAffinityHomeHits().getTotalCount()).isEqualTo(1);
    }

    @Test
    void legacyRoutingReadsMembershipWithoutLookingUpAffinityAndKeepsTheTenantGate()
    {
        enableTenantGate();
        member("i-1", true);
        probeSucceeds();
        publishPrincipals("org-42", "acme", "acme.analyst");
        admitTenant("org-42");
        List<String> routingReads = new ArrayList<>();
        database.setSqlLogger(new SqlLogger()
        {
            @Override
            public void logAfterExecution(StatementContext context)
            {
                String sql = context.getRenderedSql();
                if (sql.contains("FROM pool p") && sql.contains("transaction_backend")) {
                    routingReads.add(sql);
                }
            }
        });
        try {
            assertThat(resolveAs("analyst", "acme." + DOMAIN, Map.of()).routingDestination().clusterHost()).isEqualTo("http://i-1.example.test");
            expectTenantAuthChallenge(() -> resolveAs("unknown", "acme." + DOMAIN, Map.of()));
            assertThat(routingReads).hasSize(2).allSatisfy(sql -> assertThat(sql).doesNotContain("pool_tenant_principal"));
            assertThat(admissionCount()).isEqualTo(1);
        }
        finally {
            database.setSqlLogger(NOP_SQL_LOGGER);
        }
    }

    @Test
    void admissionRejectsAReplacedAffinityCandidate()
    {
        member("i-1", true);
        TransactionStore store = new TransactionStore(database);
        assertThatThrownBy(() -> store.admitPooledMember(POOL, "backend-i-1", "owner", null, UUID.randomUUID()))
                .isInstanceOfSatisfying(TransactionStore.StoreException.class, failure ->
                        assertThat(failure.code()).isEqualTo(TransactionStore.ErrorCode.CONFLICT));
        assertThat(admissionCount()).isZero();
    }
    // --------------------------------------------------------------------------------------------

    @Test
    void anAdmittedBareMappingCannotAdmitAnUnmappedQualifiedPrincipal()
    {
        enableTenantGate();
        member("i-1", true);
        probeSucceeds();
        // One tenant publishes a bare login and is admitted.
        publishPrincipals("org-bare", "warehouse-bare");
        admitTenant("org-bare");

        // A request to another warehouse's host presents the same user name. The coordinator qualifies
        // before it authenticates and checks only "warehouse-b.warehouse-bare", so the admitted bare
        // mapping says nothing about this request. The unmapped qualified principal must fail closed.
        expectTenantAuthChallenge(() -> resolveAs("warehouse-bare", "warehouse-b." + DOMAIN, Map.of()));
        assertThat(admissionCount()).isZero();

        // Publishing it for a tenant whose publication has not completed still refuses.
        publishPrincipals("org-b", "warehouse-b", "warehouse-b.warehouse-bare");
        expectTenantAuthChallenge(() -> resolveAs("warehouse-bare", "warehouse-b." + DOMAIN, Map.of()));

        // Only admitting that tenant lets the qualified principal through.
        admitTenant("org-b");
        assertThat(resolveAs("warehouse-bare", "warehouse-b." + DOMAIN, Map.of()).routingDestination().clusterHost())
                .isEqualTo("http://i-1.example.test");
    }

    @Test
    void anUnusedBareMappingCannotBlockAnAdmittedQualifiedPrincipal()
    {
        enableTenantGate();
        member("i-1", true);
        probeSucceeds();
        // The qualified principal is admitted; a same-named bare principal belongs to a tenant that is
        // still pending. The coordinator would never authenticate the bare name for this request, so
        // the pending tenant must not block it either.
        publishPrincipals("org-a", "warehouse-a", "warehouse-a.alice");
        admitTenant("org-a");
        publishPrincipals("org-pending", "alice");

        assertThat(resolveAs("alice", "warehouse-a." + DOMAIN, Map.of()).routingDestination().clusterHost())
                .isEqualTo("http://i-1.example.test");
    }

    @Test
    void anUnpublishedPrincipalIsRefusedAndAPublishedAdmittedOneRoutes()
    {
        enableTenantGate();
        member("i-1", true);
        probeSucceeds();

        // Nothing published for this principal: unknown fails closed, with no durable admission left.
        expectTenantAuthChallenge(() -> resolveAs("alice", "warehouse-one." + DOMAIN, Map.of()));
        assertThat(admissionCount()).isZero();

        // Published, but its tenant's publication has not completed yet.
        publishPrincipals("org-7", "warehouse-one", "warehouse-one.alice", "warehouse-one.bob");
        expectTenantAuthChallenge(() -> resolveAs("alice", "warehouse-one." + DOMAIN, Map.of()));

        admitTenant("org-7");
        // The qualified principal is published, so the request is dispatched.
        assertThat(resolveAs("alice", "warehouse-one." + DOMAIN, Map.of()).routingDestination().clusterHost())
                .isEqualTo("http://i-1.example.test");
        // Every published user of the same warehouse is covered by that one tenant record.
        assertThat(resolveAs("bob", "warehouse-one." + DOMAIN, Map.of()).routingDestination().clusterHost())
                .isEqualTo("http://i-1.example.test");
        // A user of that warehouse that was never published stays refused.
        expectTenantAuthChallenge(() -> resolveAs("carol", "warehouse-one." + DOMAIN, Map.of()));
    }

    @Test
    void aBareRootLoginIsAdmittedWhenItIsPublished()
    {
        enableTenantGate();
        member("i-1", true);
        probeSucceeds();
        // A tenant's root login is the bare warehouse name with no separator, and its tenant identifier
        // is unrelated to it. Only the published mapping can connect the two.
        publishPrincipals("org-42", "warehouse-one", "warehouse-one.alice");
        admitTenant("org-42");

        // Sent to the apex host, so the coordinator would authenticate the name as presented.
        assertThat(resolveAs("warehouse-one", DOMAIN, Map.of()).routingDestination().clusterHost())
                .isEqualTo("http://i-1.example.test");
        // And to the tenant host, where the coordinator qualifies it; both forms are candidates.
        assertThat(resolveAs("alice", "warehouse-one." + DOMAIN, Map.of()).routingDestination().clusterHost())
                .isEqualTo("http://i-1.example.test");
    }

    @Test
    void aForgedUserHeaderCannotAdmitAPendingPrincipal()
    {
        enableTenantGate();
        member("i-1", true);
        probeSucceeds();
        publishPrincipals("org-admitted", "warehouse-two", "warehouse-two.alice");
        admitTenant("org-admitted");
        publishPrincipals("org-pending", "warehouse-three", "warehouse-three.mallory");

        // The credential belongs to a tenant whose publication has not completed. Naming an admitted
        // principal in a user header is not evidence of authentication and changes nothing.
        expectTenantAuthChallenge(() -> resolveAs(
                "mallory",
                "warehouse-three." + DOMAIN,
                Map.of("X-Trino-User", List.of("warehouse-two.alice"), "X-Trino-Original-User", List.of("warehouse-two.alice"))));
        assertThat(admissionCount()).isZero();
    }

    @Test
    void aClientSuppliedForwardedHostNeverReachesTheCoordinator()
    {
        enableTenantGate();
        member("i-1", true);
        probeSucceeds();
        publishPrincipals("org-7", "warehouse-one", "warehouse-one.alice");
        admitTenant("org-7");

        RoutingTargetResponse response = resolveAs(
                "alice",
                "warehouse-one." + DOMAIN,
                Map.of("X-Forwarded-Host", List.of("warehouse-nine." + DOMAIN), "Forwarded", List.of("host=warehouse-nine." + DOMAIN)));
        assertThat(response.modifiedRequest().getHeader("X-Forwarded-Host")).isNull();
        assertThat(response.modifiedRequest().getHeader("Forwarded")).isNull();
        assertThat(Collections.list(response.modifiedRequest().getHeaderNames()))
                .noneMatch(name -> name.equalsIgnoreCase("X-Forwarded-Host") || name.equalsIgnoreCase("Forwarded"));
    }

    @Test
    void anExcludedHostLabelDoesNotQualifyAPrincipalIntoATenant()
    {
        enableTenantGate();
        member("i-1", true);
        probeSucceeds();
        // "internal" is an operational host, not a warehouse; the coordinator excludes it too, so the
        // qualified form must not become a candidate.
        publishPrincipals("org-7", "internal", "internal.alice");
        admitTenant("org-7");
        expectTenantAuthChallenge(() -> resolveAs("alice", "internal." + DOMAIN, Map.of()));
    }

    @Test
    void theRestrictionIsAbsentUntilThePoolEnablesIt()
    {
        member("i-1", true);
        probeSucceeds();
        // Default pool configuration has no tenant gate, so routing is unchanged.
        assertThat(resolveAs("alice", "tenant-a." + DOMAIN, Map.of()).routingDestination().clusterHost())
                .isEqualTo("http://i-1.example.test");
    }

    // --------------------------------------------------------------------------------------------
    // Canary lane
    // --------------------------------------------------------------------------------------------

    @Test
    void aCanaryHostOnlyReachesMembersOfTheCanaryRevision()
    {
        canary("r-2");
        member("old-1", true, "r-1");
        member("old-2", true, "r-1");
        lead("lead-1", true, "r-2");
        lead("lead-2", true, "r-2");
        probeSucceeds();
        service.setRandom(new Random(7));

        Set<String> canaryHosts = new HashSet<>();
        for (int attempt = 0; attempt < 40; attempt++) {
            canaryHosts.add(resolveAs("tenant", CANARY_HOST, Map.of()).routingDestination().clusterHost());
        }
        assertThat(canaryHosts).containsExactlyInAnyOrder("http://lead-1.example.test", "http://lead-2.example.test");

        // Every other request spreads over the main pool and never gets a lead.
        Set<String> ordinary = new HashSet<>();
        for (int attempt = 0; attempt < 40; attempt++) {
            ordinary.add(resolveAs("tenant", "acme." + DOMAIN, Map.of()).routingDestination().clusterHost());
        }
        assertThat(ordinary).containsExactlyInAnyOrder("http://old-1.example.test", "http://old-2.example.test");
    }

    @Test
    void aCanaryHostIsRefusedWhileNoMemberRunsTheCanaryBuild()
    {
        canary("r-2");
        member("old-1", true, "r-1");
        lead("lead-1", false, "r-2");
        probeSucceeds();

        expectStatus(503, "REVISION_NOT_SERVING", () -> resolveAs("tenant", CANARY_HOST, Map.of()));
        assertThat(admissionCount()).isZero();
        // The request never falls back to the main pool, and ordinary requests are unaffected.
        assertThat(resolveAs("tenant", "acme." + DOMAIN, Map.of()).routingDestination().clusterHost())
                .isEqualTo("http://old-1.example.test");

        lead("lead-2", true, "r-2");
        assertThat(resolveAs("tenant", CANARY_HOST, Map.of()).routingDestination().clusterHost()).isEqualTo("http://lead-2.example.test");
        drain("lead-2");
        expectStatus(503, "REVISION_NOT_SERVING", () -> resolveAs("tenant", CANARY_HOST, Map.of()));
    }

    @Test
    void aCanaryHostWithoutACanaryRevisionRoutesLikeAnOrdinaryHost()
    {
        canary("");
        member("old-1", true, "r-1");
        probeSucceeds();
        assertThat(resolveAs("tenant", CANARY_HOST, Map.of()).routingDestination().clusterHost()).isEqualTo("http://old-1.example.test");
    }

    @Test
    void anOrdinaryHostNeverGetsALeadEvenWhenItIsTheOnlyActiveMember()
    {
        canary("r-2");
        member("old-1", false, "r-1");
        lead("lead-1", true, "r-2");
        probeSucceeds();

        expectStatus(503, "ROUTING_STATE_NOT_ACTIVE", () -> resolveAs("tenant", "acme." + DOMAIN, Map.of()));
        assertThat(admissionCount()).isZero();
        assertThat(resolveAs("tenant", CANARY_HOST, Map.of()).routingDestination().clusterHost()).isEqualTo("http://lead-1.example.test");
    }

    @Test
    void onlyAHostOneLabelUnderACanaryDomainIsACanaryRequest()
    {
        canary("r-2");
        member("old-1", true, "r-1");
        lead("lead-1", true, "r-2");
        probeSucceeds();

        // One label under the domain, however the Host is written.
        for (String host : List.of(CANARY_HOST, "ACME." + CANARY_DOMAIN + ".", CANARY_HOST + ":8443")) {
            assertThat(resolveAs("tenant", host, Map.of()).routingDestination().clusterHost()).describedAs(host).isEqualTo("http://lead-1.example.test");
        }
        // The domain itself, a name with two labels under it, and a look-alike are ordinary hosts.
        for (String host : List.of(CANARY_DOMAIN, "a.b." + CANARY_DOMAIN, "acme." + CANARY_DOMAIN + ".other.test", "acme-" + CANARY_DOMAIN)) {
            assertThat(resolveAs("tenant", host, Map.of()).routingDestination().clusterHost()).describedAs(host).isEqualTo("http://old-1.example.test");
        }
    }

    @Test
    void aForwardedHostNeverMakesAnOrdinaryRequestACanaryRequest()
    {
        canary("r-2");
        member("old-1", true, "r-1");
        lead("lead-1", true, "r-2");
        probeSucceeds();

        Map<String, List<String>> forwarded = Map.of("X-Forwarded-Host", List.of(CANARY_HOST), "Forwarded", List.of("host=" + CANARY_HOST));
        for (int attempt = 0; attempt < 5; attempt++) {
            assertThat(resolveAs("tenant", "acme." + DOMAIN, forwarded).routingDestination().clusterHost()).isEqualTo("http://old-1.example.test");
        }
    }

    @Test
    void onlyAnExactHostEntryReachesThePoolAndTheLead()
    {
        canary("r-2");
        member("old-1", true, "r-1");
        lead("lead-1", true, "r-2");
        probeSucceeds();
        // The real selector: the exact entries are the allowlist, the canary domain only marks a request.
        RoutingConfiguration routing = new RoutingConfiguration();
        routing.setHostnameToPool(Map.of(CANARY_HOST, POOL, "acme." + DOMAIN, POOL));
        service.shutdown();
        service = new TransactionAwarenessService(
                configuration,
                database,
                backendManager,
                httpClient,
                new HostnameRoutingGroupSelector(routing),
                new TransactionLifecycleStats());
        service.setRoutingManager(routingManager);

        assertThat(resolveAs("tenant", CANARY_HOST, Map.of()).routingDestination().clusterHost()).isEqualTo("http://lead-1.example.test");
        assertThat(resolveAs("tenant", "acme." + DOMAIN, Map.of()).routingDestination().clusterHost()).isEqualTo("http://old-1.example.test");
        expectStatus(421, null, () -> resolveAs("tenant", "other." + CANARY_DOMAIN, Map.of()));
        assertThat(admissionCount()).isEqualTo(2);
    }

    @Test
    void auxiliaryRequestsFollowTheLaneUnlessTheyContinueAPinnedBackend()
    {
        canary("r-2");
        member("old-1", true, "r-1");
        lead("lead-1", true, "r-2");
        probeSucceeds();
        String ordinary = "acme." + DOMAIN;

        for (int attempt = 0; attempt < 5; attempt++) {
            assertThat(resolveAuxiliaryOn(CANARY_HOST, Optional.empty()).routingDestination().clusterHost()).isEqualTo("http://lead-1.example.test");
            assertThat(resolveAuxiliaryOn(ordinary, Optional.empty()).routingDestination().clusterHost()).isEqualTo("http://old-1.example.test");
        }
        // A request that continues the work of a backend, such as an OAuth handshake, stays on it, a lead included.
        assertThat(resolveAuxiliaryOn(ordinary, Optional.of("http://lead-1.example.test")).routingDestination().clusterHost())
                .isEqualTo("http://lead-1.example.test");
        assertThat(service.isPooledBackendAvailable(request("GET", "/oauth2/token/x", Map.of("Host", List.of(ordinary))), "http://lead-1.example.test")).isTrue();

        drain("lead-1");
        assertThat(resolveAuxiliaryOn(ordinary, Optional.empty()).routingDestination().clusterHost()).isEqualTo("http://old-1.example.test");
        assertThatThrownBy(() -> resolveAuxiliaryOn(CANARY_HOST, Optional.empty())).isInstanceOfSatisfying(WebApplicationException.class, failure -> {
            assertThat(failure.getResponse().getStatus()).isEqualTo(503);
            assertThat(failure.getResponse().getHeaderString("X-Trino-Gateway-Error")).isEqualTo("REVISION_NOT_SERVING");
        });
    }

    @Test
    void aMainMemberLostBetweenSnapshotAndAdmissionNeverSendsOrdinaryWorkToALead()
    {
        canary("r-2");
        member("old-1", true, "r-1");
        lead("lead-1", true, "r-2");
        probeSucceeds();
        // The routing snapshot lists old-1 as ACTIVE. It is suspected after the snapshot and before the
        // admission, while the candidates are being listed.
        AtomicBoolean suspected = new AtomicBoolean();
        List<ProxyBackendConfiguration> backends = backendManager.getAllBackends();
        when(backendManager.getAllBackends()).thenAnswer(_ -> {
            if (suspected.compareAndSet(false, true)) {
                PoolStore.Member member = pools.member(POOL, "old-1").orElseThrow();
                pools.suspectMember(POOL, "old-1", guard("op-suspect", "suspect"), member.generation(), "probe-failed");
            }
            return backends;
        });

        expectStatus(503, "ROUTING_STATE_NOT_ACTIVE", () -> resolveAs("tenant", "acme." + DOMAIN, Map.of()));
        assertThat(suspected).isTrue();
        assertThat(admissionCount()).isZero();
    }

    // --------------------------------------------------------------------------------------------
    // Helpers
    // --------------------------------------------------------------------------------------------

    /**
     * Resolves one request and releases its in-flight lease, as the proxy does after dispatch.
     */
    private RoutingTargetResponse resolve()
    {
        RoutingTargetResponse response = resolveWithoutRelease();
        service.completeRequest(response.modifiedRequest());
        return response;
    }

    private void enableLoadAwareRouting()
    {
        configuration.getRouting().setLoadAwarePooledRoutingEnabled(true);
        restartService();
    }

    private void restartService()
    {
        service.shutdown();
        lifecycleStats = new TransactionLifecycleStats();
        service = new TransactionAwarenessService(configuration, database, backendManager, httpClient, selector, lifecycleStats);
        service.setRoutingManager(routingManager);
    }

    private void publishStats(List<ClusterStats> stats)
    {
        stats.forEach(sample -> when(routingManager.getClusterStats(sample.clusterId())).thenReturn(Optional.of(sample)));
        service.observe(stats);
    }

    private void stats(String instanceId, int queued, int running, long reservedBytes, long maxBytes)
    {
        when(routingManager.getClusterStats("backend-" + instanceId)).thenReturn(Optional.of(ClusterStats.builder("backend-" + instanceId)
                .queuedQueryCount(queued)
                .runningQueryCount(running)
                .reservedQueryMemoryBytes(reservedBytes)
                .maxQueryMemoryBytes(maxBytes)
                .build()));
    }

    /**
     * Rebuilds the service with the deny-only principal restriction enabled, and turns it on for the pool.
     */
    private void enableTenantGate()
    {
        configureTenantIdentity();
        restartService();
        pools.configurePool(
                POOL,
                guard("op-gate", "configure"),
                new PoolStore.PoolSpec("POOLED", 1, 3, 1, 1, "r-1", true),
                true);
    }

    private void configureTenantIdentity()
    {
        var pool = configuration.getTransactionAwareness().getPool();
        pool.setTenantIdentitySource(io.trino.gateway.ha.config.PoolLifecycleConfiguration.TENANT_IDENTITY_TRINO_BASIC_PRINCIPAL);
        pool.setHostQualificationDomains(List.of(DOMAIN, CANARY_DOMAIN));
        pool.setExcludedHostLabels(List.of("internal", "trino"));
    }

    /**
     * Publishes a tenant's authoritative principal set, as the controller does.
     */
    private void publishPrincipals(String tenant, String warehouse, String... users)
    {
        List<String> principals = new java.util.ArrayList<>();
        principals.add(warehouse);
        principals.addAll(List.of(users));
        pools.publishTenantPrincipals(POOL, tenant, guard("op-principals-" + tenant, "principals"), "rev-1", List.copyOf(principals));
    }

    private void admitTenant(String tenant)
    {
        database.useHandle(handle -> handle.createUpdate(
                        """
                        INSERT INTO pool_tenant_admission (pool_id, tenant, state, admitted_revision, publication_id)
                        VALUES (:pool, :tenant, 'ADMITTED', 'r-1', 'pub-1')
                        ON CONFLICT (pool_id, tenant) DO UPDATE SET state = 'ADMITTED', admitted_revision = 'r-1', publication_id = 'pub-1'
                        """)
                .bind("pool", POOL).bind("tenant", tenant).execute());
    }

    private long admissionCount()
    {
        return database.withHandle(handle -> handle.createQuery("SELECT count(*) FROM transaction_admission").mapTo(Long.class).one());
    }

    private RoutingTargetResponse resolveAs(String user, String host, Map<String, List<String>> extraHeaders)
    {
        Map<String, List<String>> headers = new java.util.LinkedHashMap<>(extraHeaders);
        headers.put("Authorization", List.of("Basic " + Base64.getEncoder().encodeToString((user + ":secret").getBytes(UTF_8))));
        headers.put("Host", List.of(host));
        RoutingTargetResponse response = service.resolve(
                request(headers));
        var context = service.captureRequestContext(response.modifiedRequest());
        context.beforeDispatch();
        service.recordDispatch(context);
        service.completeRequest(response.modifiedRequest());
        return response;
    }

    private RoutingTargetResponse resolveAuxiliaryOn(String host, Optional<String> pinnedBackend)
    {
        return service.resolve(request("GET", "/v1/info", Map.of("Host", List.of(host))), pinnedBackend);
    }

    private static void expectStatus(int status, String code, Runnable action)
    {
        assertThatThrownBy(action::run).isInstanceOfSatisfying(WebApplicationException.class, failure -> {
            assertThat(failure.getResponse().getStatus()).isEqualTo(status);
            assertThat(failure.getResponse().getHeaderString("X-Trino-Gateway-Error")).isEqualTo(code);
        });
    }

    private static void expectTenantAuthChallenge(Runnable action)
    {
        assertThatThrownBy(action::run).isInstanceOfSatisfying(WebApplicationException.class, failure -> {
            assertThat(failure.getResponse().getStatus()).isEqualTo(401);
            assertThat(failure.getResponse().getHeaderString("WWW-Authenticate")).isEqualTo("Basic realm=\"Trino\"");
            assertThat(failure.getResponse().getHeaderString("X-Trino-Gateway-Error")).isNull();
            assertThat(failure.getResponse().getEntity()).isEqualTo("Access Denied");
        });
    }

    private RoutingTargetResponse resolveWithoutRelease()
    {
        return service.resolve(
                request());
    }

    private PoolStore.Guard guard(String operationId, String stepId)
    {
        return new PoolStore.Guard(operationId, stepId, epoch, PLAN_HASH);
    }

    private ProxyBackendConfiguration backend(String instanceId)
    {
        ProxyBackendConfiguration backend = new ProxyBackendConfiguration();
        backend.setName("backend-" + instanceId);
        backend.setProxyTo("http://" + instanceId + ".example.test");
        backend.setExternalUrl("http://" + instanceId + ".example.test");
        backend.setRoutingGroup(POOL);
        backend.setActive(true);
        return backend;
    }

    /**
     * Registers a pooled member and optionally certifies it into service.
     */
    private void member(String instanceId, boolean active)
    {
        member(instanceId, active, "r-1");
    }

    private void member(String instanceId, boolean active, String revision)
    {
        member(instanceId, active, revision, false);
    }

    /**
     * Registers a lead member, which serves only canary requests, and optionally certifies it into service.
     */
    private void lead(String instanceId, boolean active, String revision)
    {
        member(instanceId, active, revision, true);
    }

    private void member(String instanceId, boolean active, String revision, boolean lead)
    {
        PoolStore.Member member = pools.registerMember(POOL, guard("op-" + instanceId, "register"),
                new PoolStore.MemberRegistration(
                        instanceId,
                        "backend-" + instanceId,
                        "http://" + instanceId + ".example.test",
                        "http://" + instanceId + ".example.test",
                        "pod-" + instanceId,
                        "boot-" + instanceId,
                        revision,
                        null,
                        "node-" + instanceId,
                        "abcde",
                        lead));
        if (active) {
            pools.admitMember(
                    POOL,
                    instanceId,
                    guard("op-" + instanceId, "admit"),
                    member.generation(),
                    new PoolStore.ValidationReceipt(
                            "a".repeat(64),
                            revision,
                            "a-1",
                            "pod-" + instanceId,
                            "boot-" + instanceId,
                            "node-" + instanceId,
                            "abcde",
                            4,
                            List.of("image", "workers", "catalog-revision", "auth-revision")),
                    "node-" + instanceId,
                    "abcde",
                    300);
        }
        registerBackends();
    }

    /**
     * Sets the pool's canary build. The pool has lead slots for the leads the tests register.
     */
    private void canary(String canaryRevision)
    {
        pools.configurePool(
                POOL,
                guard("op-canary-" + configurations++, "configure"),
                new PoolStore.PoolSpec("POOLED", 1, 3, 1, 1, "r-1", false, 2, canaryRevision),
                false);
    }

    private void drain(String instanceId)
    {
        PoolStore.Member member = pools.member(POOL, instanceId).orElseThrow();
        pools.drainMember(POOL, instanceId, guard("op-drain-" + instanceId, "drain"), member.generation());
    }

    /**
     * Registers every member's backend with the legacy active flag false, as the real client does.
     */
    private void registerBackendsInactive()
    {
        List<ProxyBackendConfiguration> backends = pools.members(POOL).stream()
                .map(member -> {
                    ProxyBackendConfiguration backend = backend(member.instanceId());
                    backend.setActive(false);
                    return backend;
                })
                .toList();
        when(backendManager.getAllBackends()).thenReturn(backends);
        backends.forEach(backend -> when(backendManager.getBackendByName(backend.getName())).thenReturn(Optional.of(backend)));
    }

    private void registerBackends()
    {
        List<ProxyBackendConfiguration> backends = pools.members(POOL).stream().map(member -> backend(member.instanceId())).toList();
        when(backendManager.getAllBackends()).thenReturn(backends);
        backends.forEach(backend -> when(backendManager.getBackendByName(backend.getName())).thenReturn(Optional.of(backend)));
    }

    private void probeSucceeds()
    {
        StringResponse response = mock(StringResponse.class);
        when(response.getStatusCode()).thenReturn(200);
        when(response.getBody()).thenAnswer(_ -> "{\"coordinator\":true,\"starting\":false,\"nodeId\":\"node-i-1\",\"coordinatorId\":\"abcde\"}");
        when(httpClient.execute(any(), any())).thenAnswer(call -> {
            io.airlift.http.client.Request probe = call.getArgument(0);
            String host = probe.getUri().getHost();
            StringResponse identity = mock(StringResponse.class);
            when(identity.getStatusCode()).thenReturn(200);
            when(identity.getBody()).thenReturn("{\"coordinator\":true,\"starting\":false,\"nodeId\":\"node-"
                    + host.substring(0, host.indexOf('.')) + "\",\"coordinatorId\":\"abcde\"}");
            return identity;
        });
    }

    private void probeReturns(String body)
    {
        StringResponse response = mock(StringResponse.class);
        when(response.getStatusCode()).thenReturn(200);
        when(response.getBody()).thenReturn(body);
        when(httpClient.execute(any(), any())).thenReturn(response);
    }

    private static HttpServletRequest request()
    {
        return request(Map.of("Authorization", List.of(AUTHORIZATION)));
    }

    private static HttpServletRequest request(Map<String, List<String>> suppliedHeaders)
    {
        return request("POST", "/v1/statement", suppliedHeaders);
    }

    private static HttpServletRequest request(String method, String uri, Map<String, List<String>> suppliedHeaders)
    {
        HttpServletRequest request = mock(HttpServletRequest.class);
        Map<String, List<String>> headers = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        headers.putAll(suppliedHeaders);
        Map<String, Object> attributes = new HashMap<>();
        when(request.getMethod()).thenReturn(method);
        when(request.getRequestURI()).thenReturn(uri);
        when(request.getHeaders(anyString())).thenAnswer(call -> Collections.enumeration(headers.getOrDefault(call.getArgument(0), List.of())));
        when(request.getHeader(anyString())).thenAnswer(call -> headers.getOrDefault(call.getArgument(0), List.of()).stream().findFirst().orElse(null));
        when(request.getHeaderNames()).thenAnswer(_ -> Collections.enumeration(headers.keySet()));
        when(request.getAttribute(anyString())).thenAnswer(call -> attributes.get(call.getArgument(0)));
        doAnswer(call -> attributes.put(call.getArgument(0), call.getArgument(1))).when(request).setAttribute(anyString(), any());
        return request;
    }
}
