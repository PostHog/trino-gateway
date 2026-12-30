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
import io.trino.gateway.ha.config.DataStoreConfiguration;
import io.trino.gateway.ha.config.HaGatewayConfiguration;
import io.trino.gateway.ha.config.PoolLifecycleConfiguration;
import io.trino.gateway.ha.config.ProxyBackendConfiguration;
import io.trino.gateway.ha.router.GatewayBackendManager;
import io.trino.gateway.ha.router.RoutingGroupSelector;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.ws.rs.WebApplicationException;
import org.jdbi.v3.core.Jdbi;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

/// Request handling for the pooled lifecycle protocol: feature gating, reuse of the existing
/// administration token, canonical replay hashing and endpoint binding.
class TestPoolLifecycleService
{
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String ADMIN_TOKEN = "synthetic-admin-token-for-pool-lifecycle-tests";

    private HaGatewayConfiguration configuration;
    private GatewayBackendManager backendManager;
    private HttpClient httpClient;
    private Jdbi jdbi;
    private TransactionLifecycleStats lifecycleStats;

    @BeforeEach
    void setup()
    {
        configuration = new HaGatewayConfiguration();
        DataStoreConfiguration dataStore = new DataStoreConfiguration();
        dataStore.setJdbcUrl("jdbc:postgresql://localhost/unused_unit_test_database");
        configuration.setDataStore(dataStore);
        configuration.getTransactionAwareness().setEnabled(true);
        configuration.getTransactionAwareness().setIdentityKey("synthetic-identity-key-for-pool-lifecycle-tests");
        configuration.getTransactionAwareness().setAdminToken(ADMIN_TOKEN);
        backendManager = mock(GatewayBackendManager.class);
        httpClient = mock(HttpClient.class);
        jdbi = mock(Jdbi.class);
        lifecycleStats = new TransactionLifecycleStats();
    }

    @Test
    void blockedObligationReadUpdatesInjectedStatisticsWithoutAnotherRead()
    {
        try (var construction = mockConstruction(PoolStore.class)) {
            PoolLifecycleService service = service(true);
            PoolStore store = construction.constructed().getLast();
            var obligations = new PoolStore.Obligations(1, "member", UUID.randomUUID(), "DRAINING", 1, 0, 1, 2, false, false);
            when(store.obligations("pool", "member")).thenReturn(Optional.of(obligations));
            assertThat(service.obligations("pool", "member")).isSameAs(obligations);
            assertThat(lifecycleStats.getBlockedDrainObservations().getTotalCount()).isEqualTo(1);
            verify(store).obligations("pool", "member");
            verifyNoMoreInteractions(store);
        }
    }

    @Test
    void reconciliationReplayDoesNotProbeADepartedCoordinator()
    {
        try (var construction = mockConstruction(PoolStore.class)) {
            PoolLifecycleService service = service(true);
            PoolStore store = construction.constructed().getLast();
            var result = new PoolStore.ReconciliationResult(1);
            when(store.replayedReconciliation(anyString(), any())).thenReturn(Optional.of(result));
            assertThat(service.reconcileQueries("pool", "member", body(
                    """
                    {"operationId":"reconcile","stepId":"proof","controllerEpoch":1}
                    """))).isEqualTo(result);
            verify(store).replayedReconciliation(anyString(), any());
            verifyNoMoreInteractions(store);
            verifyNoInteractions(httpClient);
        }
    }

    @Test
    void abandonedAdmissionReconciliationRequiresAnIdleReceiptAndReplaysWithoutAProbe()
    {
        try (var construction = mockConstruction(PoolStore.class)) {
            PoolLifecycleService service = service(true);
            PoolStore store = construction.constructed().getLast();
            when(store.replayedReconciliation(anyString(), any())).thenReturn(Optional.empty());
            // A receipt that does not attest an idle coordinator settles nothing and probes nothing.
            expect(400, "POOL_VALIDATION", () -> service.reconcileAbandonedAdmissions("pool", "member", body(
                    """
                    {"operationId":"reconcile","stepId":"busy","controllerEpoch":1,"expectedGeneration":3,"nodeId":"node","coordinatorId":"abcde","idle":false}
                    """)));
            verifyNoInteractions(httpClient);
            // An idle receipt names the candidates it covers; without them nothing is settled.
            expect(400, "POOL_VALIDATION", () -> service.reconcileAbandonedAdmissions("pool", "member", body(
                    """
                    {"operationId":"reconcile","stepId":"unlisted","controllerEpoch":1,"expectedGeneration":3,"nodeId":"node","coordinatorId":"abcde","idle":true}
                    """)));
            verifyNoInteractions(httpClient);

            var result = new PoolStore.ReconciliationResult(2);
            when(store.replayedReconciliation(anyString(), any())).thenReturn(Optional.of(result));
            assertThat(service.reconcileAbandonedAdmissions("pool", "member", body(
                    """
                    {"operationId":"reconcile","stepId":"idle","controllerEpoch":1}
                    """))).isEqualTo(result);
            verifyNoInteractions(httpClient);
        }
    }

    @Test
    void abandonedAdmissionAgeMustOutliveEveryRequest()
    {
        var transactions = configuration.getTransactionAwareness();
        transactions.getPool().setEnabled(true);
        transactions.setAbandonedAdmissionAgeMillis(2 * (transactions.getRequestTimeoutMillis() + transactions.getCompletionTimeoutMillis()) - 1);
        assertThatThrownBy(() -> transactions.validate(configuration.getDataStore())).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("abandonedAdmissionAgeMillis");
        transactions.setAbandonedAdmissionAgeMillis(2 * (transactions.getRequestTimeoutMillis() + transactions.getCompletionTimeoutMillis()));
        transactions.validate(configuration.getDataStore());
    }

    @Test
    void disabledPoolIsRefusedAtStartup()
    {
        assertThatThrownBy(() -> service(false)).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("requires pooled");
    }

    @Test
    void administrationReusesTheExistingTransactionAdminToken()
    {
        PoolLifecycleService service = service(true);
        assertThat(service.isEnabled()).isTrue();
        service.requireAdmin(request(Map.of("Authorization", List.of("Bearer " + ADMIN_TOKEN))));
        service.requireAdmin(request(Map.of("X-Gateway-Transaction-Admin-Token", List.of(ADMIN_TOKEN))));
        expect(403, null, () -> service.requireAdmin(request(Map.of("Authorization", List.of("Bearer wrong-token")))));
        expect(403, null, () -> service.requireAdmin(request(Map.of())));
    }

    @Test
    void disabledTransactionAwarenessIsRefusedAtStartup()
    {
        configuration.getTransactionAwareness().setEnabled(false);
        assertThatThrownBy(() -> service(true)).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("requires transaction awareness");
    }

    @Test
    void enablingThePoolProtocolWithoutTransactionAwarenessIsRefusedAtStartup()
    {
        PoolLifecycleConfiguration pool = new PoolLifecycleConfiguration();
        pool.setEnabled(true);
        assertThatThrownBy(() -> pool.validate(false, true))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("requires transaction awareness");
    }

    @Test
    void onlyASupportedVerifiedTenantIdentitySourceIsAccepted()
    {
        PoolLifecycleConfiguration pool = new PoolLifecycleConfiguration();
        pool.setEnabled(true);
        assertThat(pool.getTenantIdentitySource()).isEqualTo("NONE");
        assertThat(pool.hasVerifiedTenantIdentity()).isFalse();
        pool.setTenantIdentitySource("X-Trino-User");
        assertThatThrownBy(() -> pool.validate(true, true))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("tenantIdentitySource");
    }

    @Test
    void canaryHostDomainsMustBeLowercaseDnsNamesAndNeverASuffixMapping()
    {
        PoolLifecycleConfiguration pool = new PoolLifecycleConfiguration();
        pool.setEnabled(true);
        assertThat(pool.getCanaryHostDomains()).isEmpty();
        pool.setCanaryHostDomains(List.of("canary.example.test"));
        pool.validate(true, true);
        for (String invalid : List.of("*.example.test", "canary.example.test:8443", "Canary.example.test", "canary.example.test.", ".example.test", "")) {
            pool.setCanaryHostDomains(List.of(invalid));
            assertThatThrownBy(() -> pool.validate(true, true))
                    .describedAs(invalid)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("canaryHostDomains");
        }
        // A suffix mapping for the canary domain would let any client name a canary host.
        pool.setCanaryHostDomains(List.of("canary.example.test"));
        pool.validateHostnameSuffixes(List.of("example.test", "other.canary.example.test"));
        assertThatThrownBy(() -> pool.validateHostnameSuffixes(List.of("Canary.Example.Test.")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("hostnameSuffixToPool");
        configuration.getRouting().setHostnameSuffixToPool(Map.of("canary.example.test", "pool-one"));
        configuration.getTransactionAwareness().setPool(pool);
        assertThatThrownBy(configuration::validate)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("hostnameSuffixToPool");
    }

    @Test
    void everyCanaryDomainMustQualifyUsersWhenATenantIdentitySourceIsSet()
    {
        PoolLifecycleConfiguration pool = new PoolLifecycleConfiguration();
        pool.setEnabled(true);
        pool.setCanaryHostDomains(List.of("canary.example.test"));
        // Without a tenant identity source nothing qualifies users, so the list may stay as it is.
        pool.setHostQualificationDomains(List.of("example.test"));
        pool.validate(true, true);

        pool.setTenantIdentitySource(PoolLifecycleConfiguration.TENANT_IDENTITY_TRINO_BASIC_PRINCIPAL);
        assertThatThrownBy(() -> pool.validate(true, true))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("hostQualificationDomains");
        pool.setHostQualificationDomains(List.of("example.test", "Canary.Example.Test"));
        pool.validate(true, true);
    }

    @Test
    void aTenantPrincipalRestrictionIsRefusedWhenForwardedHeadersAreDisabled()
    {
        PoolLifecycleConfiguration pool = new PoolLifecycleConfiguration();
        pool.setEnabled(true);
        pool.setTenantIdentitySource(PoolLifecycleConfiguration.TENANT_IDENTITY_TRINO_BASIC_PRINCIPAL);
        pool.setHostQualificationDomains(List.of("example.test"));
        assertThatThrownBy(() -> pool.validate(true, false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("routing.forwardedHeadersEnabled");
        // The same configuration is accepted once the client host actually reaches the coordinator.
        pool.validate(true, true);
        // A pool without the restriction is unaffected by forwarded-header handling.
        PoolLifecycleConfiguration unrestricted = new PoolLifecycleConfiguration();
        unrestricted.setEnabled(true);
        unrestricted.validate(true, false);
    }

    @Test
    void aTenantPrincipalRestrictionIsRefusedThroughTheGatewayConfiguration()
    {
        configuration.getRouting().setForwardedHeadersEnabled(false);
        PoolLifecycleConfiguration pool = new PoolLifecycleConfiguration();
        pool.setEnabled(true);
        pool.setTenantIdentitySource(PoolLifecycleConfiguration.TENANT_IDENTITY_TRINO_BASIC_PRINCIPAL);
        configuration.getTransactionAwareness().setPool(pool);
        assertThatThrownBy(configuration::validate)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("routing.forwardedHeadersEnabled");
    }

    @Test
    void aMemberCannotBeRegisteredAgainstAnUnregisteredOrForeignBackend()
    {
        PoolLifecycleService service = service(true);
        when(backendManager.getBackendByName("backend-i-1")).thenReturn(Optional.empty());
        expect(404, "POOL_NOT_FOUND", () -> service.registerMember("pool-a", body(
                """
                {"operationId":"op-1","stepId":"register","controllerEpoch":1,"instanceId":"i-1",
                 "backendName":"backend-i-1","podUid":"pod","bootId":"boot","configRevision":"r-1"}
                """)));

        ProxyBackendConfiguration foreign = new ProxyBackendConfiguration();
        foreign.setName("backend-i-1");
        foreign.setProxyTo("http://i-1.example.test");
        foreign.setRoutingGroup("other-group");
        when(backendManager.getBackendByName("backend-i-1")).thenReturn(Optional.of(foreign));
        expect(409, "POOL_IDENTITY_CONFLICT", () -> service.registerMember("pool-a", body(
                """
                {"operationId":"op-1","stepId":"register","controllerEpoch":1,"instanceId":"i-1",
                 "backendName":"backend-i-1","podUid":"pod","bootId":"boot","configRevision":"r-1"}
                """)));
    }

    @Test
    void aSuppliedEndpointCannotDivergeFromTheRegisteredBackend()
    {
        PoolLifecycleService service = service(true);
        ProxyBackendConfiguration backend = new ProxyBackendConfiguration();
        backend.setName("backend-i-1");
        backend.setProxyTo("http://i-1.example.test");
        backend.setRoutingGroup("pool-a");
        when(backendManager.getBackendByName("backend-i-1")).thenReturn(Optional.of(backend));
        expect(409, "POOL_IDENTITY_CONFLICT", () -> service.registerMember("pool-a", body(
                """
                {"operationId":"op-1","stepId":"register","controllerEpoch":1,"instanceId":"i-1",
                 "backendName":"backend-i-1","url":"http://elsewhere.example.test",
                 "podUid":"pod","bootId":"boot","configRevision":"r-1"}
                """)));
    }

    @Test
    void anUnreachableCoordinatorCannotBeRegisteredOnAnOperatorAssertionAlone()
    {
        try (var construction = mockConstruction(PoolStore.class)) {
            PoolLifecycleService service = service(true);
            PoolStore store = construction.constructed().getLast();
            ProxyBackendConfiguration backend = new ProxyBackendConfiguration();
            backend.setName("backend-i-1");
            backend.setProxyTo("http://i-1.example.test");
            backend.setRoutingGroup("pool-a");
            when(backendManager.getBackendByName("backend-i-1")).thenReturn(Optional.of(backend));
            when(httpClient.execute(any(), any())).thenThrow(new IllegalStateException("synthetic probe failure"));
            when(store.replayedMember(anyString(), any())).thenReturn(Optional.empty());
            expect(503, null, () -> service.registerMember("pool-a", body(
                    """
                    {"operationId":"op-1","stepId":"register","controllerEpoch":1,"instanceId":"i-1",
                     "backendName":"backend-i-1","podUid":"pod","bootId":"boot","configRevision":"r-1"}
                    """)));
            verify(store).replayedMember(anyString(), any());
            verifyNoMoreInteractions(store);
            verify(httpClient).execute(any(), any());
        }
    }

    @Test
    void theCanonicalPayloadHashIgnoresKeyOrderAndWhitespaceButNotValues()
    {
        String first = PoolLifecycleService.canonicalHash(body(
                """
                {"operationId":"op-1","stepId":"admit","controllerEpoch":1,"receipt":{"configRevision":"r-1","readyWorkers":4}}
                """));
        String reordered = PoolLifecycleService.canonicalHash(body(
                """
                {"stepId":"admit","receipt":{"readyWorkers":4,"configRevision":"r-1"},"controllerEpoch":1,"operationId":"op-1"}
                """));
        String changed = PoolLifecycleService.canonicalHash(body(
                """
                {"operationId":"op-1","stepId":"admit","controllerEpoch":1,"receipt":{"configRevision":"r-2","readyWorkers":4}}
                """));
        assertThat(first).matches("[0-9a-f]{64}");
        assertThat(reordered).isEqualTo(first);
        assertThat(changed).isNotEqualTo(first);
    }

    @Test
    void theCanonicalPayloadHashMatchesOlderBuildsForSupplementaryCharacters()
    {
        // SHA-256 of {"reason":"(backslash)uD83D(backslash)uDE00","stepId":"suspect"}, as recorded by builds that used Jackson 2
        assertThat(PoolLifecycleService.canonicalHash(body("{\"stepId\":\"suspect\",\"reason\":\"" + Character.toString(0x1F600) + "\"}")))
                .isEqualTo("91885625411f17d64b6541779c814c0c81ef2a7deab150baf181dc645a92ed73");
    }

    @Test
    void amissingOrMalformedBodyIsRejectedBeforeAnyDatabaseWork()
    {
        PoolLifecycleService service = service(true);
        expect(400, "POOL_VALIDATION", () -> service.drainMember("pool-a", "i-1", JSON.createArrayNode()));
        expect(400, "POOL_VALIDATION", () -> service.drainMember("pool-a", "i-1", body(
                """
                {"stepId":"drain","controllerEpoch":1,"expectedGeneration":1}
                """)));
        expect(400, "POOL_VALIDATION", () -> service.drainMember("pool-a", "i-1", body(
                """
                {"operationId":"op-1","stepId":"drain","controllerEpoch":1,"expectedGeneration":-1}
                """)));
    }

    private PoolLifecycleService service(boolean poolEnabled)
    {
        configuration.getTransactionAwareness().getPool().setEnabled(poolEnabled);
        RoutingGroupSelector selector = mock(RoutingGroupSelector.class);
        TransactionAwarenessService transactions = new TransactionAwarenessService(configuration, jdbi, backendManager, httpClient, selector, lifecycleStats);
        return new PoolLifecycleService(configuration, jdbi, transactions, backendManager, lifecycleStats);
    }

    private static JsonNode body(String json)
    {
        try {
            return JSON.readTree(json);
        }
        catch (tools.jackson.core.JacksonException e) {
            throw new IllegalArgumentException(e);
        }
    }

    private static void expect(int status, String code, Runnable action)
    {
        assertThatThrownBy(action::run).isInstanceOfSatisfying(WebApplicationException.class, failure -> {
            assertThat(failure.getResponse().getStatus()).isEqualTo(status);
            if (code != null) {
                assertThat(failure.getResponse().getHeaderString("X-Trino-Gateway-Error")).isEqualTo(code);
            }
        });
    }

    private static HttpServletRequest request(Map<String, List<String>> suppliedHeaders)
    {
        HttpServletRequest request = mock(HttpServletRequest.class);
        Map<String, List<String>> headers = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        headers.putAll(suppliedHeaders);
        when(request.getHeaders(anyString())).thenAnswer(call -> Collections.enumeration(headers.getOrDefault(call.getArgument(0), List.of())));
        when(request.getHeader(anyString())).thenAnswer(call -> headers.getOrDefault(call.getArgument(0), List.of()).stream().findFirst().orElse(null));
        return request;
    }
}
