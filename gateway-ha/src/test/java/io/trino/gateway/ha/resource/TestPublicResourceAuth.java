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
package io.trino.gateway.ha.resource;

import com.auth0.jwt.JWT;
import com.google.inject.Injector;
import com.google.inject.Scopes;
import io.airlift.bootstrap.Bootstrap;
import io.airlift.bootstrap.LifeCycleManager;
import io.airlift.http.server.HttpServerInfo;
import io.airlift.http.server.HttpServerModule;
import io.airlift.jaxrs.JaxrsModule;
import io.airlift.json.JsonModule;
import io.airlift.node.NodeModule;
import io.airlift.tracing.TracingModule;
import io.trino.gateway.ha.clustermonitor.ActiveClusterMonitor;
import io.trino.gateway.ha.clustermonitor.ClusterStats;
import io.trino.gateway.ha.clustermonitor.TrinoStatus;
import io.trino.gateway.ha.config.AuthenticationConfiguration;
import io.trino.gateway.ha.config.AuthorizationConfiguration;
import io.trino.gateway.ha.config.FormAuthConfiguration;
import io.trino.gateway.ha.config.HaGatewayConfiguration;
import io.trino.gateway.ha.config.ProxyBackendConfiguration;
import io.trino.gateway.ha.config.SelfSignKeyPairConfiguration;
import io.trino.gateway.ha.config.UserConfiguration;
import io.trino.gateway.ha.domain.request.RestLoginRequest;
import io.trino.gateway.ha.router.BackendStateManager;
import io.trino.gateway.ha.router.GatewayBackendManager;
import io.trino.gateway.ha.security.AuthorizationManager;
import io.trino.gateway.ha.security.AuthorizedExceptionMapper;
import io.trino.gateway.ha.security.LbAuthorizer;
import io.trino.gateway.ha.security.LbFormAuthManager;
import io.trino.gateway.ha.security.LbJwtManager;
import io.trino.gateway.ha.security.LbKeyProvider;
import io.trino.gateway.ha.security.LbOAuthManager;
import io.trino.gateway.ha.security.ResourceSecurityDynamicFeature;
import io.trino.gateway.ha.security.util.Authorizer;
import io.trino.gateway.ha.security.util.ChainedAuthFilter;
import jakarta.ws.rs.container.ContainerRequestFilter;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.Response;
import org.glassfish.jersey.server.filter.RolesAllowedDynamicFeature;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.net.URI;
import java.time.Instant;
import java.util.Base64;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static io.airlift.jaxrs.JaxrsBinder.jaxrsBinder;
import static java.nio.charset.StandardCharsets.ISO_8859_1;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@TestInstance(PER_CLASS)
final class TestPublicResourceAuth
{
    private final OkHttpClient httpClient = new OkHttpClient();
    private Injector injector;
    private URI serverUri;
    private LbFormAuthManager formAuthManager;
    private LbKeyProvider keyProvider;

    @BeforeAll
    void startServer()
            throws Exception
    {
        ProxyBackendConfiguration backend = new ProxyBackendConfiguration();
        backend.setName("backend-a");
        backend.setProxyTo("http://internal-coordinator.example.test:8080");
        backend.setExternalUrl("https://trino.example.test");
        backend.setRoutingGroup("adhoc");
        backend.setActive(true);

        GatewayBackendManager backendManager = mock(GatewayBackendManager.class);
        when(backendManager.getAllBackends()).thenReturn(List.of(backend));
        when(backendManager.getBackendByName("backend-a")).thenReturn(Optional.of(backend));

        BackendStateManager backendStateManager = mock(BackendStateManager.class);
        when(backendStateManager.getBackendState(backend)).thenReturn(
                ClusterStats.builder("backend-a").trinoStatus(TrinoStatus.HEALTHY).build());

        ActiveClusterMonitor activeClusterMonitor = mock(ActiveClusterMonitor.class);
        when(activeClusterMonitor.isInitialized()).thenReturn(true);

        AuthorizationConfiguration authorization = new AuthorizationConfiguration();
        authorization.setAdmin(".*ADMIN.*");
        authorization.setUser(".*USER.*");
        authorization.setApi(".*API.*");

        SelfSignKeyPairConfiguration keyPair = new SelfSignKeyPairConfiguration(
                "src/test/resources/auth/test_private_key.pem",
                "src/test/resources/auth/test_public_key.pem");
        FormAuthConfiguration formConfig = new FormAuthConfiguration();
        formConfig.setSelfSignKeyPair(keyPair);
        keyProvider = new LbKeyProvider(keyPair);

        HaGatewayConfiguration configuration = new HaGatewayConfiguration();
        configuration.setAuthorization(authorization);
        configuration.setPresetUsers(Map.of(
                "admin1", new UserConfiguration("ADMIN", "admin-pass"),
                "user1", new UserConfiguration("USER", "user-pass"),
                "api1", new UserConfiguration("API", "api-pass"),
                "norole", new UserConfiguration("NONE", "norole-pass")));
        configuration.setAuthentication(new AuthenticationConfiguration(List.of("form"), null, formConfig, null));

        formAuthManager = new LbFormAuthManager(
                formConfig,
                configuration.getPresetUsers(),
                configuration.getPagePermissions());

        injector = new Bootstrap(
                new NodeModule(),
                new HttpServerModule(),
                new JsonModule(),
                new JaxrsModule(),
                new TracingModule("trino-gateway", "public-resource-auth-test"),
                binder -> {
                    binder.bind(HaGatewayConfiguration.class).toInstance(configuration);
                    binder.bind(GatewayBackendManager.class).toInstance(backendManager);
                    binder.bind(BackendStateManager.class).toInstance(backendStateManager);
                    binder.bind(ActiveClusterMonitor.class).toInstance(activeClusterMonitor);
                    binder.bind(AuthorizationManager.class).in(Scopes.SINGLETON);
                    binder.bind(Authorizer.class).toInstance(new LbAuthorizer(authorization));
                    binder.bind(LbOAuthManager.class).toProvider(() -> null);
                    binder.bind(LbJwtManager.class).toProvider(() -> null);
                    binder.bind(LbFormAuthManager.class).toInstance(formAuthManager);
                    binder.bind(ContainerRequestFilter.class).to(ChainedAuthFilter.class).in(Scopes.SINGLETON);
                    jaxrsBinder(binder).bind(RolesAllowedDynamicFeature.class);
                    jaxrsBinder(binder).bind(ResourceSecurityDynamicFeature.class);
                    jaxrsBinder(binder).bind(AuthorizedExceptionMapper.class);
                    jaxrsBinder(binder).bind(PublicResource.class);
                    jaxrsBinder(binder).bind(GatewayHealthCheckResource.class);
                })
                .setRequiredConfigurationProperties(Map.of(
                        "node.environment", "test",
                        "node.id", UUID.randomUUID().toString(),
                        "node.internal-address", "127.0.0.1",
                        "node.bind-ip", "127.0.0.1",
                        "http-server.http.port", "0",
                        "http-server.log.enabled", "false"))
                .initialize();
        serverUri = injector.getInstance(HttpServerInfo.class).getHttpUri();
    }

    @AfterAll
    void stopServer()
    {
        if (injector != null) {
            injector.getInstance(LifeCycleManager.class).stop();
        }
    }

    @Test
    void publicBackendEndpointsRejectUnauthenticatedAndUnauthorizedRequests()
            throws Exception
    {
        for (String path : List.of("/api/public/backends", "/api/public/backends/backend-a", "/api/public/backends/backend-a/state")) {
            try (Response unauthenticated = get(path, null)) {
                assertThat(unauthenticated.code()).isIn(401, 403);
            }
            try (Response badCredentials = get(path, basic("admin1", "wrong-pass"))) {
                assertThat(badCredentials.code()).isIn(401, 403);
            }
            try (Response forbiddenRole = get(path, basic("norole", "norole-pass"))) {
                assertThat(forbiddenRole.code()).isEqualTo(403);
            }
        }
    }

    @Test
    void publicBackendEndpointsAllowAuthenticatedAdminUserAndApiRoles()
            throws Exception
    {
        for (String auth : List.of(basic("admin1", "admin-pass"), basic("user1", "user-pass"), basic("api1", "api-pass"))) {
            try (Response allBackends = get("/api/public/backends", auth)) {
                assertThat(allBackends.code()).isEqualTo(200);
                assertThat(allBackends.body().string()).contains("backend-a");
            }
            try (Response oneBackend = get("/api/public/backends/backend-a", auth)) {
                assertThat(oneBackend.code()).isEqualTo(200);
                assertThat(oneBackend.body().string()).contains("internal-coordinator.example.test");
            }
            try (Response backendState = get("/api/public/backends/backend-a/state", auth)) {
                assertThat(backendState.code()).isEqualTo(200);
                assertThat(backendState.body().string()).contains("HEALTHY");
            }
        }
    }

    @Test
    void formLoginBearerTokenWorksWhileExpiredAndNonExpiringTokensAreRejected()
            throws Exception
    {
        String validToken = (String) ((Map<?, ?>) formAuthManager.processRESTLogin(new RestLoginRequest("user1", "user-pass")).getData()).get("token");
        try (Response response = get("/api/public/backends", "Bearer " + validToken)) {
            assertThat(response.code()).isEqualTo(200);
        }

        String expiredToken = JWT.create()
                .withHeader(Map.of("alg", keyProvider.jwtAlgorithmName()))
                .withIssuer("self")
                .withSubject("user1")
                .withExpiresAt(Date.from(Instant.now().minusSeconds(60)))
                .sign(keyProvider.signingAlgorithm());
        try (Response response = get("/api/public/backends", "Bearer " + expiredToken)) {
            assertThat(response.code()).isIn(401, 403);
        }

        String nonExpiringToken = JWT.create()
                .withHeader(Map.of("alg", keyProvider.jwtAlgorithmName()))
                .withIssuer("self")
                .withSubject("user1")
                .sign(keyProvider.signingAlgorithm());
        try (Response response = get("/api/public/backends", "Bearer " + nonExpiringToken)) {
            assertThat(response.code()).isIn(401, 403);
        }
    }

    @Test
    void healthEndpointsRemainUnauthenticated()
            throws Exception
    {
        for (String path : List.of("/trino-gateway/livez", "/trino-gateway/readyz")) {
            try (Response response = get(path, null)) {
                assertThat(response.code()).isEqualTo(200);
            }
        }
    }

    private Response get(String path, String authorization)
            throws Exception
    {
        Request.Builder builder = new Request.Builder().url(serverUri.resolve(path).toString()).get();
        if (authorization != null) {
            builder.header("Authorization", authorization);
        }
        return httpClient.newCall(builder.build()).execute();
    }

    private static String basic(String username, String password)
    {
        return "Basic " + Base64.getEncoder().encodeToString((username + ":" + password).getBytes(ISO_8859_1));
    }
}
