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
package io.trino.gateway.ha;

import com.google.common.collect.ImmutableMap;
import io.airlift.json.JsonCodec;
import io.airlift.log.Logger;
import io.trino.gateway.ha.clustermonitor.ClusterStats;
import io.trino.gateway.ha.clustermonitor.TrinoStatus;
import io.trino.gateway.ha.config.DataStoreConfiguration;
import io.trino.gateway.ha.config.HaGatewayConfiguration;
import okhttp3.MediaType;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.RequestBody;
import okhttp3.Response;
import okhttp3.ResponseBody;
import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import org.jdbi.v3.core.Jdbi;
import org.testcontainers.oracle.OracleContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.io.BufferedWriter;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Scanner;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.net.HttpHeaders.CONTENT_ENCODING;
import static com.google.common.net.MediaType.PLAIN_TEXT_UTF_8;
import static com.google.common.util.concurrent.Uninterruptibles.sleepUninterruptibly;
import static io.trino.gateway.ha.util.ConfigurationUtils.replaceEnvironmentVariables;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;

public class HaGatewayTestUtils
{
    private static final Logger log = Logger.get(HaGatewayTestUtils.class);
    private static final OkHttpClient httpClient = new OkHttpClient();
    private static final long CREATE_DATABASE_LOCK_KEY = 7272728L;
    private static final int PORT_RANGE_START = 20000;
    private static final int PORTS_PER_FORK = 1000;
    private static final int MAX_FORK_PARTITIONS = 12;
    private static final AtomicInteger PORT_CURSOR = new AtomicInteger();
    private static final Pattern POSTGRES_HOST_JDBC_URL = Pattern.compile("^(jdbc:postgresql://[^/?]+/)([^/?]*)(\\?.*)?$");
    private static final Pattern POSTGRES_SHORT_JDBC_URL = Pattern.compile("^(jdbc:postgresql:)([^/?][^/?]*)(\\?.*)?$");
    private static final Pattern POSTGRES_DEFAULT_DB_JDBC_URL = Pattern.compile("^(jdbc:postgresql:)/(\\?.*)?$");

    private HaGatewayTestUtils() {}

    public static String createIsolatedDatabase(Jdbi admin, String prefix)
    {
        String databaseName = prefix + "_" + UUID.randomUUID().toString().replace("-", "");
        // PostgreSQL CREATE DATABASE copies template1, which rejects concurrent callers.
        // Serialize only the brief CREATE DATABASE step so parallel test forks each get a
        // separate database whose Flyway advisory lock and CREATE INDEX CONCURRENTLY never interfere.
        admin.useHandle(handle -> {
            handle.execute("SELECT pg_advisory_lock(" + CREATE_DATABASE_LOCK_KEY + ")");
            try {
                handle.execute("CREATE DATABASE " + databaseName);
            }
            finally {
                handle.execute("SELECT pg_advisory_unlock(" + CREATE_DATABASE_LOCK_KEY + ")");
            }
        });
        return databaseName;
    }

    public static void dropIsolatedDatabase(Jdbi admin, String databaseName)
    {
        admin.useHandle(handle -> handle.execute("DROP DATABASE IF EXISTS " + databaseName + " WITH (FORCE)"));
    }

    public static String jdbcUrlForDatabase(String jdbcUrl, String databaseName)
    {
        requireNonNull(jdbcUrl, "jdbcUrl is null");
        requireNonNull(databaseName, "databaseName is null");
        Matcher hostMatcher = POSTGRES_HOST_JDBC_URL.matcher(jdbcUrl);
        if (hostMatcher.matches()) {
            String query = hostMatcher.group(3) == null ? "" : hostMatcher.group(3);
            return hostMatcher.group(1) + databaseName + query;
        }
        Matcher shortMatcher = POSTGRES_SHORT_JDBC_URL.matcher(jdbcUrl);
        if (shortMatcher.matches()) {
            String query = shortMatcher.group(3) == null ? "" : shortMatcher.group(3);
            return shortMatcher.group(1) + databaseName + query;
        }
        Matcher defaultDbMatcher = POSTGRES_DEFAULT_DB_JDBC_URL.matcher(jdbcUrl);
        if (defaultDbMatcher.matches()) {
            String query = defaultDbMatcher.group(2) == null ? "" : defaultDbMatcher.group(2);
            return defaultDbMatcher.group(1) + databaseName + query;
        }
        throw new IllegalArgumentException("Unsupported PostgreSQL JDBC URL format: " + jdbcUrl);
    }

    public static int findAvailablePort()
    {
        // Partition ports outside the OS ephemeral range (32768-60999 on Linux, 49152-65535 on macOS)
        // by Surefire fork number so parallel test JVMs cannot collide even when containers start
        // between port selection and HaGatewayLauncher binding.
        int partition = forkPartition(System.getenv("SUREFIRE_FORK_NUMBER"));
        int base = PORT_RANGE_START + partition * PORTS_PER_FORK;
        for (int attempt = 0; attempt < PORTS_PER_FORK; attempt++) {
            int candidate = base + Math.floorMod(PORT_CURSOR.getAndIncrement(), PORTS_PER_FORK);
            try (ServerSocket socket = new ServerSocket(candidate)) {
                socket.setReuseAddress(true);
                return socket.getLocalPort();
            }
            catch (IOException _) {
                // Port is occupied on this host; advance to the next slot in this fork's block.
            }
        }
        try (ServerSocket socket = new ServerSocket(0)) {
            socket.setReuseAddress(true);
            return socket.getLocalPort();
        }
        catch (IOException e) {
            throw new UncheckedIOException("Failed to allocate an available port", e);
        }
    }

    static int forkPartition(String forkNumberProperty)
    {
        if (forkNumberProperty != null && !forkNumberProperty.isBlank()) {
            String normalized = forkNumberProperty.trim();
            if (normalized.startsWith("fork-")) {
                normalized = normalized.substring("fork-".length());
            }
            try {
                int forkNumber = Integer.parseInt(normalized);
                if (forkNumber >= 1) {
                    return Math.floorMod(forkNumber - 1, MAX_FORK_PARTITIONS);
                }
            }
            catch (NumberFormatException _) {
                // Fall back to PID-based partitioning when invoked outside Surefire.
            }
        }
        return Math.floorMod(ProcessHandle.current().pid(), MAX_FORK_PARTITIONS);
    }

    public static int prepareMockBackend(MockWebServer backend, String expectedResponse)
            throws IOException
    {
        backend.start(0);
        backend.enqueue(new MockResponse()
                .setBody(expectedResponse)
                .addHeader(CONTENT_ENCODING, PLAIN_TEXT_UTF_8)
                .setResponseCode(200));
        return backend.getPort();
    }

    public static File buildGatewayConfig(PostgreSQLContainer postgreSqlContainer, int routerPort, String configFile)
            throws Exception
    {
        Map<String, String> additionalVars = ImmutableMap.<String, String>builder()
                .put("REQUEST_ROUTER_PORT", String.valueOf(routerPort))
                .putAll(buildPostgresVars(postgreSqlContainer))
                .buildOrThrow();
        return buildGatewayConfig(configFile, additionalVars);
    }

    public static File buildGatewayConfig(String configFile, Map<String, String> additionalVars)
            throws Exception
    {
        Map<String, String> vars = ImmutableMap.<String, String>builder()
                .put("APPLICATION_CONNECTOR_PORT", String.valueOf(findAvailablePort()))
                .put("ADMIN_CONNECTOR_PORT", String.valueOf(findAvailablePort()))
                .put("RESOURCES_DIR", Path.of("src", "test", "resources").toAbsolutePath().toString())
                .putAll(additionalVars)
                .buildOrThrow();
        String configStr = replaceEnvironmentVariables(getResourceFileContent(configFile), vars);
        File target = Files.createTempFile("config-" + System.currentTimeMillis(), "config.yaml").toFile();

        try (BufferedWriter writer = Files.newBufferedWriter(target.toPath(), UTF_8)) {
            writer.append(configStr);
        }

        log.info("Test Gateway config written to [%s]", target);
        return target;
    }

    /**
     * Supplies pooled Gateway settings without connecting to a database, so configuration-only
     * tests still reach the validation rule they intend to exercise.
     */
    public static void configurePooledValidation(HaGatewayConfiguration configuration)
    {
        DataStoreConfiguration database = new DataStoreConfiguration();
        database.setJdbcUrl("jdbc:postgresql://localhost/unused_config_validation_database");
        database.setUser("synthetic-config-test");
        database.setDriver("org.postgresql.Driver");
        configuration.setDataStore(database);
        configuration.getTransactionAwareness().setEnabled(true);
        configuration.getTransactionAwareness().getPool().setEnabled(true);
        configuration.getTransactionAwareness().getPool().setEnabled(true);
        configuration.getTransactionAwareness().setIdentityKey("synthetic-test-identity-" + UUID.randomUUID());
        configuration.getTransactionAwareness().setAdminToken("synthetic-test-admin-" + UUID.randomUUID());
    }

    public static Map<String, String> buildPostgresVars(PostgreSQLContainer postgresql)
    {
        return ImmutableMap.<String, String>builder()
                .put("POSTGRESQL_JDBC_URL", postgresql.getJdbcUrl())
                .put("POSTGRESQL_USER", postgresql.getUsername())
                .put("POSTGRESQL_PASSWORD", postgresql.getPassword())
                .buildOrThrow();
    }

    public static String getResourceFileContent(String fileName)
    {
        StringBuilder sb = new StringBuilder();
        InputStream inputStream =
                HaGatewayTestUtils.class.getClassLoader().getResourceAsStream(fileName);
        Scanner scn = new Scanner(inputStream, UTF_8);
        while (scn.hasNextLine()) {
            sb.append(scn.nextLine()).append("\n");
        }
        return sb.toString();
    }

    public static void setUpBackend(
            String name,
            String proxyTo,
            String externalUrl,
            boolean active,
            String routingGroup,
            int routerPort)
            throws Exception
    {
        RequestBody requestBody =
                RequestBody.create(
                        "{ \"name\": \""
                                + name
                                + "\",\"proxyTo\": \""
                                + proxyTo
                                + "\",\"externalUrl\": \""
                                + externalUrl
                                + "\",\"active\": "
                                + active
                                + ",\"routingGroup\": \""
                                + routingGroup
                                + "\"}",
                        MediaType.parse("application/json; charset=utf-8"));
        Request request =
                new Request.Builder()
                        .url("http://localhost:" + routerPort + "/entity?entityType=GATEWAY_BACKEND")
                        .post(requestBody)
                        .build();
        Response response = httpClient.newCall(request).execute();
        assertThat(response.isSuccessful()).isTrue();
        verifyTrinoStatus(routerPort, name);
    }

    public static OracleContainer getOracleContainer()
    {
        return new OracleContainer("gvenzl/oracle-free:23.9-slim");
    }

    private static void verifyTrinoStatus(int port, String name)
            throws IOException
    {
        Request getBackendStateRequest = new Request.Builder()
                .url("http://localhost:%s/api/public/backends/%s/state".formatted(port, name))
                .get()
                .build();

        for (int i = 0; i < 10; i++) {
            try (Response getBackendStateResponse = httpClient.newCall(getBackendStateRequest).execute()) {
                checkState(getBackendStateResponse.isSuccessful());
                JsonCodec<ClusterStats> responseCodec = JsonCodec.jsonCodec(ClusterStats.class);
                ResponseBody getBackendStateResponseBody = requireNonNull(getBackendStateResponse.body(), "getBackendStateResponse.body() is null");
                ClusterStats clusterStats = responseCodec.fromJson(getBackendStateResponseBody.string());
                if (clusterStats.trinoStatus() == TrinoStatus.HEALTHY) {
                    return;
                }
            }
            sleepUninterruptibly(1, TimeUnit.SECONDS);
        }
        throw new IllegalStateException("Trino cluster is not healthy");
    }
}
