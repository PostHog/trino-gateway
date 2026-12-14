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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.nio.file.Files;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestHaGatewayTestUtils
{
    private static final Map<String, String> VARIABLES = Map.of(
            "REQUEST_ROUTER_PORT", "8080",
            "POSTGRESQL_JDBC_URL", "jdbc:postgresql://localhost/unused_fixture_database",
            "POSTGRESQL_USER", "synthetic-fixture",
            "POSTGRESQL_PASSWORD", "synthetic-fixture-password");

    @Test
    void stockFixturesAreNotForcedIntoPooledMode()
            throws Exception
    {
        JsonNode configuration = configuration("test-config-with-forwarded-headers-disabled-template.yml");
        assertThat(configuration.path("routing").path("forwardedHeadersEnabled").asBoolean()).isFalse();
        assertThat(configuration.path("transactionAwareness").isMissingNode()).isTrue();
        assertThat(configuration.path("dataStore").path("jdbcUrl").asText()).isEqualTo(VARIABLES.get("POSTGRESQL_JDBC_URL"));
    }

    @Test
    void stockFixturePreservesAuthenticationAndAuthorization()
            throws Exception
    {
        JsonNode configuration = configuration("auth/auth-test-config.yml");
        assertThat(configuration.path("authentication").path("defaultType").get(0).asText()).isEqualTo("form");
        assertThat(configuration.path("authorization").path("admin").asText()).isEqualTo(".*FOO.*");
        assertThat(configuration.path("presetUsers").path("admin1").path("privileges").asText()).isEqualTo("FOO_BAR");
    }

    @Test
    void findAvailablePortReturnsDistinctPortsInForkPartition()
    {
        String forkNumber = System.getenv("SUREFIRE_FORK_NUMBER");
        if (forkNumber != null) {
            assertThat(forkNumber).matches("fork-[1-9]\\d*");
        }
        int first = HaGatewayTestUtils.findAvailablePort();
        int second = HaGatewayTestUtils.findAvailablePort();
        assertThat(first).isBetween(20000, 31999);
        assertThat(second).isBetween(20000, 31999);
        assertThat(second).isNotEqualTo(first);
        assertThat(HaGatewayTestUtils.forkPartition("fork-1")).isEqualTo(0);
        assertThat(HaGatewayTestUtils.forkPartition("fork-2")).isEqualTo(1);
        assertThat(HaGatewayTestUtils.forkPartition("4")).isEqualTo(3);
    }

    @Test
    void jdbcUrlForDatabaseHandlesHostShortAndInvalidFormats()
    {
        assertThat(HaGatewayTestUtils.jdbcUrlForDatabase("jdbc:postgresql://127.0.0.1:5432/postgres", "isolated_db"))
                .isEqualTo("jdbc:postgresql://127.0.0.1:5432/isolated_db");
        assertThat(HaGatewayTestUtils.jdbcUrlForDatabase("jdbc:postgresql://localhost:55000/test?loggerLevel=OFF", "isolated_db"))
                .isEqualTo("jdbc:postgresql://localhost:55000/isolated_db?loggerLevel=OFF");
        assertThat(HaGatewayTestUtils.jdbcUrlForDatabase("jdbc:postgresql://[::1]:5432/postgres?sslmode=disable", "isolated_db"))
                .isEqualTo("jdbc:postgresql://[::1]:5432/isolated_db?sslmode=disable");
        assertThat(HaGatewayTestUtils.jdbcUrlForDatabase("jdbc:postgresql:test_db", "isolated_db"))
                .isEqualTo("jdbc:postgresql:isolated_db");
        assertThat(HaGatewayTestUtils.jdbcUrlForDatabase("jdbc:postgresql:test_db?sslmode=disable", "isolated_db"))
                .isEqualTo("jdbc:postgresql:isolated_db?sslmode=disable");
        assertThat(HaGatewayTestUtils.jdbcUrlForDatabase("jdbc:postgresql:/", "isolated_db"))
                .isEqualTo("jdbc:postgresql:isolated_db");
        assertThat(HaGatewayTestUtils.jdbcUrlForDatabase("jdbc:postgresql:/?sslmode=disable", "isolated_db"))
                .isEqualTo("jdbc:postgresql:isolated_db?sslmode=disable");
        assertThatThrownBy(() -> HaGatewayTestUtils.jdbcUrlForDatabase("jdbc:postgresql://127.0.0.1:5432", "isolated_db"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> HaGatewayTestUtils.jdbcUrlForDatabase("jdbc:postgresql:", "isolated_db"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> HaGatewayTestUtils.jdbcUrlForDatabase("jdbc:mysql://127.0.0.1:3306/db", "isolated_db"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static JsonNode configuration(String resource)
            throws Exception
    {
        File file = HaGatewayTestUtils.buildGatewayConfig(resource, VARIABLES);
        try {
            return new ObjectMapper(new YAMLFactory()).readTree(file);
        }
        finally {
            Files.delete(file.toPath());
        }
    }
}
