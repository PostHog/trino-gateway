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
package io.trino.gateway.ha.config;

import io.airlift.units.Duration;
import org.junit.jupiter.api.Test;

import java.util.Set;

import static java.util.concurrent.TimeUnit.MINUTES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestRoutingConfiguration
{
    @Test
    void testDefaults()
    {
        RoutingConfiguration routingConfiguration = new RoutingConfiguration();
        assertThat(routingConfiguration.getAsyncTimeout()).isEqualTo(new Duration(2, MINUTES));
        assertThat(routingConfiguration.isForwardedHeadersEnabled()).isTrue();
        assertThat(routingConfiguration.getDefaultRoutingGroup()).isEqualTo("adhoc");
        assertThat(routingConfiguration.isOrgAffinityPooledRoutingEnabled()).isFalse();
        assertThat(routingConfiguration.getAffinityMaxMemoryPressure()).isEqualTo(0.85);
        assertThat(routingConfiguration.getAffinityMemoryPressureExit()).isEqualTo(0.70);
        assertThat(routingConfiguration.getAffinityMemoryOverloadConsecutiveSamples()).isEqualTo(2);
    }

    @Test
    void affinityValidatesThresholdsAndSampleCount()
    {
        RoutingConfiguration routing = new RoutingConfiguration();
        routing.setAffinityMaxMemoryPressure(0.7);
        assertThatThrownBy(routing::validateAffinity).isInstanceOf(IllegalArgumentException.class);
        routing.setAffinityMaxMemoryPressure(Double.NaN);
        assertThatThrownBy(routing::validateAffinity).isInstanceOf(IllegalArgumentException.class);
        routing.setAffinityMaxMemoryPressure(0.8);
        routing.setAffinityMemoryOverloadConsecutiveSamples(0);
        assertThatThrownBy(routing::validateAffinity).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void nullAffinityOperationalPrincipalsAreEmpty()
    {
        RoutingConfiguration routing = new RoutingConfiguration();
        routing.setAffinityUnmappedOperationalPrincipals(Set.of("operations"));
        assertThat(routing.getAffinityUnmappedOperationalPrincipals()).containsExactly("operations");
        routing.setAffinityUnmappedOperationalPrincipals(null);
        assertThat(routing.getAffinityUnmappedOperationalPrincipals()).isEmpty();
    }

    @Test
    void testExplicitPropertyMappings()
    {
        RoutingConfiguration routingConfiguration = new RoutingConfiguration();

        Duration customTimeout = new Duration(5, MINUTES);
        routingConfiguration.setAsyncTimeout(customTimeout);
        assertThat(routingConfiguration.getAsyncTimeout()).isEqualTo(customTimeout);

        routingConfiguration.setForwardedHeadersEnabled(false);
        assertThat(routingConfiguration.isForwardedHeadersEnabled()).isFalse();

        routingConfiguration.setDefaultRoutingGroup("batch");
        assertThat(routingConfiguration.getDefaultRoutingGroup()).isEqualTo("batch");
    }
}
