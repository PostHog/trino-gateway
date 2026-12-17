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

import io.trino.gateway.ha.clustermonitor.ClusterStats;
import io.trino.gateway.ha.clustermonitor.TrinoStatus;
import io.trino.gateway.ha.config.RoutingConfiguration;
import io.trino.gateway.ha.transaction.PoolStore.Candidate;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

final class TestPooledRoutingAffinity
{
    private static final List<Candidate> MEMBERS = List.of(candidate("i-1"), candidate("i-2"), candidate("i-3"));
    private final PooledRoutingAffinity affinity = new PooledRoutingAffinity(new RoutingConfiguration(), 10);
    private long now;

    @Test
    void requiresFreshConsecutiveSamplesToEnterAndExit()
    {
        observe(85, 20);
        observe(90, 20);
        for (int request = 0; request < 5; request++) {
            assertHome("i-3");
        }
        observe(-1, 20);
        observe(90, 20);
        assertHome("i-3");
        observe(90, 20);
        assertHome("i-1");
        observe(80, 20);
        assertHome("i-1");
        observe(69, 20);
        assertHome("i-1");
        observe(70, 20);
        observe(69, 20);
        assertHome("i-1");
        observe(69, 20);
        assertHome("i-3");
    }

    @Test
    void usesOnlyTheNextEligibleMemberForMemorySpillover()
    {
        observe(90, 20);
        observe(90, 20);
        assertThat(selection().memorySpillover()).isTrue();
        assertThat(selection().candidates()).extracting(Candidate::instanceId).containsExactly("i-1", "i-3", "i-2");

        observe(90, 70);
        assertHome("i-3");
        observe(90, 90);
        observe(90, 90);
        assertHome("i-3");
        assertThat(selection().pressuredFallback()).isTrue();
        // The secondary must exit its own overload state before it can receive a spillover.
        observe(90, 20);
        assertHome("i-3");
        observe(90, 20);
        assertHome("i-1");
        observe(90, -1);
        assertHome("i-3");
    }

    @Test
    void staleSamplesCannotCombineIntoAStreakOrTriggerASpillover()
    {
        observe(90, 20);
        now += 11;
        observe(90, 20);
        assertHome("i-3");
        observe(90, 20);
        assertHome("i-1");
        now += 11;
        assertHome("i-3");
    }

    private void observe(int primary, int secondary)
    {
        affinity.observe(List.of(sample("i-3", primary), sample("i-1", secondary), sample("i-2", 10)), ++now);
    }

    private PooledRoutingAffinity.Selection selection()
    {
        return affinity.select("org-42", MEMBERS, _ -> true, now);
    }

    private void assertHome(String member)
    {
        assertThat(selection().candidates().getFirst().instanceId()).isEqualTo(member);
    }

    private static Candidate candidate(String name)
    {
        return new Candidate(name, UUID.randomUUID(), name, "http://" + name + ".example.test", "r-1", false);
    }

    private static ClusterStats sample(String name, int pressure)
    {
        ClusterStats.Builder stats = ClusterStats.builder(name)
                .proxyTo("http://" + name + ".example.test")
                .trinoStatus(TrinoStatus.HEALTHY);
        if (pressure >= 0) {
            stats.reservedQueryMemoryBytes(pressure).maxQueryMemoryBytes(100);
        }
        return stats.build();
    }
}
