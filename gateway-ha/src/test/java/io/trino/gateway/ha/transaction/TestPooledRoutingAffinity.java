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
import io.trino.gateway.ha.clustermonitor.ExternalLoad;
import io.trino.gateway.ha.clustermonitor.ExternalLoad.RawMemorySample;
import io.trino.gateway.ha.clustermonitor.TrinoStatus;
import io.trino.gateway.ha.config.RoutingConfiguration;
import io.trino.gateway.ha.transaction.PoolStore.Candidate;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.UUID;

import static java.util.concurrent.TimeUnit.MINUTES;
import static org.assertj.core.api.Assertions.assertThat;

final class TestPooledRoutingAffinity
{
    private static final List<Candidate> MEMBERS = List.of(candidate("i-1"), candidate("i-2"), candidate("i-3"));
    private long epochMillis = 1_000_000;
    private final PooledRoutingAffinity affinity = new PooledRoutingAffinity(new RoutingConfiguration(), 10, () -> epochMillis);
    private long now;

    @Test
    void fallsBackToRankedActiveMembersWhenNoMemberHasUsableHealth()
    {
        var draining = new Candidate("i-3", UUID.randomUUID(), "i-3", "http://i-3.example.test", "r-1", false, false);
        assertThat(affinity.select("org-42", List.of(MEMBERS.get(1), MEMBERS.getFirst(), draining), _ -> false, now).candidates())
                .extracting(Candidate::instanceId)
                .containsExactly("i-1", "i-2");
    }

    @Test
    void triesCachedUnhealthyActiveMembersAfterTheHealthyTier()
    {
        assertThat(affinity.select("org-42", MEMBERS, member -> member.instanceId().equals("i-2"), now).candidates())
                .extracting(Candidate::instanceId)
                .containsExactly("i-2", "i-3", "i-1");
    }

    @Test
    void minuteScrapesAndOneMissingSamplePreserveTheOverloadLatch()
    {
        PooledRoutingAffinity minuteAffinity = new PooledRoutingAffinity(new RoutingConfiguration(), MINUTES.toNanos(2), () -> epochMillis);
        for (int minute = 1; minute <= 6; minute++) {
            epochMillis += 60_000;
            double pressure = minute <= 2 ? 0.95 : 0.20;
            ClusterStats home = sample("i-3", -1);
            if (minute != 4) {
                home = home.toBuilder().externalLoad(Optional.of(new ExternalLoad(
                        OptionalInt.empty(),
                        OptionalInt.empty(),
                        OptionalLong.empty(),
                        OptionalLong.empty(),
                        OptionalInt.empty(),
                        Optional.of(new RawMemorySample(pressure, epochMillis, epochMillis - 65_000))))).build();
            }
            long observedAt = MINUTES.toNanos(minute);
            minuteAffinity.observe(List.of(home, sample("i-1", 20), sample("i-2", 20)), observedAt);
            assertThat(minuteAffinity.select("org-42", MEMBERS, _ -> true, observedAt).candidates().getFirst().instanceId())
                    .describedAs("monitor observation %s", minute)
                    .isEqualTo(minute == 1 || minute == 6 ? "i-3" : "i-1");
        }
    }

    @Test
    void aSilentMonitorClearsTheLatchedOverload()
    {
        observe(95, 20);
        observe(95, 20);
        assertHome("i-1");
        now += 11;
        observe(95, 20);
        assertHome("i-3");
        observe(95, 20);
        assertHome("i-1");
    }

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

    @Test
    void usesDistinctScrapesForRecoveryAndDropsASeriesThatStopsScraping()
    {
        observeScrape(0.95, ++epochMillis);
        observeScrape(0.95, ++epochMillis);
        assertHome("i-1");

        long firstRecovery = ++epochMillis;
        observeScrape(0.20, firstRecovery);
        epochMillis++;
        observeScrape(0.20, firstRecovery);
        assertHome("i-1");
        observeScrape(0.20, ++epochMillis);
        assertHome("i-3");

        observeScrape(0.95, ++epochMillis);
        long lastHigh = ++epochMillis;
        observeScrape(0.95, lastHigh);
        assertHome("i-1");
        epochMillis += 120_001;
        observeScrape(0.95, lastHigh);
        assertHome("i-3");
        observeScrape(0.95, ++epochMillis);
        assertHome("i-3");
    }

    private void observeScrape(double primaryPressure, long primaryScrapeMillis)
    {
        var primary = new ExternalLoad(
                OptionalInt.empty(),
                OptionalInt.empty(),
                OptionalLong.empty(),
                OptionalLong.empty(),
                OptionalInt.empty(),
                Optional.of(new RawMemorySample(primaryPressure, epochMillis, primaryScrapeMillis)));
        affinity.observe(List.of(
                sample("i-3", -1).toBuilder().externalLoad(Optional.of(primary)).build(),
                sample("i-1", 20),
                sample("i-2", 20)), ++now);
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
