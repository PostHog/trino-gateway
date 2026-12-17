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

import io.trino.gateway.ha.transaction.TransactionStore.Admission;
import io.trino.gateway.ha.transaction.TransactionStore.BackendRef;
import org.junit.jupiter.api.Test;
import org.weakref.jmx.MBeanExporter;

import javax.management.MBeanServerFactory;
import javax.management.ObjectName;

import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Handler;
import java.util.logging.LogRecord;

import static com.google.common.hash.Hashing.sha256;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

class TestTransactionLifecycleStats
{
    @Test
    void rateLimitsLogsIndependentlyWithoutSamplingCounters()
    {
        AtomicLong time = new AtomicLong();
        TransactionLifecycleStats stats = new TransactionLifecycleStats(time::get);
        BackendRef backend = new BackendRef("fixture", UUID.randomUUID(), "http://private.example.test", "http://private.example.test", "group", "node", "abcde");
        Admission admission = new Admission(UUID.randomUUID(), backend, "owner-secret", "transaction-secret", "20260924_120000_00001_abcde");
        try (CapturedLogs logs = new CapturedLogs()) {
            for (int index = 0; index < 1000; index++) {
                stats.notFoundContinuation(admission, true);
                stats.uncertain(admission, 503, true);
                stats.uncertain(admission, 0, false);
                stats.drain("unsafe\ninstance", backend.incarnation(), "DRAINING", 2, 3, 4);
                stats.terminalResult(false);
                stats.terminalResult(true);
                stats.superseded(admission, index % 2 == 0);
            }
            assertThat(logs.messages).hasSize(5);
            assertThat(logs.messages).anySatisfy(message -> assertThat(message).contains("reason=ADMISSION_SUPERSEDED", "source=sweep"));
            assertThat(logs.messages).anySatisfy(message -> assertThat(message).contains("reason=POOL_DRAIN_BLOCKED", "instance=redacted", "pendingRequests=2", "openTransactions=3", "activeQueries=4"));
            assertThat(logs.messages).allSatisfy(message -> assertThat(message).doesNotContain("private.example", "owner-secret", "transaction-secret", "\n"));
            assertThat(stats.getExecutingNotFoundResponses().getTotalCount()).isEqualTo(1000);
            assertThat(stats.getMarkUncertainSuccesses().getTotalCount()).isEqualTo(1000);
            assertThat(stats.getMarkUncertainFailures().getTotalCount()).isEqualTo(1000);
            assertThat(stats.getBlockedDrainObservations().getTotalCount()).isEqualTo(1000);
            assertThat(stats.getTerminalResults().getTotalCount()).isEqualTo(1000);
            assertThat(stats.getCancellationAcknowledgements().getTotalCount()).isEqualTo(1000);
            assertThat(stats.getSupersededAdmissions().getTotalCount()).isEqualTo(500);
            assertThat(stats.getSweptSupersededAdmissions().getTotalCount()).isEqualTo(500);
            time.addAndGet(SECONDS.toNanos(30));
            stats.uncertain(admission, 503, true);
            assertThat(logs.messages).hasSize(6);
        }
    }

    @Test
    void ignoresNonDrainingAndUnblockedMembers()
    {
        TransactionLifecycleStats stats = new TransactionLifecycleStats();
        stats.drain("member", UUID.randomUUID(), "ACTIVE", 1, 2, 3);
        stats.drain("member", UUID.randomUUID(), "DRAINING", 0, 0, 0);
        assertThat(stats.getBlockedDrainObservations().getTotalCount()).isZero();
    }

    @Test
    void exportsCounterAttributesWithoutDynamicLabels()
            throws Exception
    {
        var server = MBeanServerFactory.newMBeanServer();
        var exporter = new MBeanExporter(server);
        var stats = new TransactionLifecycleStats();
        ObjectName name = new ObjectName("test:type=TransactionLifecycleStats");
        exporter.export(name, stats);
        try {
            stats.terminalResult(false);
            assertThat(server.getAttribute(name, "TerminalResults.TotalCount")).isEqualTo(1L);
            assertThat(server.getMBeanInfo(name).getAttributes()).allSatisfy(attribute ->
                    assertThat(attribute.getName()).doesNotContain("query", "instance", "incarnation"));
        }
        finally {
            exporter.unexport(name);
        }
    }

    @Test
    void exportsMemorySpilloversOnlyAndEvictsTheLeastRecentlyUsedCounter()
            throws Exception
    {
        var server = MBeanServerFactory.newMBeanServer();
        var stats = new TransactionLifecycleStats();
        stats.setExporter(new MBeanExporter(server));
        stats.affinityDispatch("tenant-0", false, false, true, false);
        for (int index = 0; index < 200; index++) {
            stats.affinityDispatch("tenant-" + index, true, false, false, false);
        }
        var pattern = new ObjectName("io.trino.gateway.ha.transaction:name=TenantAffinitySpilloverStats,*");
        stats.publishTenantSpillovers();
        assertThat(server.queryNames(pattern, null)).isEmpty();

        stats.affinityDispatch("tenant-0", true, true, false, false);
        assertThat(server.queryNames(pattern, null)).isEmpty();
        stats.publishTenantSpillovers();
        ObjectName oldest = server.queryNames(pattern, null).iterator().next();
        for (int index = 1; index < 128; index++) {
            stats.affinityDispatch("tenant-" + index, false, true, false, false);
        }
        stats.affinityDispatch("tenant-1", false, true, false, false);
        stats.publishTenantSpillovers();
        Set<ObjectName> beforeEviction = server.queryNames(pattern, null);
        stats.affinityDispatch("tenant-new", false, true, false, false);
        stats.publishTenantSpillovers();

        assertThat(stats.getAffinityHomeHits().getTotalCount()).isEqualTo(1);
        assertThat(stats.getAffinityUnavailablePrimarySpillovers().getTotalCount()).isEqualTo(201);
        assertThat(stats.getAffinityMemoryPressureSpillovers().getTotalCount()).isEqualTo(130);
        assertThat(stats.getAffinityPressuredFallbacks().getTotalCount()).isEqualTo(1);
        assertThat(stats.getAffinityTenantSpilloverEvictions().getTotalCount()).isEqualTo(1);
        Set<ObjectName> names = server.queryNames(pattern, null);
        assertThat(names).hasSize(128);
        assertThat(names).doesNotContain(oldest);
        assertThat(names.stream().filter(name -> !beforeEviction.contains(name)).toList()).hasSize(1);
    }

    @Test
    void localityReadFailureKeepsTheLastSnapshotAndReportsItsAge()
            throws Exception
    {
        var server = MBeanServerFactory.newMBeanServer();
        var now = new AtomicLong();
        var stats = new TransactionLifecycleStats(now::get);
        stats.setExporter(new MBeanExporter(server));
        var pattern = new ObjectName("io.trino.gateway.ha.transaction:name=TenantAffinityActiveClusters,*");

        assertThat(stats.getAffinityLocalitySnapshotAgeSeconds()).isEqualTo(-1);
        stats.updateAffinityActiveClusters(Map.of("tenant-a", 2L));
        ObjectName gauge = server.queryNames(pattern, null).iterator().next();
        now.addAndGet(SECONDS.toNanos(8));
        stats.affinityLocalityReadFailed(new IllegalStateException("fixture read failure"));
        assertThat(stats.getAffinityLocalityReadFailures().getTotalCount()).isEqualTo(1);
        assertThat(stats.getAffinityLocalitySnapshotAgeSeconds()).isEqualTo(8);
        assertThat(server.getAttribute(gauge, "ActiveClusters")).isEqualTo(2L);

        stats.updateAffinityActiveClusters(Map.of());
        assertThat(stats.getAffinityLocalitySnapshotAgeSeconds()).isZero();
        assertThat(server.queryNames(pattern, null)).isEmpty();
    }

    @Test
    void reportsMemorySignalGapsWithoutPublishingTenantCounters()
    {
        var stats = new TransactionLifecycleStats();
        stats.affinityObservation(new PooledRoutingAffinity.Observation(3, 2));
        stats.affinityDispatch("tenant-a", false, false, false, true);
        assertThat(stats.getAffinityMissingRawSamples().getTotalCount()).isEqualTo(3);
        assertThat(stats.getAffinityLatchedMembers()).isEqualTo(2);
        assertThat(stats.getAffinityStaleNoSpills().getTotalCount()).isEqualTo(1);
        assertThat(stats.getAffinityMemoryPressureSpillovers().getTotalCount()).isZero();
    }

    @Test
    void activeClusterGaugeIsRemovedWhenWorkFinishesAndSharesThePrivateTenantHash()
            throws Exception
    {
        var server = MBeanServerFactory.newMBeanServer();
        var stats = new TransactionLifecycleStats();
        stats.setExporter(new MBeanExporter(server));
        stats.affinityDispatch("tenant-0", false, true, false, false);
        stats.publishTenantSpillovers();
        stats.updateAffinityActiveClusters(Map.of("tenant-0", 2L));

        var active = new ObjectName("io.trino.gateway.ha.transaction:name=TenantAffinityActiveClusters,*");
        var spillovers = new ObjectName("io.trino.gateway.ha.transaction:name=TenantAffinitySpilloverStats,*");
        var gauge = server.queryNames(active, null).iterator().next();
        var counter = server.queryNames(spillovers, null).iterator().next();
        assertThat(gauge.getKeyProperty("tenant_hash"))
                .isEqualTo(counter.getKeyProperty("tenant_hash"))
                .isNotEqualTo(sha256().hashString("tenant-0", UTF_8).toString());
        assertThat(server.getAttribute(gauge, "ActiveClusters")).isEqualTo(2L);
        stats.updateAffinityActiveClusters(Map.of("tenant-0", 1L));
        assertThat(server.getAttribute(gauge, "ActiveClusters")).isEqualTo(1L);
        stats.updateAffinityActiveClusters(Map.of());
        assertThat(server.queryNames(active, null)).isEmpty();
        assertThat(server.queryNames(spillovers, null)).containsExactly(counter);
    }

    static final class CapturedLogs
            implements AutoCloseable
    {
        private final CopyOnWriteArrayList<String> messages = new CopyOnWriteArrayList<>();
        private final java.util.logging.Logger logger = java.util.logging.Logger.getLogger(TransactionLifecycleStats.class.getName());
        private final Handler handler = new Handler()
        {
            @Override
            public void publish(LogRecord record)
            {
                messages.add(record.getMessage());
            }

            @Override
            public void flush() {}

            @Override
            public void close() {}
        };

        CapturedLogs()
        {
            logger.addHandler(handler);
        }

        @Override
        public void close()
        {
            logger.removeHandler(handler);
        }
    }
}
