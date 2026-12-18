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

import com.google.common.hash.HashFunction;
import com.google.inject.Inject;
import io.airlift.log.Logger;
import io.airlift.stats.CounterStat;
import io.trino.gateway.ha.transaction.TransactionStore.Admission;
import jakarta.annotation.Nullable;
import org.weakref.jmx.MBeanExporter;
import org.weakref.jmx.Managed;
import org.weakref.jmx.Nested;

import java.security.SecureRandom;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

import static com.google.common.hash.Hashing.hmacSha256;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.SECONDS;

public final class TransactionLifecycleStats
{
    private static final Logger log = Logger.get(TransactionLifecycleStats.class);
    private static final long LOG_INTERVAL_NANOS = SECONDS.toNanos(30);
    static final int MAX_AFFINITY_TENANTS = 128;
    private static final int MAX_PENDING_TENANT_SPILLOVERS = 4096;

    private enum Event
    {
        EXECUTING_RESULT_NOT_FOUND, MARK_UNCERTAIN_SUCCEEDED, MARK_UNCERTAIN_FAILED, ADMISSION_SUPERSEDED, POOL_DRAIN_BLOCKED, LEDGER_RETENTION, LEDGER_RETENTION_FAILED, AFFINITY_LOCALITY_READ_FAILED
    }

    private final CounterStat terminalResults = new CounterStat();
    private final CounterStat cancellationAcknowledgements = new CounterStat();
    private final CounterStat notFoundContinuations = new CounterStat();
    private final CounterStat executingNotFoundResponses = new CounterStat();
    private final CounterStat markUncertainSuccesses = new CounterStat();
    private final CounterStat markUncertainFailures = new CounterStat();
    private final CounterStat supersededAdmissions = new CounterStat();
    private final CounterStat sweptSupersededAdmissions = new CounterStat();
    private final CounterStat supersededSweepFailures = new CounterStat();
    private final CounterStat blockedDrainObservations = new CounterStat();
    private final CounterStat ledgerRowsDeleted = new CounterStat();
    private final CounterStat ledgerRetentionFailures = new CounterStat();
    private final CounterStat affinityHomeHits = new CounterStat();
    private final CounterStat affinityMemoryPressureSpillovers = new CounterStat();
    private final CounterStat affinityUnavailablePrimarySpillovers = new CounterStat();
    private final CounterStat affinityPressuredFallbacks = new CounterStat();
    private final CounterStat affinityTenantSpilloverEvictions = new CounterStat();
    private final CounterStat affinityTenantSpilloverSamplesDropped = new CounterStat();
    private final CounterStat affinityStaleNoSpills = new CounterStat();
    private final CounterStat affinityMissingRawSamples = new CounterStat();
    private final CounterStat affinityBindingChanges = new CounterStat();
    private final CounterStat affinityTenantRejections = new CounterStat();
    private final CounterStat affinityLocalityReadFailures = new CounterStat();
    private final ConcurrentLinkedQueue<String> pendingTenantSpillovers = new ConcurrentLinkedQueue<>();
    private final Semaphore pendingTenantSpilloverSlots = new Semaphore(MAX_PENDING_TENANT_SPILLOVERS);
    private final LinkedHashMap<String, TenantAffinitySpilloverStats> tenantSpillovers = new LinkedHashMap<>(16, 0.75f, true);
    private final Map<String, TenantAffinityActiveClusters> tenantActiveClusters = new HashMap<>();
    private final HashFunction tenantHash = hmacSha256(new SecureRandom().generateSeed(32));
    private final EnumMap<Event, AtomicLong> lastLogNanos = new EnumMap<>(Event.class);
    private final LongSupplier nanoTime;
    private volatile int affinityLatchedMembers;
    private volatile long lastAffinityLocalityReadNanos = Long.MIN_VALUE;
    @Nullable
    private volatile MBeanExporter exporter;

    public TransactionLifecycleStats()
    {
        this(System::nanoTime);
    }

    TransactionLifecycleStats(LongSupplier nanoTime)
    {
        this.nanoTime = nanoTime;
        for (Event event : Event.values()) {
            lastLogNanos.put(event, new AtomicLong(Long.MIN_VALUE));
        }
    }

    @Inject
    void setExporter(MBeanExporter exporter)
    {
        this.exporter = exporter;
    }

    void affinityDispatch(String tenant, boolean unavailablePrimary, boolean memoryPressure, boolean pressuredFallback, boolean staleNoSpill)
    {
        if (pressuredFallback) {
            affinityPressuredFallbacks.update(1);
        }
        if (staleNoSpill) {
            affinityStaleNoSpills.update(1);
        }
        if (!unavailablePrimary && !memoryPressure) {
            affinityHomeHits.update(1);
            return;
        }
        if (unavailablePrimary) {
            affinityUnavailablePrimarySpillovers.update(1);
        }
        if (memoryPressure) {
            affinityMemoryPressureSpillovers.update(1);
            if (pendingTenantSpilloverSlots.tryAcquire()) {
                pendingTenantSpillovers.add(tenant);
            }
            else {
                affinityTenantSpilloverSamplesDropped.update(1);
            }
        }
    }

    // Only the periodic metrics task touches the per-tenant MBeans. The request path queues bounded samples.
    void publishTenantSpillovers()
    {
        var batch = new LinkedHashMap<String, Long>(16, 0.75f, true);
        for (int index = 0; index < MAX_PENDING_TENANT_SPILLOVERS; index++) {
            String tenant = pendingTenantSpillovers.poll();
            if (tenant == null) {
                break;
            }
            pendingTenantSpilloverSlots.release();
            batch.merge(tenant, 1L, Long::sum);
            if (batch.size() > MAX_AFFINITY_TENANTS) {
                affinityTenantSpilloverSamplesDropped.update(batch.pollFirstEntry().getValue());
            }
        }
        batch.forEach(this::recordTenantSpillover);
    }

    private void recordTenantSpillover(String tenant, long count)
    {
        TenantAffinitySpilloverStats stats = tenantSpillovers.get(tenant);
        if (stats == null) {
            if (tenantSpillovers.size() >= MAX_AFFINITY_TENANTS) {
                String oldest = tenantSpillovers.firstEntry().getKey();
                if (!unexportTenant(oldest, TenantAffinitySpilloverStats.class)) {
                    affinityTenantSpilloverSamplesDropped.update(count);
                    return;
                }
                tenantSpillovers.remove(oldest);
                affinityTenantSpilloverEvictions.update(1);
            }
            stats = new TenantAffinitySpilloverStats();
            exportTenant(tenant, stats, TenantAffinitySpilloverStats.class);
            tenantSpillovers.put(tenant, stats);
        }
        stats.spillovers.update(count);
    }

    void updateAffinityActiveClusters(Map<String, Long> clusters)
    {
        tenantActiveClusters.entrySet().removeIf(entry -> {
            if (clusters.containsKey(entry.getKey())) {
                return false;
            }
            entry.getValue().activeClusters = 0;
            return unexportTenant(entry.getKey(), TenantAffinityActiveClusters.class);
        });
        clusters.forEach((tenant, count) -> {
            TenantAffinityActiveClusters stats = tenantActiveClusters.get(tenant);
            if (stats != null) {
                stats.activeClusters = count;
            }
            else if (tenantActiveClusters.size() < MAX_AFFINITY_TENANTS) {
                stats = new TenantAffinityActiveClusters();
                stats.activeClusters = count;
                exportTenant(tenant, stats, TenantAffinityActiveClusters.class);
                tenantActiveClusters.put(tenant, stats);
            }
        });
        lastAffinityLocalityReadNanos = nanoTime.getAsLong();
    }

    void affinityObservation(PooledRoutingAffinity.Observation observation)
    {
        affinityMissingRawSamples.update(observation.missingSamples());
        affinityLatchedMembers = observation.latchedMembers();
    }

    void affinityBindingChanged()
    {
        affinityBindingChanges.update(1);
    }

    void affinityTenantRejected()
    {
        affinityTenantRejections.update(1);
    }

    void affinityLocalityReadFailed(RuntimeException failure)
    {
        affinityLocalityReadFailures.update(1);
        if (mayLog(Event.AFFINITY_LOCALITY_READ_FAILED)) {
            log.warn("Active affinity cluster read failed (%s). Keeping the last snapshot", failure.getClass().getSimpleName());
        }
    }

    private void exportTenant(String tenant, Object stats, Class<?> type)
    {
        MBeanExporter current = exporter;
        if (current != null) {
            try {
                current.exportWithGeneratedName(stats, type, tenantProperties(tenant, type));
            }
            catch (RuntimeException e) {
                log.debug(e, "Could not export tenant affinity metrics");
            }
        }
    }

    private boolean unexportTenant(String tenant, Class<?> type)
    {
        MBeanExporter current = exporter;
        if (current != null) {
            try {
                current.unexportWithGeneratedName(type, tenantProperties(tenant, type));
            }
            catch (RuntimeException e) {
                log.debug(e, "Could not unexport tenant affinity metrics");
                return false;
            }
        }
        return true;
    }

    private Map<String, String> tenantProperties(String tenant, Class<?> type)
    {
        return Map.of("name", type.getSimpleName(), "tenant_hash", tenantHash.hashString(tenant, UTF_8).toString());
    }

    public static final class TenantAffinityActiveClusters
    {
        private volatile long activeClusters;

        @Managed
        public long getActiveClusters()
        {
            return activeClusters;
        }
    }

    public static final class TenantAffinitySpilloverStats
    {
        private final CounterStat spillovers = new CounterStat();

        @Managed
        @Nested
        public CounterStat getSpillovers()
        {
            return spillovers;
        }
    }

    @Managed
    @Nested
    public CounterStat getAffinityHomeHits()
    {
        return affinityHomeHits;
    }

    @Managed
    @Nested
    public CounterStat getAffinityMemoryPressureSpillovers()
    {
        return affinityMemoryPressureSpillovers;
    }

    @Managed
    @Nested
    public CounterStat getAffinityUnavailablePrimarySpillovers()
    {
        return affinityUnavailablePrimarySpillovers;
    }

    @Managed
    @Nested
    public CounterStat getAffinityPressuredFallbacks()
    {
        return affinityPressuredFallbacks;
    }

    @Managed
    @Nested
    public CounterStat getAffinityTenantSpilloverEvictions()
    {
        return affinityTenantSpilloverEvictions;
    }

    @Managed
    @Nested
    public CounterStat getAffinityTenantSpilloverSamplesDropped()
    {
        return affinityTenantSpilloverSamplesDropped;
    }

    @Managed
    @Nested
    public CounterStat getAffinityStaleNoSpills()
    {
        return affinityStaleNoSpills;
    }

    @Managed
    @Nested
    public CounterStat getAffinityMissingRawSamples()
    {
        return affinityMissingRawSamples;
    }

    @Managed
    @Nested
    public CounterStat getAffinityBindingChanges()
    {
        return affinityBindingChanges;
    }

    @Managed
    @Nested
    public CounterStat getAffinityTenantRejections()
    {
        return affinityTenantRejections;
    }

    @Managed
    @Nested
    public CounterStat getAffinityLocalityReadFailures()
    {
        return affinityLocalityReadFailures;
    }

    @Managed
    public int getAffinityLatchedMembers()
    {
        return affinityLatchedMembers;
    }

    @Managed
    public long getAffinityLocalitySnapshotAgeSeconds()
    {
        long last = lastAffinityLocalityReadNanos;
        return last == Long.MIN_VALUE ? -1 : SECONDS.convert(nanoTime.getAsLong() - last, java.util.concurrent.TimeUnit.NANOSECONDS);
    }

    void terminalResult(boolean cancellation)
    {
        (cancellation ? cancellationAcknowledgements : terminalResults).update(1);
    }

    void notFoundContinuation(Admission admission, boolean executingNotFound)
    {
        notFoundContinuations.update(1);
        if (executingNotFound) {
            executingNotFoundResponses.update(1);
            requestLog(Event.EXECUTING_RESULT_NOT_FOUND, admission, 404);
        }
    }

    void uncertain(Admission admission, int status, boolean persisted)
    {
        (persisted ? markUncertainSuccesses : markUncertainFailures).update(1);
        requestLog(persisted ? Event.MARK_UNCERTAIN_SUCCEEDED : Event.MARK_UNCERTAIN_FAILED, admission, status);
    }

    /**
     * @param swept true when the maintenance sweep settled an admission already marked uncertain,
     *         false when a failed request settled it directly
     */
    void superseded(Admission admission, boolean swept)
    {
        (swept ? sweptSupersededAdmissions : supersededAdmissions).update(1);
        if (mayLog(Event.ADMISSION_SUPERSEDED)) {
            log.info("reason=%s admission=%s query=%s incarnation=%s source=%s",
                    Event.ADMISSION_SUPERSEDED,
                    admission.id(),
                    safeIdentifier(admission.queryId()),
                    admission.backend().incarnation(),
                    swept ? "sweep" : "request");
        }
    }

    void drain(String instance, UUID incarnation, String phase, long pending, long transactions, long queries)
    {
        if (!phase.equals("DRAINING") || (pending == 0 && transactions == 0 && queries == 0)) {
            return;
        }
        blockedDrainObservations.update(1);
        if (mayLog(Event.POOL_DRAIN_BLOCKED)) {
            log.info("reason=POOL_DRAIN_BLOCKED instance=%s incarnation=%s pendingRequests=%s openTransactions=%s activeQueries=%s",
                    safeIdentifier(instance),
                    incarnation,
                    pending,
                    transactions,
                    queries);
        }
    }

    void ledgerRetention(long queries, long admissions, long capabilities, long bindings)
    {
        long rows = queries + admissions + capabilities + bindings;
        ledgerRowsDeleted.update(rows);
        if (rows > 0 && mayLog(Event.LEDGER_RETENTION)) {
            log.info("reason=LEDGER_RETENTION queries=%s admissions=%s capabilities=%s bindings=%s", queries, admissions, capabilities, bindings);
        }
    }

    void ledgerRetentionFailed(RuntimeException failure)
    {
        ledgerRetentionFailures.update(1);
        if (mayLog(Event.LEDGER_RETENTION_FAILED)) {
            String state = "NONE";
            for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
                if (cause instanceof java.sql.SQLException sql && sql.getSQLState() != null) {
                    state = sql.getSQLState().replaceAll("[^0-9A-Z]", "");
                    break;
                }
            }
            log.warn("reason=LEDGER_RETENTION_FAILED exception=%s sqlState=%s; will retry on next run", failure.getClass().getSimpleName(), state);
        }
    }

    private void requestLog(Event event, Admission admission, int status)
    {
        if (mayLog(event)) {
            log.warn("reason=%s admission=%s query=%s incarnation=%s status=%s",
                    event,
                    admission.id(),
                    safeIdentifier(admission.queryId()),
                    admission.backend().incarnation(),
                    status);
        }
    }

    private boolean mayLog(Event event)
    {
        AtomicLong previousLog = lastLogNanos.get(event);
        long previous = previousLog.get();
        long now = nanoTime.getAsLong();
        return (previous == Long.MIN_VALUE || now - previous >= LOG_INTERVAL_NANOS) && previousLog.compareAndSet(previous, now);
    }

    private static String safeIdentifier(String value)
    {
        return value == null ? "none" : value.matches("[a-zA-Z0-9_.-]{1,128}") ? value : "redacted";
    }

    @Managed
    @Nested
    public CounterStat getTerminalResults()
    {
        return terminalResults;
    }

    @Managed
    @Nested
    public CounterStat getCancellationAcknowledgements()
    {
        return cancellationAcknowledgements;
    }

    @Managed
    @Nested
    public CounterStat getNotFoundContinuations()
    {
        return notFoundContinuations;
    }

    @Managed
    @Nested
    public CounterStat getExecutingNotFoundResponses()
    {
        return executingNotFoundResponses;
    }

    @Managed
    @Nested
    public CounterStat getMarkUncertainSuccesses()
    {
        return markUncertainSuccesses;
    }

    @Managed
    @Nested
    public CounterStat getMarkUncertainFailures()
    {
        return markUncertainFailures;
    }

    @Managed
    @Nested
    public CounterStat getSupersededAdmissions()
    {
        return supersededAdmissions;
    }

    @Managed
    @Nested
    public CounterStat getSweptSupersededAdmissions()
    {
        return sweptSupersededAdmissions;
    }

    /**
     * Counts sweep runs that failed or left some admission unsettled, at most once per run.
     * A failing sweep leaves superseded admissions blocking drain, so alert on a sustained rate.
     */
    void supersededSweepFailed()
    {
        supersededSweepFailures.update(1);
    }

    @Managed
    @Nested
    public CounterStat getSupersededSweepFailures()
    {
        return supersededSweepFailures;
    }

    @Managed
    @Nested
    public CounterStat getBlockedDrainObservations()
    {
        return blockedDrainObservations;
    }

    @Managed
    @Nested
    public CounterStat getLedgerRowsDeleted()
    {
        return ledgerRowsDeleted;
    }

    @Managed
    @Nested
    public CounterStat getLedgerRetentionFailures()
    {
        return ledgerRetentionFailures;
    }
}
