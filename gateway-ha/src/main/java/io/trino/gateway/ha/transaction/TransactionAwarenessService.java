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

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.annotations.VisibleForTesting;
import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.airlift.http.client.HeaderName;
import io.airlift.http.client.HttpClient;
import io.airlift.http.client.StringResponseHandler.StringResponse;
import io.airlift.log.Logger;
import io.airlift.units.Duration;
import io.trino.gateway.ha.clustermonitor.ClusterStats;
import io.trino.gateway.ha.clustermonitor.ForMonitor;
import io.trino.gateway.ha.clustermonitor.TrinoClusterStatsObserver;
import io.trino.gateway.ha.clustermonitor.TrinoStatus;
import io.trino.gateway.ha.config.HaGatewayConfiguration;
import io.trino.gateway.ha.config.PoolLifecycleConfiguration;
import io.trino.gateway.ha.config.ProxyBackendConfiguration;
import io.trino.gateway.ha.config.RoutingConfiguration;
import io.trino.gateway.ha.config.TransactionAwarenessConfiguration;
import io.trino.gateway.ha.handler.schema.RoutingDestination;
import io.trino.gateway.ha.handler.schema.RoutingTargetResponse;
import io.trino.gateway.ha.router.BackendLoad;
import io.trino.gateway.ha.router.GatewayBackendManager;
import io.trino.gateway.ha.router.RoutingGroupSelector;
import io.trino.gateway.ha.router.RoutingManager;
import io.trino.gateway.ha.router.TrinoRequestUser;
import io.trino.gateway.ha.router.schema.RoutingSelectorResponse;
import io.trino.gateway.ha.transaction.TransactionStore.Admission;
import io.trino.gateway.ha.transaction.TransactionStore.BackendRef;
import io.trino.gateway.ha.transaction.TransactionStore.QueryBinding;
import io.trino.gateway.ha.transaction.TransactionStore.ResponseObservation;
import io.trino.gateway.ha.transaction.TransactionStore.StoreException;
import io.trino.gateway.proxyserver.ProxyResponseHandler.ProxyResponse;
import jakarta.annotation.Nullable;
import jakarta.annotation.PreDestroy;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletRequestWrapper;
import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.core.Response;
import org.jdbi.v3.core.Jdbi;

import java.io.IOException;
import java.net.URI;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.Enumeration;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.http.client.Request.Builder.prepareGet;
import static io.airlift.http.client.StringResponseHandler.createStringResponseHandler;
import static io.trino.gateway.ha.handler.HttpUtils.TRINO_REQUEST_USER;
import static io.trino.gateway.ha.handler.ProxyUtils.buildUriWithNewCluster;
import static io.trino.gateway.ha.handler.ProxyUtils.extractQueryIdIfPresent;
import static io.trino.gateway.ha.persistence.DatabaseDeadline.withDeadline;
import static io.trino.gateway.ha.transaction.TransactionIdentity.canonicalTransactionId;
import static io.trino.gateway.ha.transaction.TransactionIdentity.error;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;

@Singleton
public class TransactionAwarenessService
        implements TrinoClusterStatsObserver
{
    private static final Logger log = Logger.get(TransactionAwarenessService.class);
    private static final long SUPERSEDED_SWEEP_INITIAL_DELAY_SECONDS = 10;
    private static final long SUPERSEDED_SWEEP_INTERVAL_SECONDS = 60;
    private static final int SUPERSEDED_SWEEP_BATCH = 100;
    private static final long LEDGER_RETENTION_INITIAL_DELAY_SECONDS = 60;
    private static final long LEDGER_RETENTION_INTERVAL_SECONDS = 300;
    // Bounds one run; a remaining backlog continues on the next run.
    private static final int LEDGER_RETENTION_MAX_BATCHES = 1000;
    // Small epsilon for inverse-load weighting (1 / (load + epsilon)) when comparing loaded cells.
    private static final double INVERSE_LOAD_EPSILON = 1e-6;
    // Floating-point tolerance when detecting candidates tied at the same effective load.
    private static final double LOAD_TIE_EPSILON = 1e-9;
    // Bounded exploration share for healthy candidates with unknown load when reporting cells are busy.
    private static final double UNKNOWN_LOAD_EXPLORATION_PROBABILITY = 0.10;
    private static final String ADMISSION_ATTRIBUTE = TransactionAwarenessService.class.getName() + ".admission";
    private static final String RESPONSE_RECEIVED_ATTRIBUTE = TransactionAwarenessService.class.getName() + ".responseReceived";
    private static final String CAPACITY_ATTRIBUTE = TransactionAwarenessService.class.getName() + ".capacity";
    private static final String AFFINITY_DISPATCH_ATTRIBUTE = TransactionAwarenessService.class.getName() + ".affinityDispatch";
    private static final ObjectMapper JSON = new ObjectMapper(JsonFactory.builder().enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION).build())
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private final TransactionAwarenessConfiguration config;
    private final TransactionStore store;
    private final TransactionLifecycleStats lifecycleStats;
    private final TransactionIdentity identity;
    private final GatewayBackendManager backendManager;
    private final HttpClient httpClient;
    private final List<String> statementPaths;
    private final RoutingGroupSelector routingGroupSelector;
    private final TransactionRequestCapacity capacity;
    private final PoolStore pools;
    private final PoolLifecycleConfiguration poolConfig;
    private final boolean loadAwarePooledRouting;
    @Nullable
    private final PooledRoutingAffinity affinity;
    private final RecentDispatches recentDispatches;
    private final PendingSelections pendingSelections = new PendingSelections();
    // Null uses ThreadLocalRandom. Tests set a seeded Random.
    private volatile Random random;
    private volatile LongSupplier nanoTime = System::nanoTime;
    private final ScheduledExecutorService maintenance;
    private final ScheduledExecutorService retention;
    @Nullable
    private final ScheduledExecutorService affinityMetrics;
    private final RetentionScan queryRetention = new RetentionScan();
    private final RetentionScan rejectionRetention = new RetentionScan();
    private RoutingManager routingManager;

    /**
     * Cached cluster health is advisory only, so it is injected separately and a missing routing
     * manager simply means no ordering hint. Authoritative admission never depends on it.
     */
    @Inject
    public void setRoutingManager(RoutingManager routingManager)
    {
        this.routingManager = routingManager;
    }

    @Inject
    public TransactionAwarenessService(HaGatewayConfiguration configuration, Jdbi jdbi, GatewayBackendManager backendManager, @ForMonitor HttpClient httpClient, RoutingGroupSelector routingGroupSelector, TransactionLifecycleStats lifecycleStats)
    {
        this.lifecycleStats = requireNonNull(lifecycleStats, "lifecycleStats is null");
        config = configuration.getTransactionAwareness();
        config.validate(configuration.getDataStore(), configuration.getRouting());
        store = new TransactionStore(jdbi);
        pools = new PoolStore(jdbi);
        poolConfig = config.getPool();
        RoutingConfiguration routing = configuration.getRouting();
        loadAwarePooledRouting = routing.isLoadAwarePooledRoutingEnabled();
        Duration taskDelay = configuration.getMonitor() != null && configuration.getMonitor().getTaskDelay() != null
                ? configuration.getMonitor().getTaskDelay()
                : new Duration(5, SECONDS);
        long decayTauNanos = Math.max(SECONDS.toNanos(1), Math.min(taskDelay.roundTo(NANOSECONDS), SECONDS.toNanos(15)));
        recentDispatches = new RecentDispatches(decayTauNanos);
        affinity = routing.isOrgAffinityPooledRoutingEnabled() ? new PooledRoutingAffinity(routing, 2 * taskDelay.roundTo(NANOSECONDS)) : null;
        identity = config.isEnabled() ? new TransactionIdentity(config.getIdentityKey()) : null;
        this.backendManager = backendManager;
        this.httpClient = httpClient;
        statementPaths = configuration.getStatementPaths();
        this.routingGroupSelector = routingGroupSelector;
        capacity = config.isEnabled() ? new TransactionRequestCapacity(config, configuration.getRouting().getAsyncTimeout()) : null;
        maintenance = config.isEnabled() ? startSupersededSweep() : null;
        retention = config.isEnabled() && config.getLedgerRetentionDays() > 0 ? startLedgerRetention() : null;
        affinityMetrics = affinity == null ? null : startAffinityMetrics(taskDelay);
    }

    @Override
    public void observe(List<ClusterStats> stats)
    {
        if (affinity != null) {
            lifecycleStats.affinityObservation(affinity.observe(stats, nanoTime.getAsLong()));
        }
    }

    @SuppressWarnings("FutureReturnValueIgnored") // This executor owns the periodic task and cancels it on shutdown.
    private ScheduledExecutorService startAffinityMetrics(Duration taskDelay)
    {
        ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor(daemonThreadsNamed("transaction-affinity-metrics-%s"));
        executor.scheduleWithFixedDelay(this::refreshAffinityMetrics, 0, Math.max(1, taskDelay.toMillis()), MILLISECONDS);
        return executor;
    }

    void refreshAffinityMetrics()
    {
        lifecycleStats.publishTenantSpillovers();
        try {
            lifecycleStats.updateAffinityActiveClusters(withDeadline(
                    System.nanoTime() + SECONDS.toNanos(1),
                    false,
                    () -> store.activeAffinityClusters(TransactionLifecycleStats.MAX_AFFINITY_TENANTS)));
        }
        catch (RuntimeException e) {
            lifecycleStats.affinityLocalityReadFailed(e);
        }
    }

    // A separate thread, so a long retention run never delays the superseded sweep that releases drain blockers.
    private ScheduledExecutorService startLedgerRetention()
    {
        ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor(daemonThreadsNamed("transaction-ledger-retention-%s"));
        executor.scheduleWithFixedDelay(this::purgeSettledLedger, LEDGER_RETENTION_INITIAL_DELAY_SECONDS, LEDGER_RETENTION_INTERVAL_SECONDS, SECONDS);
        return executor;
    }

    /**
     * Deletes settled ledger history in small batches, one short transaction each, pausing between
     * batches so retention never competes with request admission for long. Every replica runs it;
     * batches skip rows another replica holds, so concurrent runs share the backlog.
     */
    void purgeSettledLedger()
    {
        int days = config.getLedgerRetentionDays();
        if (days <= 0) {
            return;
        }
        // Each phase has its own budget and failure handling, so a large query backlog or a failing phase never starves the other.
        queryRetention.run(days, store::purgeSettledQueries);
        rejectionRetention.run(days, store::purgeRejectedAdmissions);
    }

    private interface RetentionPhase
    {
        TransactionStore.RetentionBatch purge(int days, int limit, TransactionStore.RetentionCursor after);
    }

    /**
     * One retention phase. Its cursor survives runs and wraps to the start only at the end of the
     * expired range, so rows that must be kept cost one pass per cycle and never starve rows behind
     * them. A failed batch halves the next batch, down to one row, so a window that cannot finish
     * within the statement timeout still makes progress.
     */
    private final class RetentionScan
    {
        private TransactionStore.RetentionCursor cursor = TransactionStore.RetentionCursor.START;
        private int failures;

        void run(int days, RetentionPhase phase)
        {
            int configured = config.getLedgerRetentionBatchSize();
            // scheduleWithFixedDelay stops future runs once a task throws.
            try {
                for (int batches = 0; batches < LEDGER_RETENTION_MAX_BATCHES && !Thread.currentThread().isInterrupted(); batches++) {
                    int limit = Math.max(1, configured >> Math.min(failures, 30));
                    TransactionStore.RetentionBatch batch = phase.purge(days, limit, cursor);
                    failures = 0;
                    lifecycleStats.ledgerRetention(batch.queries(), batch.admissions(), batch.capabilities(), batch.bindings());
                    // The cursor moves past every scanned row, deleted or not, so a short window is the end of the expired range.
                    if (batch.scanned() < limit) {
                        cursor = TransactionStore.RetentionCursor.START;
                        return;
                    }
                    cursor = batch.cursor();
                    if (config.getLedgerRetentionBatchPauseMillis() > 0) {
                        MILLISECONDS.sleep(config.getLedgerRetentionBatchPauseMillis());
                    }
                }
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            catch (RuntimeException failure) {
                failures++;
                lifecycleStats.ledgerRetentionFailed(failure);
            }
        }
    }

    private ScheduledExecutorService startSupersededSweep()
    {
        ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor(daemonThreadsNamed("transaction-superseded-sweep-%s"));
        executor.scheduleWithFixedDelay(this::settleSupersededAdmissions, SUPERSEDED_SWEEP_INITIAL_DELAY_SECONDS, SUPERSEDED_SWEEP_INTERVAL_SECONDS, SECONDS);
        return executor;
    }

    /**
     * Settles uncertain admissions whose query result a sibling admission already delivered. An
     * uncertainty recorded before that terminal result has no later request to settle it, so this
     * periodic sweep is the only path that releases it. Unproven uncertainty is never settled.
     */
    void settleSupersededAdmissions()
    {
        // scheduleWithFixedDelay stops future runs once a task throws.
        boolean failed = false;
        try {
            TransactionStore.SupersededSweep sweep;
            do {
                sweep = store.settleSupersededAdmissions(SUPERSEDED_SWEEP_BATCH);
                if (sweep == null) {
                    break;
                }
                sweep.settled().forEach(admission -> lifecycleStats.superseded(admission, true));
                if (sweep.failure().isPresent()) {
                    failed = true;
                    log.warn(sweep.failure().get(), "Superseded admission sweep could not settle some admissions; will retry on next run");
                }
            }
                // Continue only after a fully settled batch: failed candidates stay selectable, so looping on them would never end.
            while (sweep.settled().size() == SUPERSEDED_SWEEP_BATCH);
        }
        catch (RuntimeException failure) {
            failed = true;
            log.warn(failure, "Superseded admission sweep failed; will retry on next run");
        }
        if (failed) {
            lifecycleStats.supersededSweepFailed();
        }
    }

    public boolean isEnabled()
    {
        return config.isEnabled();
    }

    public RoutingTargetResponse resolve(HttpServletRequest request)
    {
        return resolve(request, Optional.empty());
    }

    public RoutingTargetResponse resolve(HttpServletRequest request, Optional<String> pinnedBackend)
    {
        if (!isEnabled()) {
            throw error(404, "Pooled routing is disabled");
        }
        String path = request.getRequestURI();
        if (!canonicalPath(path)) {
            throw error(400, "Proxy requests require a canonical path");
        }
        boolean submission = request.getMethod().equals("POST") && statementPaths.contains(path);
        boolean continuation = !request.getMethod().equals("POST") && (statementPaths.stream().anyMatch(statement -> path.startsWith(statement + "/")) || path.startsWith("/v1/query/"));
        if (request.getMethod().equals("POST") && !submission) {
            throw error(400, "Query submission requires an exact configured statement path");
        }
        if (request.getMethod().equals("PUT") || (continuation && !List.of("GET", "HEAD", "DELETE").contains(request.getMethod()))) {
            throw error(405, "This proxy method is not supported");
        }
        RoutingSelectorResponse selection = routingGroupSelector.findRoutingDestination(request);
        String group = selection.routingGroup();
        if (group == null || group.isBlank() || !selection.externalHeaders().isEmpty()) {
            throw error(421, "The request hostname does not identify a pool");
        }
        if (!submission && !continuation) {
            return resolveAuxiliary(request, group, pinnedBackend);
        }
        TransactionRequestCapacity.Lease lease = submission ? capacity.acquireSubmission() : capacity.acquireContinuation();
        request.setAttribute(CAPACITY_ATTRIBUTE, lease);
        try {
            return guarded(() -> withDeadline(lease.deadlineNanos(), true, () -> {
                lease.remaining();
                Optional<String> transaction = TransactionIdentity.transactionId(request);
                Admission admission;
                if (submission) {
                    String owner = identity.owner(request, affinity != null || transaction.isPresent());
                    if (transaction.isPresent()) {
                        admission = store.admitTransaction(transaction.orElseThrow(), owner, tenantGate(request));
                    }
                    else {
                        admission = admitPooled(group, owner, lease, request);
                    }
                }
                else {
                    if (path.startsWith("/v1/query/") && TransactionIdentity.singleHeader(request, "Authorization").isEmpty()) {
                        throw error(401, "Query metadata and query-ID cancellation require owner credentials");
                    }
                    String queryId = extractQueryIdIfPresent(path, null, statementPaths)
                            .orElseThrow(() -> error(400, "Invalid query continuation path"));
                    QueryBinding query = store.getQuery(queryId).orElseThrow(() -> error(404, "Unknown query identifier"));
                    requirePool(query.backend(), group);
                    identity.validateContinuation(request, query.ownerHash());
                    Optional<String> capability = path.startsWith("/v1/query/") ? Optional.empty() : Optional.of(capabilityHash(path));
                    admission = store.admitQuery(queryId, Optional.of(query.ownerHash()), transaction, capability);
                }
                request.setAttribute(ADMISSION_ATTRIBUTE, admission);
                requirePool(admission.backend(), group);
                lease.remaining();
                verifyProcess(admission.backend(), lease.remaining());
                lease.remaining();
                HttpServletRequest forwardedRequest = inlineResults(withoutClientForwardedHeaders(request));
                forwardedRequest.setAttribute(ADMISSION_ATTRIBUTE, admission);
                return destination(admission.backend(), forwardedRequest);
            }));
        }
        catch (RuntimeException failure) {
            try {
                requestRejectedBeforeDispatch(request);
            }
            catch (RuntimeException cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            }
            throw failure;
        }
    }

    private RoutingTargetResponse resolveAuxiliary(HttpServletRequest request, String group, Optional<String> pinnedBackend)
    {
        return guarded(() -> {
            PoolStore.PoolRouting pooled = pools.routing(group);
            if (!pooled.pooled()) {
                throw classifiedRoutingError(503, "ROUTING_STATE_NOT_ACTIVE", "The hostname's pool is not active");
            }
            // A request pinned to a backend continues that backend's own work, a lead included. Any other
            // auxiliary request follows the same lane as new statements.
            boolean canary = pinnedBackend.isEmpty() && isCanaryRequest(pooled, request);
            List<PoolStore.Candidate> candidates = candidates(group, pinnedBackend.isPresent() ? pooled : laneOf(pooled, canary));
            if (pinnedBackend.isPresent()) {
                candidates.removeIf(candidate -> !sameAuthority(candidate.url(), pinnedBackend.orElseThrow()));
            }
            for (PoolStore.Candidate candidate : candidates) {
                BackendRef backend = store.getBackend(candidate.backendName()).orElseThrow(() -> error(503, "Unknown pool member"));
                requirePool(backend, group);
                if (!backend.incarnation().equals(candidate.incarnation()) || !backend.url().equals(candidate.url()) ||
                        (pinnedBackend.isPresent() && !sameAuthority(backend.url(), pinnedBackend.orElseThrow()))) {
                    throw error(409, "The original coordinator process is no longer available");
                }
                verifyProcess(backend, new Duration(config.getProcessInfoTimeoutMillis(), MILLISECONDS));
                return destination(backend, withoutClientForwardedHeaders(request));
            }
            if (canary) {
                throw canaryNotServing();
            }
            throw classifiedRoutingError(503, "ROUTING_STATE_NOT_ACTIVE", "No pool member is currently eligible");
        });
    }

    public boolean isPooledBackendAvailable(HttpServletRequest request, String backendUrl)
    {
        return guarded(() -> {
            String group = routingGroupSelector.findRoutingDestination(request).routingGroup();
            PoolStore.PoolRouting pooled = pools.routing(group);
            return pooled.pooled() && candidates(group, pooled).stream()
                    .anyMatch(candidate -> sameAuthority(candidate.url(), backendUrl) && cachedHealth(candidate.backendName()));
        });
    }

    private static boolean sameAuthority(String left, String right)
    {
        URI first = URI.create(left);
        URI second = URI.create(right);
        return first.getScheme().equalsIgnoreCase(second.getScheme()) && first.getAuthority().equalsIgnoreCase(second.getAuthority());
    }

    private static void requirePool(BackendRef backend, String group)
    {
        if (!group.equals(backend.poolId()) || !group.equals(backend.routingGroup())) {
            throw error(403, "The request hostname does not own this query or transaction");
        }
    }

    private static RoutingTargetResponse destination(BackendRef backend, HttpServletRequest request)
    {
        return new RoutingTargetResponse(new RoutingDestination(backend.routingGroup(), backend.url(), buildUriWithNewCluster(backend.url(), request), backend.externalUrl()), request);
    }

    /**
     * Whether the request names a canary host while the pool has a canary build. Only the Host header
     * counts: forwarded headers never do.
     */
    private boolean isCanaryRequest(PoolStore.PoolRouting pooled, HttpServletRequest request)
    {
        return !pooled.canaryRevision().isEmpty() && TenantPrincipals.isSingleLabelUnder(request, poolConfig.getCanaryHostDomains());
    }

    /**
     * The members a request may use: the canary build for a canary request, otherwise the main pool.
     */
    private static PoolStore.PoolRouting laneOf(PoolStore.PoolRouting pooled, boolean canary)
    {
        return canary ? pooled.onRevision(pooled.canaryRevision()) : pooled.withoutLeads();
    }

    private static WebApplicationException canaryNotServing()
    {
        return classifiedRoutingError(503, "REVISION_NOT_SERVING", "No member runs the pool's canary build yet; the request was not dispatched");
    }

    private List<PoolStore.Candidate> registeredCandidates(String group, PoolStore.PoolRouting pooled)
    {
        Set<String> registrations = backendManager.getAllBackends().stream()
                .filter(backend -> group.equals(backend.getRoutingGroup()))
                .map(ProxyBackendConfiguration::getName)
                .collect(java.util.stream.Collectors.toSet());
        return pooled.candidates().stream()
                .filter(candidate -> registrations.contains(candidate.backendName()))
                .toList();
    }

    private List<PoolStore.Candidate> candidates(String group, PoolStore.PoolRouting pooled)
    {
        return orderByLoadOrHealth(registeredCandidates(group, pooled));
    }

    private List<PoolStore.Candidate> orderByLoadOrHealth(List<PoolStore.Candidate> registered)
    {
        List<PoolStore.Candidate> eligible = new ArrayList<>(registered.stream()
                .filter(PoolStore.Candidate::active)
                .toList());
        Random rand = random();
        Collections.shuffle(eligible, rand);
        if (!loadAwarePooledRouting) {
            eligible.sort(Comparator.comparing(candidate -> cachedHealth(candidate.backendName()) ? 0 : 1));
            return eligible;
        }
        // Advisory only. Partition into healthy and unhealthy tiers (preserving the shuffled order
        // within each tier) and read stats once per candidate at a single timestamp so concurrent stats
        // updates or time progression cannot make ordering inconsistent.
        List<PoolStore.Candidate> healthy = new ArrayList<>();
        List<PoolStore.Candidate> unhealthy = new ArrayList<>();
        for (PoolStore.Candidate candidate : eligible) {
            if (cachedHealth(candidate.backendName())) {
                healthy.add(candidate);
            }
            else {
                unhealthy.add(candidate);
            }
        }
        long nowNanos = nanoTime.getAsLong();
        boolean healthyIsBestTier = !healthy.isEmpty();
        List<PoolStore.Candidate> ordered = new ArrayList<>(eligible.size());
        if (!healthy.isEmpty()) {
            ordered.addAll(orderTier(healthy, true, nowNanos, rand));
        }
        if (!unhealthy.isEmpty()) {
            ordered.addAll(orderTier(unhealthy, !healthyIsBestTier, nowNanos, rand));
        }
        return ordered;
    }

    private record ScoredCandidate(PoolStore.Candidate candidate, double effectiveLoad, boolean zeroWorkers) {}

    private List<PoolStore.Candidate> orderTier(List<PoolStore.Candidate> tier, boolean bestTier, long nowNanos, Random rand)
    {
        if (tier.size() <= 1) {
            return tier;
        }
        List<Optional<ClusterStats>> tierStats = new ArrayList<>(tier.size());
        for (PoolStore.Candidate candidate : tier) {
            tierStats.add(cachedStats(candidate.backendName()));
        }
        // Normalize by worker count only when every reporting candidate in this health tier has a
        // positive worker count; otherwise compare the whole tier in consistent raw load units.
        boolean normalize = BackendLoad.canNormalizeTier(tierStats);
        List<ScoredCandidate> scored = new ArrayList<>(tier.size());
        for (int index = 0; index < tier.size(); index++) {
            PoolStore.Candidate candidate = tier.get(index);
            Optional<ClusterStats> stats = tierStats.get(index);
            boolean zeroWorkers = BackendLoad.hasExplicitZeroWorkers(stats);
            double load = effectiveLoad(candidate.backendName(), stats, normalize, nowNanos);
            scored.add(new ScoredCandidate(candidate, load, zeroWorkers));
        }
        scored.sort(Comparator.comparingDouble(ScoredCandidate::effectiveLoad)
                .thenComparingInt(item -> item.zeroWorkers() ? 1 : 0));

        if (bestTier) {
            selectPrimaryCandidate(scored, rand);
        }
        List<PoolStore.Candidate> result = new ArrayList<>(scored.size());
        for (ScoredCandidate item : scored) {
            result.add(item.candidate());
        }
        return result;
    }

    private static void selectPrimaryCandidate(List<ScoredCandidate> scored, Random rand)
    {
        int finiteCount = 0;
        while (finiteCount < scored.size() && Double.isFinite(scored.get(finiteCount).effectiveLoad())) {
            finiteCount++;
        }
        if (finiteCount == 0) {
            // Every candidate has unknown load or zero workers; explorable unknown-load candidates
            // already precede zero-worker candidates in shuffled order.
            return;
        }

        double firstLoad = scored.get(0).effectiveLoad();
        int tiedMinEnd = 1;
        while (tiedMinEnd < finiteCount && Math.abs(scored.get(tiedMinEnd).effectiveLoad() - firstLoad) <= LOAD_TIE_EPSILON) {
            tiedMinEnd++;
        }

        // Confirmed-idle cells (effectiveLoad == 0) are always selected first (0% miss rate),
        // breaking ties uniformly at random when multiple cells are idle.
        if (firstLoad <= 0.0) {
            if (tiedMinEnd > 1) {
                promote(scored, rand.nextInt(tiedMinEnd));
            }
            return;
        }

        // When all reporting cells are loaded, reserve bounded exploration for healthy candidates
        // with unknown load (excluding cells that explicitly reported 0 workers) so partial scrape
        // dropout cannot permanently sideline a healthy cell.
        List<Integer> explorableUnknown = new ArrayList<>();
        for (int index = finiteCount; index < scored.size(); index++) {
            if (!scored.get(index).zeroWorkers()) {
                explorableUnknown.add(index);
            }
        }
        if (!explorableUnknown.isEmpty() && rand.nextDouble() < UNKNOWN_LOAD_EXPLORATION_PROBABILITY) {
            promote(scored, explorableUnknown.get(rand.nextInt(explorableUnknown.size())));
            return;
        }

        // Multiple candidates tied at the minimum loaded score: pick uniformly at random.
        if (tiedMinEnd > 1) {
            promote(scored, rand.nextInt(tiedMinEnd));
            return;
        }

        // When 0 < load1 < load2 across the top two reporting candidates, pick between them with
        // inverse-load weights so multiple replicas sharing the same cached snapshot spread traffic
        // proportionally instead of herding onto one cell for the entire refresh interval.
        if (finiteCount >= 2) {
            double secondLoad = scored.get(1).effectiveLoad();
            int secondTiedEnd = 2;
            while (secondTiedEnd < finiteCount && Math.abs(scored.get(secondTiedEnd).effectiveLoad() - secondLoad) <= LOAD_TIE_EPSILON) {
                secondTiedEnd++;
            }
            int secondIndex = secondTiedEnd > 2 ? 1 + rand.nextInt(secondTiedEnd - 1) : 1;
            double weight1 = 1.0 / (firstLoad + INVERSE_LOAD_EPSILON);
            double weight2 = 1.0 / (secondLoad + INVERSE_LOAD_EPSILON);
            if (rand.nextDouble() * (weight1 + weight2) >= weight1) {
                promote(scored, secondIndex);
            }
        }
    }

    private static void promote(List<ScoredCandidate> scored, int index)
    {
        if (index > 0) {
            ScoredCandidate chosen = scored.remove(index);
            scored.add(0, chosen);
        }
    }

    // The coordinator authenticates this credential. The ledger enforces the deny-only tenant gate.
    @Nullable
    private TransactionStore.TenantGate tenantGate(HttpServletRequest request)
    {
        return poolConfig.isEnabled() && poolConfig.hasVerifiedTenantIdentity()
                ? new TransactionStore.TenantGate(TenantPrincipals.authenticatedPrincipal(
                request,
                poolConfig.getHostQualificationDomains(),
                Set.copyOf(poolConfig.getExcludedHostLabels())).orElse(null))
                : null;
    }

    /**
     * Selects new independent work from the pool's advisory snapshot. Availability rejections may
     * retry before dispatch, bounded by the configured attempt count and original request deadline.
     */
    private Admission admitPooled(String group, String owner, TransactionRequestCapacity.Lease lease, HttpServletRequest request)
    {
        boolean reselected = false;
        while (true) {
            try {
                return admitPooledFromSnapshot(group, owner, lease, request);
            }
            catch (StoreException failure) {
                if (affinity != null && failure.code() == TransactionStore.ErrorCode.TENANT_NOT_ADMITTED) {
                    lifecycleStats.affinityTenantRejected();
                }
                if (failure.code() != TransactionStore.ErrorCode.TENANT_BINDING_CHANGED) {
                    throw failure;
                }
                lifecycleStats.affinityBindingChanged();
                if (reselected) {
                    throw failure;
                }
                reselected = true;
                lease.remaining();
            }
        }
    }

    private Admission admitPooledFromSnapshot(String group, String owner, TransactionRequestCapacity.Lease lease, HttpServletRequest request)
    {
        TransactionStore.TenantGate gate = tenantGate(request);
        String principal = gate == null ? null : gate.principal();
        PoolStore.PoolRouting pooled = affinity == null ? pools.routing(group) : pools.affinityRouting(group, principal);
        if (!pooled.pooled()) {
            throw classifiedRoutingError(503, "ROUTING_STATE_NOT_ACTIVE", "The hostname's pool is not active");
        }

        boolean canary = isCanaryRequest(pooled, request);
        List<PoolStore.Candidate> registered = registeredCandidates(group, laneOf(pooled, canary));
        if (registered.stream().noneMatch(PoolStore.Candidate::active)) {
            if (canary) {
                throw canaryNotServing();
            }
            throw classifiedRoutingError(503, "ROUTING_STATE_NOT_ACTIVE", "No pool member is currently eligible to admit new work");
        }

        String tenant = null;
        if (affinity != null) {
            tenant = pooled.tenant();
            if (pooled.ambiguousTenant() || (tenant == null && pooled.tenantAdmissionEnabled())) {
                throw new StoreException(TransactionStore.ErrorCode.TENANT_NOT_ADMITTED, "The request has no admitted tenant");
            }
            gate = new TransactionStore.TenantGate(principal, true, tenant);
        }
        PooledRoutingAffinity.Selection selection = affinity == null || tenant == null
                ? null
                : affinity.select(
                tenant,
                registered,
                candidate -> cachedHealth(candidate.backendName()) && !BackendLoad.hasExplicitZeroWorkers(cachedStats(candidate.backendName())),
                nanoTime.getAsLong());
        List<PoolStore.Candidate> eligible = selection == null ? orderByLoadOrHealth(registered) : selection.candidates();
        StoreException lastRejection = null;
        int attempts = 0;
        for (PoolStore.Candidate candidate : eligible) {
            if (attempts >= poolConfig.getMaxPreDispatchCandidates()) {
                break;
            }
            attempts++;
            lease.remaining();
            if (loadAwarePooledRouting) {
                pendingSelections.increment(candidate.backendName());
            }
            try {
                Admission admission = selection == null
                        ? store.admitPooledMember(group, candidate.backendName(), owner, gate)
                        : store.admitPooledMember(group, candidate.backendName(), owner, gate, candidate.incarnation());
                if (loadAwarePooledRouting) {
                    recentDispatches.record(admission.backend().name(), nanoTime.getAsLong());
                }
                if (selection != null) {
                    boolean memorySpillover = attempts == 1 && selection.memorySpillover();
                    request.setAttribute(AFFINITY_DISPATCH_ATTRIBUTE, new AffinityDispatch(
                            tenant,
                            !candidate.equals(selection.home()) && (!memorySpillover || selection.unavailableHome()),
                            memorySpillover,
                            attempts == 1 && selection.pressuredFallback(),
                            selection.staleNoSpill()));
                }
                return admission;
            }
            catch (StoreException rejection) {
                if (!List.of(TransactionStore.ErrorCode.NOT_ACTIVE, TransactionStore.ErrorCode.NOT_FOUND, TransactionStore.ErrorCode.CONFLICT).contains(rejection.code())) {
                    throw rejection;
                }
                lastRejection = rejection;
            }
            finally {
                if (loadAwarePooledRouting) {
                    pendingSelections.decrement(candidate.backendName());
                }
            }
        }
        if (lastRejection != null) {
            throw classifiedRoutingError(503, "ROUTING_STATE_NOT_ACTIVE", "No pool member could admit new work within the request budget");
        }
        throw classifiedRoutingError(503, "ROUTING_STATE_NOT_ACTIVE", "No pool member is currently eligible to admit new work");
    }

    // Affinity prefers cached-healthy members and can still try ACTIVE members when all are unavailable.
    private boolean cachedHealth(String backendName)
    {
        return routingManager != null && routingManager.getBackEndHealth(backendName)
                .filter(status -> status == TrinoStatus.HEALTHY).isPresent();
    }

    @VisibleForTesting
    void setRandom(Random random)
    {
        this.random = requireNonNull(random, "random is null");
    }

    @VisibleForTesting
    void setNanoTime(LongSupplier nanoTime)
    {
        this.nanoTime = requireNonNull(nanoTime, "nanoTime is null");
    }

    private Random random()
    {
        Random seeded = random;
        return seeded != null ? seeded : ThreadLocalRandom.current();
    }

    /**
     * Advisory: unknown statistics, explicit zero workers, or a failure to read them give the highest load.
     */
    private double effectiveLoad(String backendName, Optional<ClusterStats> stats, boolean normalize, long nowNanos)
    {
        double baseLoad = BackendLoad.rawLoad(stats);
        if (!Double.isFinite(baseLoad)) {
            return Double.POSITIVE_INFINITY;
        }
        double local = recentDispatches.decayedCount(backendName, nowNanos) + pendingSelections.count(backendName);
        double totalRaw = baseLoad + local;
        if (!normalize) {
            return totalRaw;
        }
        int workers = BackendLoad.workerCount(stats).orElseThrow();
        return totalRaw / workers;
    }

    private Optional<ClusterStats> cachedStats(String backendName)
    {
        if (routingManager == null) {
            return Optional.empty();
        }
        try {
            Optional<ClusterStats> stats = routingManager.getClusterStats(backendName);
            return stats == null ? Optional.empty() : stats;
        }
        catch (RuntimeException e) {
            return Optional.empty();
        }
    }

    static final class PendingSelections
    {
        private final ConcurrentHashMap<String, AtomicInteger> counts = new ConcurrentHashMap<>();

        void increment(String backendName)
        {
            counts.compute(backendName, (_, counter) -> {
                if (counter == null) {
                    return new AtomicInteger(1);
                }
                counter.incrementAndGet();
                return counter;
            });
        }

        void decrement(String backendName)
        {
            counts.computeIfPresent(backendName, (_, counter) -> counter.decrementAndGet() <= 0 ? null : counter);
        }

        int count(String backendName)
        {
            AtomicInteger counter = counts.get(backendName);
            return counter == null ? 0 : Math.max(0, counter.get());
        }
    }

    static final class RecentDispatches
    {
        private static final double EPSILON = 1e-3;
        private static final int PRUNE_THRESHOLD = 64;
        private static final long UNSCHEDULED = Long.MIN_VALUE;
        private final long decayTauNanos;
        private final ConcurrentHashMap<String, Entry> entries = new ConcurrentHashMap<>();
        private final AtomicLong nextPruneNanos = new AtomicLong(UNSCHEDULED);

        private record Entry(double count, long updatedNanos) {}

        RecentDispatches(long decayTauNanos)
        {
            this.decayTauNanos = Math.max(1L, decayTauNanos);
        }

        void record(String backendName, long nowNanos)
        {
            entries.compute(backendName, (_, entry) -> new Entry((entry == null ? 0.0 : decay(entry, nowNanos)) + 1.0, nowNanos));
            if (entries.size() > PRUNE_THRESHOLD) {
                maybePrune(nowNanos);
            }
        }

        private void maybePrune(long nowNanos)
        {
            long scheduled = nextPruneNanos.get();
            if (scheduled == UNSCHEDULED) {
                if (nextPruneNanos.compareAndSet(UNSCHEDULED, nextSchedule(nowNanos))) {
                    prune(nowNanos);
                }
                return;
            }
            if (nowNanos - scheduled >= 0 && nextPruneNanos.compareAndSet(scheduled, nextSchedule(nowNanos))) {
                prune(nowNanos);
            }
        }

        private long nextSchedule(long nowNanos)
        {
            long next = nowNanos + decayTauNanos;
            return next == UNSCHEDULED ? next + 1 : next;
        }

        private void prune(long nowNanos)
        {
            entries.entrySet().removeIf(item -> decay(item.getValue(), nowNanos) < EPSILON);
        }

        int size()
        {
            return entries.size();
        }

        double decayedCount(String backendName, long nowNanos)
        {
            Entry entry = entries.get(backendName);
            if (entry == null) {
                return 0.0;
            }
            double decayed = decay(entry, nowNanos);
            if (decayed < EPSILON) {
                entries.remove(backendName, entry);
                return 0.0;
            }
            return decayed;
        }

        private double decay(Entry entry, long nowNanos)
        {
            long elapsed = Math.max(0L, nowNanos - entry.updatedNanos());
            if (elapsed == 0L) {
                return entry.count();
            }
            return entry.count() * Math.exp(-(double) elapsed / decayTauNanos);
        }
    }

    public RequestContext captureRequestContext(HttpServletRequest request)
    {
        if (!(request.getAttribute(CAPACITY_ATTRIBUTE) instanceof TransactionRequestCapacity.Lease lease)) {
            return null;
        }
        Optional<String> username = request.getAttribute(TRINO_REQUEST_USER) instanceof TrinoRequestUser user ? user.getUser() : Optional.empty();
        return new RequestContext(
                admission(request),
                lease,
                request.getMethod(),
                request.getRequestURI(),
                username,
                (AffinityDispatch) request.getAttribute(AFFINITY_DISPATCH_ATTRIBUTE));
    }

    private record AffinityDispatch(String tenant, boolean unavailablePrimary, boolean memorySpillover, boolean pressuredFallback, boolean staleNoSpill) {}

    public void recordDispatch(RequestContext context)
    {
        AffinityDispatch dispatch = context.affinityDispatch;
        if (dispatch != null) {
            context.affinityDispatch = null;
            lifecycleStats.affinityDispatch(dispatch.tenant(), dispatch.unavailablePrimary(), dispatch.memorySpillover(), dispatch.pressuredFallback(), dispatch.staleNoSpill());
        }
    }

    public static final class RequestContext
            implements AutoCloseable
    {
        private final Admission admission;
        private final TransactionRequestCapacity.Lease lease;
        private final String method;
        private final String requestUri;
        private final Optional<String> username;
        @Nullable
        private AffinityDispatch affinityDispatch;
        private volatile boolean responseReceived;

        private RequestContext(Admission admission, TransactionRequestCapacity.Lease lease, String method, String requestUri, Optional<String> username, @Nullable AffinityDispatch affinityDispatch)
        {
            this.admission = admission;
            this.lease = lease;
            this.method = method;
            this.requestUri = requestUri;
            this.username = username;
            this.affinityDispatch = affinityDispatch;
        }

        public Optional<String> username()
        {
            return username;
        }

        public Duration remainingTime()
        {
            return lease.remaining();
        }

        public void beforeDispatch()
        {
            lease.dispatch();
        }

        public boolean wasDispatched()
        {
            return lease.isDispatched();
        }

        public void manageCompletion()
        {
            lease.manageCompletion();
        }

        public boolean isCompletionManaged()
        {
            return lease.isCompletionManaged();
        }

        @Override
        public void close()
        {
            lease.close();
        }
    }

    public Executor completionExecutor()
    {
        return capacity.continuationCompletions();
    }

    public Executor completionExecutor(RequestContext context)
    {
        requireNonNull(context, "context is null");
        return capacity.completions(context.lease);
    }

    public <T> T completionPhase(Supplier<T> action)
    {
        return withDeadline(System.nanoTime() + MILLISECONDS.toNanos(config.getCompletionTimeoutMillis()), false, action);
    }

    public void completeRequest(HttpServletRequest request)
    {
        if (request.getAttribute(CAPACITY_ATTRIBUTE) instanceof TransactionRequestCapacity.Lease lease) {
            lease.close();
        }
    }

    @PreDestroy
    public void shutdown()
    {
        if (affinityMetrics != null) {
            affinityMetrics.shutdownNow();
            try {
                affinityMetrics.awaitTermination(5, SECONDS);
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        if (maintenance != null) {
            maintenance.shutdownNow();
            try {
                maintenance.awaitTermination(5, SECONDS);
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        if (retention != null) {
            retention.shutdownNow();
            try {
                retention.awaitTermination(5, SECONDS);
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        if (capacity != null) {
            capacity.shutdown();
        }
    }

    public ProxyResponse recordResponse(HttpServletRequest request, ProxyResponse response)
    {
        request.setAttribute(RESPONSE_RECEIVED_ATTRIBUTE, true);
        return recordResponse(admission(request), request.getMethod(), request.getRequestURI(), response);
    }

    public ProxyResponse recordResponse(RequestContext context, ProxyResponse response)
    {
        context.responseReceived = true;
        return recordResponse(context.admission, context.method, context.requestUri, response);
    }

    public Optional<Response> recordPooledStatementAuthenticationFailure(RequestContext context, ProxyResponse response)
    {
        if (!poolConfig.isEnabled() || !poolConfig.hasVerifiedTenantIdentity() ||
                context.admission == null || context.admission.backend().poolId() == null ||
                TransactionIdentity.isBearerOwner(context.admission.ownerHash()) ||
                !context.method.equals("POST") || !statementPaths.contains(context.requestUri) || response.statusCode() != 401) {
            return Optional.empty();
        }
        context.responseReceived = true;
        return guarded(() -> {
            if (!isAuthenticationRejection(response)) {
                return Optional.empty();
            }
            store.rejectAdmission(context.admission.id());
            return Optional.of(statementAuthenticationFailure());
        });
    }

    private ProxyResponse recordResponse(Admission admission, String method, String requestUri, ProxyResponse response)
    {
        if (admission == null) {
            return response;
        }
        return guarded(() -> {
            boolean rejectedContinuation = response.statusCode() == 404 && List.of("GET", "HEAD", "DELETE").contains(method);
            boolean completedCancellation = response.statusCode() == 204 && method.equals("DELETE");
            if ((rejectedContinuation || completedCancellation) && admission.queryId() != null &&
                    responseHeader(response, "X-Trino-Started-Transaction-Id").isEmpty() && responseHeader(response, "X-Trino-Clear-Transaction-Id").isEmpty()) {
                boolean forgottenExecutingQuery = rejectedContinuation && method.equals("GET") && isExecutingQueryContinuation(requestUri, admission.queryId());
                if (rejectedContinuation) {
                    lifecycleStats.notFoundContinuation(admission, forgottenExecutingQuery);
                }
                if ((completedCancellation && isWholeQueryCancellation(requestUri, admission.queryId())) || forgottenExecutingQuery) {
                    store.recordResponse(admission.id(), new ResponseObservation(admission.queryId(), null, false, true, config.getTerminalRetentionSeconds()));
                    if (completedCancellation) {
                        lifecycleStats.terminalResult(true);
                    }
                }
                else {
                    store.rejectAdmission(admission.id());
                }
                return response;
            }
            if ((response.statusCode() == 401 || response.statusCode() == 403) && isAuthenticationRejection(response)) {
                store.rejectAdmission(admission.id());
                return response;
            }
            if (response.statusCode() != 200) {
                markUncertain(admission, response.statusCode(), false);
                return response;
            }
            if (method.equals("HEAD")) {
                if (responseHeader(response, "X-Trino-Started-Transaction-Id").isPresent() || responseHeader(response, "X-Trino-Clear-Transaction-Id").isPresent()) {
                    throw error(502, "Backend returned transaction lifecycle headers on a heartbeat");
                }
                store.recordResponse(admission.id(), new ResponseObservation(admission.queryId(), null, false, false, config.getTerminalRetentionSeconds()));
                return response;
            }
            JsonNode body;
            try {
                body = JSON.readTree(response.body());
            }
            catch (IOException e) {
                throw error(502, "Backend returned malformed query results");
            }
            if (requestUri.startsWith("/v1/query/") && method.equals("GET")) {
                if (responseHeader(response, "X-Trino-Started-Transaction-Id").isPresent() || responseHeader(response, "X-Trino-Clear-Transaction-Id").isPresent()) {
                    throw error(502, "Backend returned transaction lifecycle headers on query metadata");
                }
                if (body == null || !body.isObject() || !body.path("queryId").asText().equals(admission.queryId())) {
                    throw error(502, "Backend returned invalid query metadata");
                }
                store.recordResponse(admission.id(), new ResponseObservation(admission.queryId(), null, false, false, config.getTerminalRetentionSeconds()));
                return response;
            }
            if (body == null || !body.isObject() || !body.path("id").isTextual() || !body.path("stats").isObject()) {
                throw error(502, "Backend returned query results without a valid identifier");
            }
            if (body.hasNonNull("data") && !body.path("data").isArray()) {
                throw error(502, "Transaction-aware routing currently requires inline query results");
            }
            String queryId = body.path("id").asText();
            if (!queryId.matches("[0-9]+_[0-9]+_[0-9]+_[a-zA-Z0-9]+") || !queryId.endsWith("_" + admission.backend().coordinatorId())) {
                throw error(502, "Backend query identity does not match its registered process");
            }
            Optional<String> started = responseHeader(response, "X-Trino-Started-Transaction-Id");
            if (started.isPresent()) {
                try {
                    started = Optional.of(canonicalTransactionId(started.orElseThrow()));
                }
                catch (WebApplicationException e) {
                    throw error(502, "Backend returned a malformed transaction identifier");
                }
            }
            boolean clear = responseHeader(response, "X-Trino-Clear-Transaction-Id").isPresent();
            if (clear && started.isPresent()) {
                throw error(502, "Backend returned contradictory transaction lifecycle headers");
            }
            boolean terminal = !body.hasNonNull("nextUri");
            JsonNode state = body.path("stats").path("state");
            if (!state.isTextual() || (terminal && !List.of("FINISHED", "FAILED").contains(state.asText()))) {
                throw error(502, "Backend returned inconsistent query completion state");
            }
            List<String> capabilities = new ArrayList<>();
            for (String field : List.of("nextUri", "partialCancelUri")) {
                if (body.hasNonNull(field)) {
                    capabilities.add(responseCapability(body.path(field), queryId));
                }
            }
            store.recordResponse(admission.id(), new ResponseObservation(queryId, started.orElse(null), clear, terminal, config.getTerminalRetentionSeconds(), capabilities));
            if (terminal) {
                lifecycleStats.terminalResult(false);
            }
            if (started.isPresent() && !store.getTransaction(started.orElseThrow()).orElseThrow().state().equals("OPEN")) {
                throw error(409, "A completed transaction cannot be started again by a replayed response");
            }
            return response;
        });
    }

    private boolean isWholeQueryCancellation(String requestUri, String queryId)
    {
        if (requestUri.equals("/v1/query/" + queryId)) {
            return true;
        }
        for (String path : statementPaths) {
            for (String state : List.of("queued", "executing")) {
                String prefix = path + "/" + state + "/" + queryId + "/";
                if (requestUri.startsWith(prefix)) {
                    String[] capability = requestUri.substring(prefix.length()).split("/", -1);
                    return capability.length == 2 && !capability[0].isEmpty() && capability[1].matches("[0-9]+");
                }
            }
        }
        return false;
    }

    private boolean isExecutingQueryContinuation(String requestUri, String queryId)
    {
        // Admission verifies the stored capability before dispatch. A missing issued executing
        // result ends this query obligation; HEAD and queued requests do not provide this guarantee.
        return statementPaths.stream().anyMatch(path -> requestUri.startsWith(path + "/executing/" + queryId + "/")) &&
                isWholeQueryCancellation(requestUri, queryId);
    }

    public void requestFailed(HttpServletRequest request)
    {
        requestFailed(admission(request), Boolean.TRUE.equals(request.getAttribute(RESPONSE_RECEIVED_ATTRIBUTE)));
    }

    public void requestFailed(RequestContext context)
    {
        requestFailed(context.admission, context.responseReceived);
    }

    /**
     * @param responseReceived true when a backend response reached recording but could not be recorded.
     *         It may carry effects the ledger never saw, so it is never settled as superseded. A response
     *         that failed before recording was never forwarded, so the client saw nothing from it.
     */
    private void requestFailed(Admission admission, boolean responseReceived)
    {
        if (admission != null) {
            try {
                markUncertain(admission, 0, !responseReceived);
            }
            catch (RuntimeException ignored) {
                // The durable admission remains a drain blocker when the database is unavailable.
            }
        }
    }

    private void markUncertain(Admission admission, int status, boolean supersedable)
    {
        boolean superseded;
        try {
            superseded = store.markUncertain(admission.id(), supersedable);
        }
        catch (RuntimeException failure) {
            lifecycleStats.uncertain(admission, status, false);
            throw failure;
        }
        if (superseded) {
            lifecycleStats.superseded(admission, false);
        }
        else {
            lifecycleStats.uncertain(admission, status, true);
        }
    }

    public void requestRejectedBeforeDispatch(HttpServletRequest request)
    {
        try {
            Admission admission = admission(request);
            if (admission != null) {
                completionPhase(() -> guarded(() -> {
                    store.rejectAdmission(admission.id());
                    return null;
                }));
            }
        }
        finally {
            completeRequest(request);
        }
    }

    public void requestRejectedBeforeDispatch(RequestContext context)
    {
        try {
            if (context.admission != null) {
                completionPhase(() -> guarded(() -> {
                    store.rejectAdmission(context.admission.id());
                    return null;
                }));
            }
        }
        finally {
            context.close();
        }
    }

    public void requireAdmin(HttpServletRequest request)
    {
        if (!isEnabled()) {
            throw error(404, "Transaction awareness is disabled");
        }
        String authorization = TransactionIdentity.singleHeader(request, "Authorization").orElse("");
        Optional<String> separateToken = TransactionIdentity.singleHeader(request, "X-Gateway-Transaction-Admin-Token");
        String supplied = separateToken.orElse(authorization);
        String expected = separateToken.isPresent() ? config.getAdminToken() : "Bearer " + config.getAdminToken();
        if (!MessageDigest.isEqual(supplied.getBytes(UTF_8), expected.getBytes(UTF_8))) {
            throw error(403, "Transaction administration requires its configured token");
        }
    }

    public Map<String, Object> transaction(String transactionId)
    {
        return guarded(() -> {
            TransactionStore.TransactionBinding binding = store.getTransaction(canonicalTransactionId(transactionId))
                    .orElseThrow(() -> error(404, "Unknown transaction identifier"));
            return Map.of("transactionId", binding.transactionId(), "state", binding.state(), "backendName", binding.backend().name(), "backendUrl", binding.backend().url(), "incarnation", binding.backend().incarnation());
        });
    }

    private void verifyProcess(BackendRef backend, Duration remaining)
    {
        JsonNode info = processInfo(backend.url(), remaining, poolConfig.isForwardedProtoHttps());
        if (!backend.nodeId().equals(info.path("nodeId").asText()) || !backend.coordinatorId().equals(info.path("coordinatorId").asText())) {
            throw error(409, "The original coordinator process is no longer available");
        }
    }

    /**
     * Observed coordinator process identity of a <em>pooled</em> member. The Gateway verifies this
     * itself; an operator assertion is never accepted as a Gateway probe.
     */
    JsonNode processIdentity(String backendUrl)
    {
        return processInfo(backendUrl, new Duration(config.getProcessInfoTimeoutMillis(), MILLISECONDS), poolConfig.isForwardedProtoHttps());
    }

    private JsonNode processInfo(String backend, Duration remaining, boolean forwardedProtoHttps)
    {
        Duration timeout = new Duration(Math.max(1, Math.min(config.getProcessInfoTimeoutMillis(), remaining.toMillis())), MILLISECONDS);
        io.airlift.http.client.Request.Builder probe = prepareGet().setUri(URI.create(backend + "/v1/info"))
                .setRequestTimeout(timeout).setIdleTimeout(timeout).setFollowRedirects(false);
        if (forwardedProtoHttps) {
            // Only the protocol is asserted. No forwarded host is sent: a management probe must not be
            // able to host-qualify its own principal against an internal Service name, and this probe
            // carries no tenant credential at all.
            probe.addHeader(io.airlift.http.client.HeaderNames.X_FORWARDED_PROTO, "https");
        }
        StringResponse response = httpClient.execute(probe.build(), createStringResponseHandler());
        try {
            JsonNode info = JSON.readTree(response.getBody());
            if (response.getStatusCode() != 200 || info == null || !info.path("coordinator").asBoolean() || info.path("starting").asBoolean(true) || info.path("nodeId").asText().isBlank() || !info.path("coordinatorId").asText().matches("[a-zA-Z0-9]{5}")) {
                throw error(503, "Backend must expose a ready Trino coordinator process identity");
            }
            return info;
        }
        catch (IOException e) {
            throw error(503, "Backend process identity is unavailable");
        }
    }

    private static Optional<String> responseHeader(ProxyResponse response, String name)
    {
        List<String> values = response.headers().get(HeaderName.of(name));
        if (values.size() > 1 || (values.size() == 1 && values.getFirst().isEmpty())) {
            throw error(502, "Backend returned ambiguous transaction lifecycle headers");
        }
        return values.stream().findFirst();
    }

    private static Admission admission(HttpServletRequest request)
    {
        return (Admission) request.getAttribute(ADMISSION_ATTRIBUTE);
    }

    private String responseCapability(JsonNode value, String queryId)
    {
        if (!value.isTextual()) {
            throw error(502, "Backend returned an invalid result capability");
        }
        URI uri;
        try {
            uri = URI.create(value.asText());
        }
        catch (IllegalArgumentException e) {
            throw error(502, "Backend returned an invalid result capability");
        }
        if (uri.getScheme() == null || !List.of("http", "https").contains(uri.getScheme()) || uri.getHost() == null || uri.getRawUserInfo() != null || uri.getRawFragment() != null ||
                !canonicalPath(uri.getRawPath()) || !extractQueryIdIfPresent(uri.getRawPath(), null, statementPaths).equals(Optional.of(queryId))) {
            throw error(502, "Backend result capability does not match its query");
        }
        return capabilityHash(uri.getRawPath());
    }

    private static boolean canonicalPath(String path)
    {
        try {
            return path != null && path.startsWith("/") && !path.contains(";") && !path.contains("%") && !path.contains("\\") && !path.contains("//") && URI.create(path).normalize().getPath().equals(path);
        }
        catch (IllegalArgumentException e) {
            return false;
        }
    }

    static String capabilityHash(String path)
    {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(path.getBytes(UTF_8)));
        }
        catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is unavailable", e);
        }
    }

    /**
     * Hides client-supplied {@code Forwarded} and {@code X-Forwarded-*} headers from the proxied
     * request. The Gateway's own forwarding headers are added later by the proxy, so the coordinator
     * sees exactly one, trusted, externally routed host.
     */
    static HttpServletRequest withoutClientForwardedHeaders(HttpServletRequest request)
    {
        return new HttpServletRequestWrapper(request)
        {
            @Override
            public String getHeader(String name)
            {
                return TenantPrincipals.isForwardedHeader(name) ? null : super.getHeader(name);
            }

            @Override
            public Enumeration<String> getHeaders(String name)
            {
                return TenantPrincipals.isForwardedHeader(name) ? Collections.emptyEnumeration() : super.getHeaders(name);
            }

            @Override
            public Enumeration<String> getHeaderNames()
            {
                return Collections.enumeration(Collections.list(super.getHeaderNames()).stream()
                        .filter(name -> !TenantPrincipals.isForwardedHeader(name))
                        .toList());
            }
        };
    }

    static HttpServletRequest inlineResults(HttpServletRequest request)
    {
        return new HttpServletRequestWrapper(request)
        {
            @Override
            public String getHeader(String name)
            {
                return name.equalsIgnoreCase("X-Trino-Query-Data-Encoding") ? null : super.getHeader(name);
            }

            @Override
            public Enumeration<String> getHeaders(String name)
            {
                return name.equalsIgnoreCase("X-Trino-Query-Data-Encoding") ? Collections.emptyEnumeration() : super.getHeaders(name);
            }

            @Override
            public Enumeration<String> getHeaderNames()
            {
                return Collections.enumeration(Collections.list(super.getHeaderNames()).stream()
                        .filter(name -> !name.equalsIgnoreCase("X-Trino-Query-Data-Encoding"))
                        .toList());
            }
        };
    }

    private static <T> T guarded(Supplier<T> action)
    {
        try {
            return action.get();
        }
        catch (WebApplicationException e) {
            throw e;
        }
        catch (StoreException e) {
            if (e.code() == TransactionStore.ErrorCode.TENANT_NOT_ADMITTED) {
                log.debug("Rejected statement for unadmitted tenant");
                throw tenantNotAdmittedError();
            }
            int status = switch (e.code()) {
                case NOT_FOUND -> 404;
                case OWNER_MISMATCH -> 403;
                case NOT_ACTIVE, TENANT_BINDING_CHANGED -> 503;
                default -> 409;
            };
            throw classifiedRoutingError(status, "ROUTING_STATE_" + e.code(), "Transaction routing state rejected the operation: " + e.code());
        }
        catch (RuntimeException e) {
            throw classifiedRoutingError(503, "ROUTING_STATE_UNAVAILABLE", "Transaction routing state is unavailable; the request was not reassigned");
        }
    }

    private static boolean isAuthenticationRejection(ProxyResponse response)
    {
        return responseHeader(response, "X-Trino-Started-Transaction-Id").isEmpty() &&
                responseHeader(response, "X-Trino-Clear-Transaction-Id").isEmpty() &&
                !response.body().stripLeading().startsWith("{");
    }

    private static WebApplicationException tenantNotAdmittedError()
    {
        return new WebApplicationException(statementAuthenticationFailure());
    }

    private static Response statementAuthenticationFailure()
    {
        return Response.status(401)
                .type("text/plain")
                .header("WWW-Authenticate", "Basic realm=\"Trino\"")
                .entity("Access Denied")
                .build();
    }

    private static WebApplicationException classifiedRoutingError(int status, String code, String message)
    {
        return new WebApplicationException(Response.status(status).type("text/plain")
                .header("X-Trino-Gateway-Error", code).entity(message).build());
    }
}
