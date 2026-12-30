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

import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.trino.gateway.ha.config.HaGatewayConfiguration;
import io.trino.gateway.ha.config.PoolLifecycleConfiguration;
import io.trino.gateway.ha.config.ProxyBackendConfiguration;
import io.trino.gateway.ha.router.GatewayBackendManager;
import io.trino.gateway.ha.transaction.PoolStore.Guard;
import io.trino.gateway.ha.transaction.PoolStore.PoolException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.core.Response;
import org.jdbi.v3.core.Jdbi;
import tools.jackson.core.JacksonException;
import tools.jackson.core.json.JsonWriteFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.SerializationFeature;
import tools.jackson.databind.json.JsonMapper;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;

import static io.trino.gateway.ha.transaction.PoolStore.trimSlashes;
import static java.util.Objects.requireNonNull;

/// Request-facing half of the pooled member lifecycle protocol: canonical payload hashing for
/// idempotent steps, independent coordinator process verification, and error classification. It
/// reuses the existing transaction administration token; it adds no credential of its own.
@Singleton
public class PoolLifecycleService
{
    private static final ObjectMapper JSON = JsonMapper.builder()
            .disable(SerializationFeature.FAIL_ON_EMPTY_BEANS)
            // Payload hashes are compared with hashes that older gateway builds recorded, which escaped surrogate pairs
            .disable(JsonWriteFeature.COMBINE_UNICODE_SURROGATES_IN_UTF8)
            .build();

    private final PoolLifecycleConfiguration config;
    private final int terminalRetentionSeconds;
    private final int abandonedAdmissionAgeMillis;
    private final PoolStore store;
    private final TransactionAwarenessService transactions;
    private final GatewayBackendManager backendManager;
    private final TransactionLifecycleStats lifecycleStats;

    @Inject
    public PoolLifecycleService(HaGatewayConfiguration configuration, Jdbi jdbi, TransactionAwarenessService transactions, GatewayBackendManager backendManager, TransactionLifecycleStats lifecycleStats)
    {
        this.config = configuration.getTransactionAwareness().getPool();
        this.terminalRetentionSeconds = configuration.getTransactionAwareness().getTerminalRetentionSeconds();
        this.abandonedAdmissionAgeMillis = configuration.getTransactionAwareness().getAbandonedAdmissionAgeMillis();
        this.store = new PoolStore(requireNonNull(jdbi, "jdbi is null"));
        this.transactions = requireNonNull(transactions, "transactions is null");
        this.backendManager = requireNonNull(backendManager, "backendManager is null");
        this.lifecycleStats = requireNonNull(lifecycleStats, "lifecycleStats is null");
    }

    public boolean isEnabled()
    {
        return transactions.isEnabled() && config.isEnabled();
    }

    /// Reuses the existing administration token and the resource's own role check.
    public void requireAdmin(HttpServletRequest request)
    {
        if (!isEnabled()) {
            throw poolError(404, "POOL_DISABLED", "The pooled member lifecycle protocol is disabled");
        }
        transactions.requireAdmin(request);
    }

    public PoolStore.PoolState configurePool(String poolId, JsonNode body)
    {
        return guarded(() -> store.configurePool(
                poolId,
                // Configuring the pool is how a controller declares or takes authority, so its epoch
                // and owner are part of what it is asking for, not merely who is asking.
                guard(body, true),
                new PoolStore.PoolSpec(
                        text(body, "apiMode"),
                        integer(body, "minServing"),
                        body.hasNonNull("desiredMembers") ? integer(body, "desiredMembers") : integer(body, "minServing"),
                        integer(body, "maxSurge"),
                        integer(body, "maxRepair"),
                        optionalText(body, "desiredRevision").orElse(""),
                        body.path("tenantAdmissionEnabled").asBoolean(false),
                        body.hasNonNull("leadSurge") ? integer(body, "leadSurge") : 0,
                        optionalText(body, "canaryRevision").orElse("")),
                config.hasVerifiedTenantIdentity()));
    }

    public PoolStore.PoolState poolState(String poolId)
    {
        return guarded(() -> store.poolState(poolId).orElseThrow(() -> poolError(404, "POOL_NOT_FOUND", "Unknown pool")));
    }

    public List<PoolStore.Member> members(String poolId)
    {
        return guarded(() -> {
            List<PoolStore.Member> members = store.members(poolId);
            members.forEach(member -> lifecycleStats.drain(
                    member.instanceId(),
                    member.incarnation(),
                    member.phase(),
                    member.pendingRequests(),
                    member.openTransactions(),
                    member.activeQueries()));
            return members;
        });
    }

    public PoolStore.Member member(String poolId, String instanceId)
    {
        return guarded(() -> store.member(poolId, instanceId).orElseThrow(() -> poolError(404, "POOL_NOT_FOUND", "Unknown pool member")));
    }

    public PoolStore.Obligations obligations(String poolId, String instanceId)
    {
        return guarded(() -> {
            PoolStore.Obligations obligations = store.obligations(poolId, instanceId).orElseThrow(() -> poolError(404, "POOL_NOT_FOUND", "Unknown pool member"));
            lifecycleStats.drain(obligations.instanceId(),
                    obligations.incarnation(),
                    obligations.phase(),
                    obligations.pendingRequests(),
                    obligations.openTransactions(),
                    obligations.activeQueries());
            return obligations;
        });
    }

    public PoolStore.FailureReceipt failureReceipt(String poolId, String instanceId)
    {
        return guarded(() -> store.failureReceipt(poolId, instanceId)
                .orElseThrow(() -> poolError(404, "POOL_NOT_FOUND", "This member has no failure receipt")));
    }

    /// Registers an unroutable PREPARING member. The endpoint is taken from the existing Gateway
    /// backend registration, so a member can never be registered against an arbitrary endpoint, and
    /// the coordinator process identity is observed by the Gateway rather than asserted by the caller.
    public PoolStore.Member registerMember(String poolId, JsonNode body)
    {
        String backendName = text(body, "backendName");
        ProxyBackendConfiguration backend = registeredBackend(poolId, backendName);
        String url = trimSlashes(backend.getProxyTo());
        optionalText(body, "url").ifPresent(supplied -> {
            if (!trimSlashes(supplied).equals(url)) {
                throw poolError(409, "POOL_IDENTITY_CONFLICT", "The supplied endpoint does not match the registered backend");
            }
        });
        Guard guard = guard(body);
        // A lost response must be resolvable by resending the identical body. Probing first would turn
        // a replay into 503/409 whenever the coordinator has since restarted or gone away, exactly when
        // the operator most needs the recorded outcome.
        Optional<PoolStore.Member> replay = guarded(() -> store.replayedMember(poolId, guard));
        if (replay.isPresent()) {
            return replay.orElseThrow();
        }
        JsonNode info = probeIdentity(url);
        return guarded(() -> store.registerMember(poolId, guard, new PoolStore.MemberRegistration(
                text(body, "instanceId"),
                backendName,
                url,
                backend.getExternalUrl() == null ? url : trimSlashes(backend.getExternalUrl()),
                text(body, "podUid"),
                text(body, "bootId"),
                text(body, "configRevision"),
                optionalText(body, "repairFor").orElse(null),
                info.path("nodeId").asText(),
                info.path("coordinatorId").asText(),
                optionalBoolean(body, "lead"))));
    }

    /// Certified activation. The receipt describes checks the operator performed against the candidate;
    /// the Gateway records them verbatim and additionally verifies the live process identity itself.
    public PoolStore.Member admitMember(String poolId, String instanceId, JsonNode body)
    {
        PoolStore.Member existing = member(poolId, instanceId);
        JsonNode receipt = body.path("receipt");
        if (!receipt.isObject()) {
            throw poolError(400, "POOL_VALIDATION", "The validation receipt is required");
        }
        Guard guard = guard(body);
        Optional<PoolStore.Member> replay = guarded(() -> store.replayedMember(poolId, guard));
        if (replay.isPresent()) {
            return replay.orElseThrow();
        }
        JsonNode info = probeIdentity(existing.url());
        List<String> checks = new ArrayList<>();
        receipt.path("checks").forEach(value -> checks.add(value.asText()));
        return guarded(() -> store.admitMember(
                poolId,
                instanceId,
                guard,
                generation(body),
                new PoolStore.ValidationReceipt(
                        text(receipt, "certificateHash"),
                        text(receipt, "configRevision"),
                        text(receipt, "authRevision"),
                        text(receipt, "podUid"),
                        text(receipt, "bootId"),
                        text(receipt, "nodeId"),
                        text(receipt, "coordinatorId"),
                        integer(receipt, "readyWorkers"),
                        List.copyOf(checks)),
                info.path("nodeId").asText(),
                info.path("coordinatorId").asText(),
                config.getCertificateFreshnessSeconds()));
    }

    public PoolStore.Member drainMember(String poolId, String instanceId, JsonNode body)
    {
        return guarded(() -> store.drainMember(poolId, instanceId, guard(body), generation(body)));
    }

    public List<PoolStore.DrainCandidate> drainCandidates(String poolId, String instanceId, String after)
    {
        return guarded(() -> store.drainCandidates(poolId, instanceId, after == null ? "" : after));
    }

    public PoolStore.ReconciliationResult reconcileQueries(String poolId, String instanceId, JsonNode body)
    {
        Guard guard = guard(body);
        Optional<PoolStore.ReconciliationResult> replay = guarded(() -> store.replayedReconciliation(poolId, guard));
        if (replay.isPresent()) {
            return replay.orElseThrow();
        }
        JsonNode receipts = body.path("queries");
        if (!receipts.isArray() || receipts.isEmpty() || receipts.size() > 100) {
            throw poolError(400, "POOL_VALIDATION", "One to 100 absence receipts are required");
        }
        List<PoolStore.DrainCandidate> queries = new ArrayList<>();
        receipts.forEach(receipt -> queries.add(new PoolStore.DrainCandidate(text(receipt, "queryId"), longValue(receipt, "admissionCount"))));
        String nodeId = text(body, "nodeId");
        String coordinatorId = text(body, "coordinatorId");
        PoolStore.Member member = member(poolId, instanceId);
        JsonNode identity = probeIdentity(member.url());
        if (!nodeId.equals(identity.path("nodeId").asText()) || !coordinatorId.equals(identity.path("coordinatorId").asText())) {
            throw poolError(409, "POOL_IDENTITY_CONFLICT", "The absence receipt identifies a different coordinator process");
        }
        return guarded(() -> store.reconcileQueries(poolId, instanceId, guard, generation(body), nodeId, coordinatorId, queries, terminalRetentionSeconds));
    }

    public List<UUID> abandonedAdmissionCandidates(String poolId, String instanceId)
    {
        return guarded(() -> store.abandonedAdmissionCandidates(poolId, instanceId, abandonedAdmissionAgeMillis));
    }

    /// Settles a draining member's admissions that can no longer carry work. The controller lists the
    /// candidates, then attests that the coordinator holds no query work; the Gateway verifies the
    /// process identity itself, and the store settles only those candidates, each older than any
    /// request's lifetime.
    public PoolStore.ReconciliationResult reconcileAbandonedAdmissions(String poolId, String instanceId, JsonNode body)
    {
        Guard guard = guard(body);
        Optional<PoolStore.ReconciliationResult> replay = guarded(() -> store.replayedReconciliation(poolId, guard));
        if (replay.isPresent()) {
            return replay.orElseThrow();
        }
        if (!body.path("idle").asBoolean(false)) {
            throw poolError(400, "POOL_VALIDATION", "An idle coordinator receipt is required");
        }
        JsonNode listed = body.path("admissions");
        if (!listed.isArray() || listed.isEmpty() || listed.size() > 100) {
            throw poolError(400, "POOL_VALIDATION", "One to 100 admission candidates are required");
        }
        List<UUID> admissions = new ArrayList<>();
        for (JsonNode admission : listed) {
            try {
                admissions.add(UUID.fromString(admission.asText()));
            }
            catch (IllegalArgumentException e) {
                throw poolError(400, "POOL_VALIDATION", "Invalid admission candidate");
            }
        }
        String nodeId = text(body, "nodeId");
        String coordinatorId = text(body, "coordinatorId");
        PoolStore.Member member = member(poolId, instanceId);
        JsonNode identity = probeIdentity(member.url());
        if (!nodeId.equals(identity.path("nodeId").asText()) || !coordinatorId.equals(identity.path("coordinatorId").asText())) {
            throw poolError(409, "POOL_IDENTITY_CONFLICT", "The idle receipt identifies a different coordinator process");
        }
        return guarded(() -> store.reconcileAbandonedAdmissions(poolId, instanceId, guard, generation(body), nodeId, coordinatorId, admissions, abandonedAdmissionAgeMillis));
    }

    public PoolStore.Member sealMember(String poolId, String instanceId, JsonNode body)
    {
        return guarded(() -> store.sealMember(poolId, instanceId, guard(body), generation(body)));
    }

    public PoolStore.Member suspectMember(String poolId, String instanceId, JsonNode body)
    {
        return guarded(() -> store.suspectMember(poolId, instanceId, guard(body), generation(body), text(body, "reason")));
    }

    public PoolStore.Member lostMember(String poolId, String instanceId, JsonNode body)
    {
        String evidence = text(body, "evidence");
        JsonNode termination = body.path("termination");
        // A Go client marshals a value-typed termination proof as an empty object even for a
        // destructive override, so the proof is parsed only when the evidence actually claims one.
        PoolStore.Termination parsed = evidence.equals("PROCESS_TERMINATED") && termination.isObject()
                ? new PoolStore.Termination(
                text(termination, "podUid"),
                text(termination, "bootId"),
                text(termination, "nodeId"),
                text(termination, "coordinatorId"),
                text(termination, "source"),
                optionalText(termination, "observedAt").orElse(""))
                : null;
        return guarded(() -> store.lostMember(
                poolId,
                instanceId,
                guard(body),
                generation(body),
                evidence,
                parsed,
                body.path("destructiveAuthorization").asBoolean(false),
                optionalText(body, "reason").orElse(null)));
    }

    public PoolStore.Member retireMember(String poolId, String instanceId, JsonNode body)
    {
        return guarded(() -> store.retireMember(poolId, instanceId, guard(body), generation(body)));
    }

    public PoolStore.Member retiredMember(String poolId, String instanceId, JsonNode body)
    {
        return guarded(() -> store.retiredMember(poolId, instanceId, guard(body), generation(body), body.path("resourcesAbsent").asBoolean(false)));
    }

    public PoolStore.Publication openPublication(String poolId, JsonNode body)
    {
        return guarded(() -> store.openPublication(
                poolId,
                guard(body),
                text(body, "publicationId"),
                text(body, "tenant"),
                text(body, "targetRevision"),
                membershipGeneration(body),
                text(body, "payloadHash")));
    }

    public PoolStore.Publication recordPublicationReceipt(String poolId, String publicationId, JsonNode body)
    {
        return guarded(() -> store.recordPublicationReceipt(
                poolId,
                publicationId,
                guard(body),
                text(body, "instanceId"),
                text(body, "podUid"),
                text(body, "bootId"),
                text(body, "appliedRevision"),
                text(body, "authFingerprint")));
    }

    public PoolStore.Publication commitPublication(String poolId, String publicationId, JsonNode body)
    {
        return guarded(() -> store.commitPublication(poolId, publicationId, guard(body), membershipGeneration(body)));
    }

    public PoolStore.Publication abandonPublication(String poolId, String publicationId, JsonNode body)
    {
        return guarded(() -> store.abandonPublication(poolId, publicationId, guard(body)));
    }

    public PoolStore.Publication publication(String poolId, String publicationId)
    {
        return guarded(() -> store.publication(poolId, publicationId).orElseThrow(() -> poolError(404, "POOL_NOT_FOUND", "Unknown publication")));
    }

    public PoolStore.TenantAdmission tenantAdmission(String poolId, String tenant)
    {
        return guarded(() -> store.tenantAdmission(poolId, tenant)
                .orElseGet(() -> new PoolStore.TenantAdmission(
                        PoolStore.PROTOCOL_VERSION, poolId, tenant, "PENDING", null, null, null, 0, null, List.of(), false)));
    }

    /// Publishes the exact principals that belong to a tenant.
    /// <p>
    /// The Gateway cannot derive these: a tenant's logins are produced by the controller's own
    /// projection, one of them carries no separator at all, and the tenant identifier is not a prefix
    /// of any of them. Publishing the set is what lets the restriction key on the same principal the
    /// coordinator authenticates instead of guessing at a naming convention.
    public PoolStore.TenantAdmission publishTenantPrincipals(String poolId, String tenant, JsonNode body)
    {
        JsonNode principals = body == null ? null : body.path("principals");
        if (principals == null || !principals.isArray() || principals.isEmpty()) {
            throw poolError(400, "POOL_VALIDATION", "A non-empty principals array is required");
        }
        List<String> names = new ArrayList<>();
        principals.forEach(principal -> {
            if (!principal.isTextual()) {
                throw poolError(400, "POOL_VALIDATION", "Every principal must be a string");
            }
            names.add(principal.asText());
        });
        return guarded(() -> store.publishTenantPrincipals(
                poolId,
                tenant,
                guard(body),
                text(body, "revision"),
                List.copyOf(names)));
    }

    public PoolStore.TenantAdmission revokeTenant(String poolId, String tenant, JsonNode body)
    {
        return guarded(() -> store.revokeTenant(poolId, tenant, guard(body), text(body, "reason")));
    }

    /// Backend names whose pooled member has irreversibly left service. Empty while the feature is
    /// disabled, and deliberately tolerant of database failures: monitoring must not stop because the
    /// lifecycle state is momentarily unreadable.
    public java.util.Set<String> unmonitoredBackendNames()
    {
        if (!isEnabled()) {
            return java.util.Set.of();
        }
        try {
            return java.util.Set.copyOf(store.unmonitoredBackendNames());
        }
        catch (RuntimeException e) {
            return java.util.Set.of();
        }
    }

    public PoolStore.OperationHistory operationHistory(String poolId, String operationId)
    {
        return guarded(() -> store.operationHistory(poolId, operationId));
    }

    /// Observes the coordinator process identity. A probe failure is an availability answer, never an
    /// excuse to accept the operator's assertion about which process is running.
    private JsonNode probeIdentity(String url)
    {
        try {
            return transactions.processIdentity(url);
        }
        catch (WebApplicationException e) {
            throw e;
        }
        catch (RuntimeException e) {
            throw poolError(503, "POOL_PROBE_UNAVAILABLE", "The coordinator process identity is unavailable");
        }
    }

    private ProxyBackendConfiguration registeredBackend(String poolId, String backendName)
    {
        ProxyBackendConfiguration backend = backendManager.getBackendByName(backendName)
                .orElseThrow(() -> poolError(404, "POOL_NOT_FOUND", "Unknown Gateway backend registration"));
        if (!poolId.equals(backend.getRoutingGroup())) {
            throw poolError(409, "POOL_IDENTITY_CONFLICT", "The backend belongs to another routing group");
        }
        return backend;
    }

    private Guard guard(JsonNode body)
    {
        return guard(body, false);
    }

    /// @param authorityIsTheIntent for a call whose purpose is to hold or take authority, rather than
    ///         to apply an effect under authority it already holds. Such a call keeps the epoch and
    ///         owner inside its intent hash, so a reissue under a <em>different</em> authority is not
    ///         mistaken for a replay of the previous one: returning the earlier result would report an
    ///         epoch that was never acquired. Ordinary effects exclude the envelope, which is what lets
    ///         the next leader resume a step its predecessor already committed.
    private Guard guard(JsonNode body, boolean authorityIsTheIntent)
    {
        if (body == null || !body.isObject()) {
            throw poolError(400, "POOL_VALIDATION", "A JSON object body is required");
        }
        return new Guard(
                text(body, "operationId"),
                text(body, "stepId"),
                longValue(body, "controllerEpoch"),
                authorityIsTheIntent ? canonicalHashWithAuthority(body) : canonicalHash(body),
                optionalText(body, "ownerIdentity").orElse(null));
    }

    private static long generation(JsonNode body)
    {
        return longValue(body, "expectedGeneration");
    }

    private static long membershipGeneration(JsonNode body)
    {
        return longValue(body, "expectedMembershipGeneration");
    }

    private static String text(JsonNode body, String field)
    {
        JsonNode value = body.path(field);
        if (!value.isTextual() || value.asText().isEmpty()) {
            throw poolError(400, "POOL_VALIDATION", "Field '" + field + "' is required");
        }
        return value.asText();
    }

    private static Optional<String> optionalText(JsonNode body, String field)
    {
        JsonNode value = body.path(field);
        return value.isTextual() && !value.asText().isEmpty() ? Optional.of(value.asText()) : Optional.empty();
    }

    private static boolean optionalBoolean(JsonNode body, String field)
    {
        JsonNode value = body.path(field);
        if (value.isMissingNode() || value.isNull()) {
            return false;
        }
        if (!value.isBoolean()) {
            throw poolError(400, "POOL_VALIDATION", "Field '" + field + "' must be a boolean");
        }
        return value.asBoolean();
    }

    private static int integer(JsonNode body, String field)
    {
        JsonNode value = body.path(field);
        if (!value.isIntegralNumber() || !value.canConvertToInt()) {
            throw poolError(400, "POOL_VALIDATION", "Field '" + field + "' must be an integer");
        }
        return value.asInt();
    }

    private static long longValue(JsonNode body, String field)
    {
        JsonNode value = body.path(field);
        if (!value.isIntegralNumber() || !value.canConvertToLong() || value.asLong() < 0) {
            throw poolError(400, "POOL_VALIDATION", "Field '" + field + "' must be a non-negative integer");
        }
        return value.asLong();
    }

    /// Fields that carry which controller is acting, not what it is asking for.
    /// <p>
    /// They are excluded from the intent hash on purpose. A step reissued by the next leader after a
    /// takeover carries a different epoch and owner, and if those were part of the hash the reissued
    /// call could never resolve the outcome its predecessor already committed — the step would conflict
    /// with itself forever and the operation could not be resumed. Excluding them makes the recorded
    /// result readable by whoever holds authority next, while the authority fence still governs every
    /// <em>new</em> effect: the epoch and owner are checked before anything is applied.
    private static final Set<String> AUTHORITY_ENVELOPE = Set.of("controllerEpoch", "ownerIdentity");

    /// SHA-256 over the canonical form of the request body's business intent, so an identical replay
    /// resolves to the recorded result and a changed intent under the same step identity is a conflict.
    static String canonicalHash(JsonNode body)
    {
        return hash(body, true);
    }

    /// The same canonical hash, keeping the authority envelope, for a call that exists to hold or take
    /// authority. Without it, a reissue under a new epoch would resolve the earlier result and report an
    /// authority the caller never acquired.
    static String canonicalHashWithAuthority(JsonNode body)
    {
        return hash(body, false);
    }

    private static String hash(JsonNode body, boolean excludeAuthorityEnvelope)
    {
        try {
            java.util.TreeMap<String, Object> intent = JSON.treeToValue(body, java.util.TreeMap.class);
            if (excludeAuthorityEnvelope) {
                AUTHORITY_ENVELOPE.forEach(intent::remove);
            }
            byte[] canonical = JSON.writer(tools.jackson.databind.SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS)
                    .writeValueAsBytes(intent);
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(canonical));
        }
        catch (JacksonException e) {
            throw poolError(400, "POOL_VALIDATION", "The request body cannot be canonicalized");
        }
        catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is unavailable", e);
        }
    }

    private <T> T guarded(Supplier<T> action)
    {
        try {
            return action.get();
        }
        catch (WebApplicationException e) {
            throw e;
        }
        catch (PoolException e) {
            throw poolError(e.code().status(), e.code().name(), e.getMessage());
        }
        catch (TransactionStore.StoreException e) {
            throw poolError(409, "ROUTING_STATE_" + e.code(), "The routing state rejected the operation: " + e.code());
        }
        catch (RuntimeException e) {
            throw poolError(503, "ROUTING_STATE_UNAVAILABLE", "The Gateway lifecycle state is unavailable; no lifecycle effect was applied");
        }
    }

    static WebApplicationException poolError(int status, String code, String message)
    {
        return new WebApplicationException(Response.status(status).type("text/plain")
                .header("X-Trino-Gateway-Error", code).entity(message).build());
    }
}
