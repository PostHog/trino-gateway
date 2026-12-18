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

import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.Set;

import static com.fasterxml.jackson.annotation.JsonProperty.Access.WRITE_ONLY;
import static java.nio.charset.StandardCharsets.UTF_8;

public class TransactionAwarenessConfiguration
{
    public static final int MAX_IN_FLIGHT_REQUESTS = 10000;
    public static final int MAX_IN_FLIGHT_CONTINUATIONS = 40000;
    private static final int DEFAULT_CONTINUATION_MULTIPLIER = 4;

    private boolean enabled;
    private String identityKey;
    private String adminToken;
    private int terminalRetentionSeconds = 120;
    private int maxInFlightRequests = 16;
    private Integer maxInFlightContinuations;
    private int completionThreads = 4;
    private int requestTimeoutMillis = 120000;
    private int processInfoTimeoutMillis = 5000;
    private int completionTimeoutMillis = 10000;
    // How old an unsettled admission of a draining member must be before an idle receipt may settle it.
    // It must exceed any request's lifetime, so such an admission cannot still be in flight.
    private int abandonedAdmissionAgeMillis = 900000;
    private int ledgerRetentionDays = 7;
    private int ledgerRetentionBatchSize = 100;
    private int ledgerRetentionBatchPauseMillis = 500;
    private PoolLifecycleConfiguration pool = new PoolLifecycleConfiguration();

    public PoolLifecycleConfiguration getPool()
    {
        return pool;
    }

    public void setPool(PoolLifecycleConfiguration pool)
    {
        this.pool = pool == null ? new PoolLifecycleConfiguration() : pool;
    }

    /**
     * Concurrency cap for new statement submissions ({@code POST} to configured statement paths).
     * Submissions and continuations use separate permit pools and separate completion executors so
     * submission bursts shed with HTTP 503 without starving in-flight query status polls or
     * cancellations.
     */
    public int getMaxInFlightRequests()
    {
        return maxInFlightRequests;
    }

    public void setMaxInFlightRequests(int maxInFlightRequests)
    {
        this.maxInFlightRequests = maxInFlightRequests;
    }

    /**
     * Optional explicit concurrency cap for query continuation requests ({@code GET}/{@code HEAD}/
     * {@code DELETE}). When {@code null}, defaults to {@code maxInFlightRequests * 4} (capped at
     * {@link #MAX_IN_FLIGHT_CONTINUATIONS}).
     * <p>
     * Because each submission and continuation performs short PostgreSQL ledger admission and
     * completion transactions, size {@link DataStoreConfiguration#getMaximumPoolSize()} alongside
     * {@code maxInFlightRequests}, {@code maxInFlightContinuations}, and {@code completionThreads}
     * (remembering that {@code GatewayDataSource} reserves 1 connection for completions and
     * {@code maximumPoolSize - 1} for admissions).
     */
    public Integer getMaxInFlightContinuations()
    {
        return maxInFlightContinuations;
    }

    public void setMaxInFlightContinuations(Integer maxInFlightContinuations)
    {
        this.maxInFlightContinuations = maxInFlightContinuations;
    }

    /**
     * Effective concurrency cap for query continuation requests ({@code GET}/{@code HEAD}/{@code DELETE}).
     * Defaults to {@code maxInFlightRequests * 4} (capped at {@link #MAX_IN_FLIGHT_CONTINUATIONS}) when
     * unset so in-flight status polls and cancellations are not starved by bursts of new submissions.
     */
    public int effectiveMaxInFlightContinuations()
    {
        if (maxInFlightContinuations != null) {
            return maxInFlightContinuations;
        }
        return (int) Math.min(MAX_IN_FLIGHT_CONTINUATIONS, Math.max(1L, (long) maxInFlightRequests * DEFAULT_CONTINUATION_MULTIPLIER));
    }

    /**
     * Total worker threads allocated across the dedicated submission and continuation completion
     * executors. When {@code >= 2}, threads are split proportionally to {@code maxInFlightRequests}
     * and {@link #effectiveMaxInFlightContinuations()} (at least 1 thread per pool, bounded by each
     * pool's limit). When {@code 1}, each pool still gets 1 dedicated thread so blocked submission
     * completions cannot starve continuation completions.
     */
    public int getCompletionThreads()
    {
        return completionThreads;
    }

    public void setCompletionThreads(int completionThreads)
    {
        this.completionThreads = completionThreads;
    }

    public int getRequestTimeoutMillis()
    {
        return requestTimeoutMillis;
    }

    public int getAbandonedAdmissionAgeMillis()
    {
        return abandonedAdmissionAgeMillis;
    }

    public void setAbandonedAdmissionAgeMillis(int abandonedAdmissionAgeMillis)
    {
        this.abandonedAdmissionAgeMillis = abandonedAdmissionAgeMillis;
    }

    public void setRequestTimeoutMillis(int requestTimeoutMillis)
    {
        this.requestTimeoutMillis = requestTimeoutMillis;
    }

    public int getProcessInfoTimeoutMillis()
    {
        return processInfoTimeoutMillis;
    }

    public void setProcessInfoTimeoutMillis(int processInfoTimeoutMillis)
    {
        this.processInfoTimeoutMillis = processInfoTimeoutMillis;
    }

    public int getCompletionTimeoutMillis()
    {
        return completionTimeoutMillis;
    }

    public void setCompletionTimeoutMillis(int completionTimeoutMillis)
    {
        this.completionTimeoutMillis = completionTimeoutMillis;
    }

    public boolean isEnabled()
    {
        return enabled;
    }

    public void setEnabled(boolean enabled)
    {
        this.enabled = enabled;
    }

    @JsonProperty(access = WRITE_ONLY)
    public String getIdentityKey()
    {
        return identityKey;
    }

    public void setIdentityKey(String identityKey)
    {
        this.identityKey = identityKey;
    }

    @JsonProperty(access = WRITE_ONLY)
    public String getAdminToken()
    {
        return adminToken;
    }

    public void setAdminToken(String adminToken)
    {
        this.adminToken = adminToken;
    }

    /**
     * Days settled ledger history is kept after its terminal retry window or rejection. Zero
     * disables ledger retention; obligations are never deleted, whatever this value is.
     */
    public int getLedgerRetentionDays()
    {
        return ledgerRetentionDays;
    }

    public void setLedgerRetentionDays(int ledgerRetentionDays)
    {
        this.ledgerRetentionDays = ledgerRetentionDays;
    }

    public int getLedgerRetentionBatchSize()
    {
        return ledgerRetentionBatchSize;
    }

    public void setLedgerRetentionBatchSize(int ledgerRetentionBatchSize)
    {
        this.ledgerRetentionBatchSize = ledgerRetentionBatchSize;
    }

    public int getLedgerRetentionBatchPauseMillis()
    {
        return ledgerRetentionBatchPauseMillis;
    }

    public void setLedgerRetentionBatchPauseMillis(int ledgerRetentionBatchPauseMillis)
    {
        this.ledgerRetentionBatchPauseMillis = ledgerRetentionBatchPauseMillis;
    }

    public int getTerminalRetentionSeconds()
    {
        return terminalRetentionSeconds;
    }

    public void setTerminalRetentionSeconds(int terminalRetentionSeconds)
    {
        this.terminalRetentionSeconds = terminalRetentionSeconds;
    }

    /**
     * Validates against the default routing configuration. Callers that own a routing configuration
     * must use {@link #validate(DataStoreConfiguration, RoutingConfiguration)} instead, because the
     * pooled tenant restriction depends on forwarded-header handling.
     */
    public void validate(DataStoreConfiguration dataStore)
    {
        validate(dataStore, new RoutingConfiguration());
    }

    public void validate(DataStoreConfiguration dataStore, RoutingConfiguration routing)
    {
        pool.validate(enabled, routing == null || routing.isForwardedHeadersEnabled());
        pool.validateHostnameSuffixes(routing == null ? Set.of() : routing.getHostnameSuffixToPool().keySet());
        if (routing != null && routing.isOrgAffinityPooledRoutingEnabled()) {
            routing.validateAffinity();
            if (!enabled || !pool.isEnabled() || !pool.hasVerifiedTenantIdentity()) {
                throw new IllegalArgumentException("Pooled affinity requires transaction awareness, pooled member lifecycle and a verified tenant identity source");
            }
        }
        if (!enabled) {
            return;
        }
        if (!pool.isEnabled()) {
            throw new IllegalArgumentException("Gateway requires pooled member lifecycle");
        }
        if (dataStore == null || dataStore.getJdbcUrl() == null || !dataStore.getJdbcUrl().startsWith("jdbc:postgresql:")) {
            throw new IllegalArgumentException("Transaction awareness requires PostgreSQL");
        }
        if (identityKey == null || identityKey.getBytes(UTF_8).length < 32) {
            throw new IllegalArgumentException("Transaction awareness requires a shared identityKey of at least 32 bytes");
        }
        if (adminToken == null || adminToken.getBytes(UTF_8).length < 32 || adminToken.equals(identityKey)) {
            throw new IllegalArgumentException("Transaction awareness requires a separate adminToken of at least 32 bytes");
        }
        if (terminalRetentionSeconds < 1 || terminalRetentionSeconds > 86400) {
            throw new IllegalArgumentException("terminalRetentionSeconds must be between 1 and 86400");
        }
        if (ledgerRetentionDays < 0 || ledgerRetentionDays > 3650 || ledgerRetentionBatchSize < 1 || ledgerRetentionBatchSize > 500
                || ledgerRetentionBatchPauseMillis < 0 || ledgerRetentionBatchPauseMillis > 60000) {
            throw new IllegalArgumentException("Ledger retention needs 0 to 3650 days, a batch size of 1 to 500 and a pause of at most 60000 ms");
        }
        if (maxInFlightRequests < 1 || maxInFlightRequests > MAX_IN_FLIGHT_REQUESTS) {
            throw new IllegalArgumentException("maxInFlightRequests must be between 1 and " + MAX_IN_FLIGHT_REQUESTS);
        }
        if (maxInFlightContinuations != null && (maxInFlightContinuations < 1 || maxInFlightContinuations > MAX_IN_FLIGHT_CONTINUATIONS)) {
            throw new IllegalArgumentException("maxInFlightContinuations must be between 1 and " + MAX_IN_FLIGHT_CONTINUATIONS);
        }
        int totalInFlight = maxInFlightRequests + effectiveMaxInFlightContinuations();
        if (completionThreads < 1 || completionThreads > totalInFlight) {
            throw new IllegalArgumentException("Completion threads must be between 1 and maxInFlightRequests + maxInFlightContinuations");
        }
        if (requestTimeoutMillis < 1 || requestTimeoutMillis > 3600000 || processInfoTimeoutMillis < 1 || processInfoTimeoutMillis > requestTimeoutMillis || completionTimeoutMillis < 1 || completionTimeoutMillis > 60000) {
            throw new IllegalArgumentException("Request, process probe, and completion timeouts must have bounded positive values");
        }
        // Twice a request's whole lifetime, so a request still being forwarded or completed is never
        // old enough. An upper bound keeps a misconfiguration from silently disabling the release.
        if ((long) abandonedAdmissionAgeMillis < 2L * ((long) requestTimeoutMillis + completionTimeoutMillis) || abandonedAdmissionAgeMillis > 86400000) {
            throw new IllegalArgumentException("abandonedAdmissionAgeMillis must be at least twice the request and completion timeouts together, and at most 86400000");
        }
    }
}
