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
import io.trino.gateway.ha.router.BackendLoad;
import io.trino.gateway.ha.transaction.PoolStore.Candidate;
import jakarta.annotation.Nullable;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalDouble;
import java.util.function.LongSupplier;
import java.util.function.Predicate;

import static com.google.common.hash.Hashing.sha256;
import static io.trino.gateway.ha.transaction.PoolStore.trimSlashes;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

final class PooledRoutingAffinity
{
    private final double enter;
    private final double exit;
    private final int consecutiveSamples;
    private final long maxSampleAgeNanos;
    private final long maxScrapeAgeMillis;
    private final LongSupplier epochMillis;
    private volatile Snapshot snapshot = new Snapshot(0, Map.of());

    PooledRoutingAffinity(RoutingConfiguration configuration, long maxSampleAgeNanos)
    {
        this(configuration, maxSampleAgeNanos, System::currentTimeMillis);
    }

    PooledRoutingAffinity(RoutingConfiguration configuration, long maxSampleAgeNanos, LongSupplier epochMillis)
    {
        this.epochMillis = epochMillis;
        enter = configuration.getAffinityMaxMemoryPressure();
        exit = configuration.getAffinityMemoryPressureExit();
        consecutiveSamples = configuration.getAffinityMemoryOverloadConsecutiveSamples();
        this.maxSampleAgeNanos = maxSampleAgeNanos;
        // Allow 90 seconds for the scrape interval and ingestion lag.
        maxScrapeAgeMillis = Math.max(120_000, NANOSECONDS.toMillis(maxSampleAgeNanos) + 90_000);
    }

    // Requests read immutable snapshots. A poll can update health without contributing a new scrape.
    synchronized Observation observe(List<ClusterStats> stats, long now)
    {
        Snapshot previous = snapshot;
        long wallTime = epochMillis.getAsLong();
        Map<String, MemorySample> next = new HashMap<>();
        int missingSamples = 0;
        int latchedMembers = 0;
        for (ClusterStats backend : stats) {
            String url = normalizeUrl(backend.proxyTo());
            MemorySample last = previous.samples().get(backend.clusterId());
            if (last != null && (!Objects.equals(last.url(), url) || !isFresh(previous, now) || !isFresh(last, now, wallTime))) {
                last = null;
            }
            MemorySample sample = advance(backend, url, last, now, wallTime);
            if (backend.trinoStatus() == TrinoStatus.HEALTHY && sample.pressure().isEmpty()) {
                missingSamples++;
            }
            if (sample.overloaded()) {
                latchedMembers++;
            }
            next.put(backend.clusterId(), sample);
        }
        snapshot = new Snapshot(now, Map.copyOf(next));
        return new Observation(missingSamples, latchedMembers);
    }

    private MemorySample advance(ClusterStats backend, @Nullable String url, @Nullable MemorySample last, long now, long wallTime)
    {
        RawMemorySample scrape = backend.externalLoad().flatMap(ExternalLoad::rawMemorySample).orElse(null);
        OptionalDouble pressure = backend.trinoStatus() == TrinoStatus.HEALTHY && (scrape == null || isFresh(scrape, wallTime))
                ? BackendLoad.rawMemoryPressure(backend)
                : OptionalDouble.empty();
        boolean overloaded = last != null && last.overloaded();
        if (pressure.isEmpty()) {
            return new MemorySample(url, pressure, overloaded, 0, last == null ? now : last.observedAt(), last == null ? null : last.scrape());
        }
        if (scrape != null && last != null && last.scrape() != null &&
                (scrape.scrapedAtMillis() <= last.scrape().scrapedAtMillis() || scrape.evaluatedAtMillis() <= last.scrape().evaluatedAtMillis())) {
            return last;
        }

        boolean crossesThreshold = overloaded ? pressure.orElseThrow() < exit : pressure.orElseThrow() > enter;
        int streak = crossesThreshold ? (last == null ? 1 : last.streak() + 1) : 0;
        if (streak >= consecutiveSamples) {
            overloaded = !overloaded;
            streak = 0;
        }
        return new MemorySample(url, pressure, overloaded, streak, now, scrape);
    }

    Selection select(String tenant, List<Candidate> candidates, Predicate<Candidate> available, long now)
    {
        List<ScoredCandidate> healthy = new ArrayList<>();
        List<ScoredCandidate> retryFallbacks = new ArrayList<>();
        ScoredCandidate home = null;
        for (Candidate candidate : candidates) {
            ScoredCandidate scored = new ScoredCandidate(candidate, score(tenant, candidate.instanceId()));
            if (home == null || scored.compareTo(home) < 0) {
                home = scored;
            }
            if (candidate.active()) {
                if (available.test(candidate)) {
                    healthy.add(scored);
                }
                else {
                    retryFallbacks.add(scored);
                }
            }
        }
        List<Candidate> ordered = new ArrayList<>(healthy.stream().sorted().map(ScoredCandidate::candidate).toList());
        retryFallbacks.stream().sorted().map(ScoredCandidate::candidate).forEach(ordered::add);
        Candidate nominalHome = home == null ? null : home.candidate();
        boolean unavailableHome = !ordered.isEmpty() && !ordered.getFirst().equals(nominalHome);
        Snapshot current = snapshot;
        if (healthy.size() < 2) {
            return new Selection(ordered, nominalHome, unavailableHome, false, false, false);
        }
        if (!isFresh(current, now)) {
            return new Selection(ordered, nominalHome, unavailableHome, false, false, true);
        }

        long wallTime = epochMillis.getAsLong();
        MemorySample primary = current.sample(ordered.getFirst());
        if (primary == null || !primary.overloaded()) {
            return new Selection(ordered, nominalHome, unavailableHome, false, false, false);
        }
        if (!isFresh(primary, now, wallTime)) {
            return new Selection(ordered, nominalHome, unavailableHome, false, false, true);
        }
        MemorySample secondary = current.sample(ordered.get(1));
        boolean staleSecondary = secondary != null && !isFresh(secondary, now, wallTime);
        if (secondary == null || staleSecondary || secondary.overloaded() || secondary.pressure().orElse(1) >= exit) {
            return new Selection(ordered, nominalHome, unavailableHome, false, true, staleSecondary);
        }
        ordered.addFirst(ordered.remove(1));
        return new Selection(ordered, nominalHome, unavailableHome, true, false, false);
    }

    private boolean isFresh(Snapshot current, long now)
    {
        return now - current.observedAt() <= maxSampleAgeNanos;
    }

    private boolean isFresh(MemorySample sample, long now, long wallTime)
    {
        return sample.scrape() == null ? now - sample.observedAt() <= maxSampleAgeNanos : isFresh(sample.scrape(), wallTime);
    }

    private boolean isFresh(RawMemorySample scrape, long wallTime)
    {
        return scrape.scrapedAtMillis() >= wallTime - maxScrapeAgeMillis && scrape.evaluatedAtMillis() <= wallTime;
    }

    @Nullable
    private static String normalizeUrl(@Nullable String url)
    {
        return url == null ? null : trimSlashes(url);
    }

    private static long score(String tenant, String instanceId)
    {
        byte[] hash = sha256().hashString("trino-pool-affinity:v1:" + tenant + ":" + instanceId, UTF_8).asBytes();
        return ByteBuffer.wrap(hash).getLong();
    }

    record Observation(int missingSamples, int latchedMembers) {}

    record Selection(List<Candidate> candidates, @Nullable Candidate home, boolean unavailableHome, boolean memorySpillover, boolean pressuredFallback, boolean staleNoSpill) {}

    private record ScoredCandidate(Candidate candidate, long score)
            implements Comparable<ScoredCandidate>
    {
        @Override
        public int compareTo(ScoredCandidate other)
        {
            int byScore = Long.compareUnsigned(other.score, score);
            return byScore == 0 ? candidate.instanceId().compareTo(other.candidate.instanceId()) : byScore;
        }
    }

    private record Snapshot(long observedAt, Map<String, MemorySample> samples)
    {
        MemorySample sample(Candidate candidate)
        {
            MemorySample sample = samples.get(candidate.backendName());
            return sample != null && Objects.equals(sample.url(), normalizeUrl(candidate.url())) ? sample : null;
        }
    }

    private record MemorySample(
            @Nullable String url,
            OptionalDouble pressure,
            boolean overloaded,
            int streak,
            long observedAt,
            @Nullable RawMemorySample scrape) {}
}
