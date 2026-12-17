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
import io.trino.gateway.ha.router.BackendLoad;
import io.trino.gateway.ha.transaction.PoolStore.Candidate;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalDouble;
import java.util.function.Predicate;

import static com.google.common.hash.Hashing.sha256;
import static java.nio.charset.StandardCharsets.UTF_8;

final class PooledRoutingAffinity
{
    private final double enter;
    private final double exit;
    private final int consecutiveSamples;
    private final long maxSampleAgeNanos;
    private volatile Snapshot snapshot = new Snapshot(0, Map.of());

    PooledRoutingAffinity(RoutingConfiguration configuration, long maxSampleAgeNanos)
    {
        enter = configuration.getAffinityMaxMemoryPressure();
        exit = configuration.getAffinityMemoryPressureExit();
        consecutiveSamples = configuration.getAffinityMemoryOverloadConsecutiveSamples();
        this.maxSampleAgeNanos = maxSampleAgeNanos;
    }

    // The monitor publishes each refresh once. Requests only read these immutable snapshots.
    void observe(List<ClusterStats> stats, long now)
    {
        Snapshot previous = snapshot;
        Map<String, MemorySample> next = new HashMap<>();
        for (ClusterStats backend : stats) {
            MemorySample last = previous.samples().get(backend.clusterId());
            boolean sameBackend = last != null && Objects.equals(last.url(), backend.proxyTo());
            boolean overloaded = sameBackend && last.overloaded();
            int streak = sameBackend && isFresh(previous, now) ? last.streak() : 0;
            OptionalDouble pressure = backend.trinoStatus() == TrinoStatus.HEALTHY
                    ? BackendLoad.rawMemoryPressure(backend)
                    : OptionalDouble.empty();
            boolean crossesThreshold = pressure.isPresent() && (overloaded
                    ? pressure.orElseThrow() < exit
                    : pressure.orElseThrow() > enter);
            streak = crossesThreshold ? streak + 1 : 0;
            if (streak >= consecutiveSamples) {
                overloaded = !overloaded;
                streak = 0;
            }
            next.put(backend.clusterId(), new MemorySample(backend.proxyTo(), pressure, overloaded, streak));
        }
        snapshot = new Snapshot(now, Map.copyOf(next));
    }

    Selection select(String tenant, List<Candidate> candidates, Predicate<Candidate> available, long now)
    {
        List<ScoredCandidate> eligible = new ArrayList<>();
        ScoredCandidate home = null;
        for (Candidate candidate : candidates) {
            ScoredCandidate scored = new ScoredCandidate(candidate, score(tenant, candidate.instanceId()));
            if (home == null || scored.compareTo(home) < 0) {
                home = scored;
            }
            if (candidate.active() && available.test(candidate)) {
                eligible.add(scored);
            }
        }
        eligible.sort(null);
        List<Candidate> ordered = new ArrayList<>(eligible.stream().map(ScoredCandidate::candidate).toList());
        if (ordered.isEmpty()) {
            return new Selection(ordered, false, false, false);
        }
        boolean unavailableHome = !ordered.getFirst().equals(home.candidate());
        Snapshot current = snapshot;
        if (ordered.size() == 1 || !isFresh(current, now)) {
            return new Selection(ordered, unavailableHome, false, false);
        }
        MemorySample primary = current.sample(ordered.getFirst());
        if (primary == null || primary.pressure().isEmpty() || !primary.overloaded()) {
            return new Selection(ordered, unavailableHome, false, false);
        }
        MemorySample secondary = current.sample(ordered.get(1));
        if (secondary == null || secondary.overloaded() || secondary.pressure().orElse(1) >= exit) {
            return new Selection(ordered, unavailableHome, false, true);
        }
        ordered.addFirst(ordered.remove(1));
        return new Selection(ordered, unavailableHome, true, false);
    }

    private boolean isFresh(Snapshot current, long now)
    {
        return now - current.observedAt() <= maxSampleAgeNanos;
    }

    private static long score(String tenant, String instanceId)
    {
        byte[] hash = sha256().hashString("trino-pool-affinity:v1:" + tenant + ":" + instanceId, UTF_8).asBytes();
        return ByteBuffer.wrap(hash).getLong();
    }

    record Selection(List<Candidate> candidates, boolean unavailableHome, boolean memorySpillover, boolean pressuredFallback) {}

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
            return sample != null && Objects.equals(sample.url(), candidate.url()) ? sample : null;
        }
    }

    private record MemorySample(String url, OptionalDouble pressure, boolean overloaded, int streak) {}
}
