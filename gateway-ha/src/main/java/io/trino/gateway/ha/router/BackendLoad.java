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
package io.trino.gateway.ha.router;

import io.trino.gateway.ha.clustermonitor.ClusterStats;
import io.trino.gateway.ha.clustermonitor.ExternalLoad;

import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.OptionalInt;
import java.util.OptionalLong;

/**
 * Load of one coordinator: raw load {@code queued + running * (1 + memoryPressure)}, optionally
 * normalized by worker count ({@code rawLoad / workers}) when comparing a tier where every
 * reporting member has a positive worker count.
 * <p>
 * {@code memoryPressure} is {@code reserved / max} query memory, clipped to {@code [0, 1]}. Running
 * queries always count at full weight, because CPU-bound queries reserve little memory. Memory pressure
 * adds up to one more unit per running query. When the memory statistics are not known, the pressure
 * is {@code 0}, so the raw load is {@code queued + running}.
 * <p>
 * When {@link ClusterStats#externalLoad()} is present, only its values (query counts, memory, and
 * worker count) are used, never monitor fields:
 * <ul>
 * <li>Unknown query counts give {@link Double#POSITIVE_INFINITY}.</li>
 * <li>An explicitly reported worker count of {@code 0} marks the backend unready (zero capacity)
 * and gives {@link Double#POSITIVE_INFINITY}, even if queued and running counts are {@code 0}.</li>
 * <li>An absent worker count ({@link OptionalInt#empty()}) is treated as unknown rather than zero.</li>
 * </ul>
 * When comparing multiple candidates within the same health tier, use {@link #canNormalizeTier(Collection)}
 * or {@link #effectiveLoads(Collection)} so per-worker normalized loads are never mixed with raw loads.
 */
public final class BackendLoad
{
    private BackendLoad() {}

    /**
     * Returns the memory pressure, or empty when the memory statistics are not known.
     */
    public static OptionalDouble memoryPressure(ClusterStats stats)
    {
        if (stats.externalLoad().isPresent()) {
            ExternalLoad external = stats.externalLoad().orElseThrow();
            return memoryPressure(external.reservedQueryMemoryBytes(), external.maxQueryMemoryBytes());
        }
        return memoryPressure(stats.reservedQueryMemoryBytes(), stats.maxQueryMemoryBytes());
    }

    /**
     * External load supplies its dedicated raw sample. The built-in monitors supply their own
     * reserved-to-maximum memory ratio when an external load source is absent.
     */
    public static OptionalDouble rawMemoryPressure(ClusterStats stats)
    {
        if (stats.externalLoad().isPresent()) {
            return stats.externalLoad().orElseThrow().rawMemorySample()
                    .map(sample -> OptionalDouble.of(sample.pressure()))
                    .orElseGet(OptionalDouble::empty);
        }
        return memoryPressure(stats);
    }

    private static OptionalDouble memoryPressure(OptionalLong reserved, OptionalLong max)
    {
        if (reserved.isEmpty() || max.isEmpty() || max.orElseThrow() <= 0) {
            return OptionalDouble.empty();
        }
        double pressure = (double) reserved.orElseThrow() / max.orElseThrow();
        return OptionalDouble.of(Math.min(1, Math.max(0, pressure)));
    }

    /**
     * Returns the known worker count for the backend, or empty when unavailable.
     * <p>
     * When {@link ClusterStats#externalLoad()} is present, only {@link ExternalLoad#workerCount()}
     * is consulted (monitor {@link ClusterStats#numWorkerNodes()} is never mixed in), preserving an
     * explicit {@code 0} as {@code OptionalInt.of(0)} rather than missing. When external load is
     * absent, a positive {@link ClusterStats#numWorkerNodes()} is returned and non-positive values
     * (the unset monitor default) return empty.
     */
    public static OptionalInt workerCount(ClusterStats stats)
    {
        if (stats.externalLoad().isPresent()) {
            OptionalInt externalWorkers = stats.externalLoad().orElseThrow().workerCount();
            return externalWorkers.isPresent() ? OptionalInt.of(Math.max(0, externalWorkers.orElseThrow())) : OptionalInt.empty();
        }
        return stats.numWorkerNodes() > 0 ? OptionalInt.of(stats.numWorkerNodes()) : OptionalInt.empty();
    }

    public static OptionalInt workerCount(Optional<ClusterStats> stats)
    {
        return stats.map(BackendLoad::workerCount).orElseGet(OptionalInt::empty);
    }

    /**
     * Returns {@code true} when an external load source explicitly reports zero workers for this
     * backend, indicating an unready or zero-capacity cell rather than missing telemetry.
     */
    public static boolean hasExplicitZeroWorkers(ClusterStats stats)
    {
        return stats.externalLoad()
                .map(ExternalLoad::workerCount)
                .filter(OptionalInt::isPresent)
                .map(workers -> workers.orElseThrow() <= 0)
                .orElse(false);
    }

    public static boolean hasExplicitZeroWorkers(Optional<ClusterStats> stats)
    {
        return stats.map(BackendLoad::hasExplicitZeroWorkers).orElse(false);
    }

    /**
     * Raw (unnormalized) load of one coordinator: {@code queued + running * (1 + memoryPressure)}.
     * <p>
     * Returns {@link Double#POSITIVE_INFINITY} when query counts are unknown or when an external
     * worker count explicitly reports {@code 0} workers.
     */
    public static double rawLoad(ClusterStats stats)
    {
        int queued = stats.queuedQueryCount();
        int running = stats.runningQueryCount();
        if (stats.externalLoad().isPresent()) {
            // An external load source replaces the load of the monitor. Unknown counts or an explicit
            // zero worker count give the highest load so an unready or non-reporting cell is never
            // preferred over reporting cells with positive capacity.
            ExternalLoad external = stats.externalLoad().orElseThrow();
            if (external.queuedQueryCount().isEmpty() || external.runningQueryCount().isEmpty()) {
                return Double.POSITIVE_INFINITY;
            }
            if (external.workerCount().isPresent() && external.workerCount().orElseThrow() <= 0) {
                return Double.POSITIVE_INFINITY;
            }
            queued = external.queuedQueryCount().orElseThrow();
            running = external.runningQueryCount().orElseThrow();
        }
        return Math.max(0, queued) + Math.max(0, running) * (1 + memoryPressure(stats).orElse(0));
    }

    public static double rawLoad(Optional<ClusterStats> stats)
    {
        return stats.map(BackendLoad::rawLoad).orElse(Double.POSITIVE_INFINITY);
    }

    /**
     * Returns whether every reporting backend (finite {@link #rawLoad(Optional)}) in the tier has a
     * known positive worker count. Per-worker normalization is valid for a tier only when this
     * returns {@code true}, ensuring normalized and raw units are never mixed across candidates.
     */
    public static boolean canNormalizeTier(Collection<Optional<ClusterStats>> tierStats)
    {
        boolean hasReporting = false;
        for (Optional<ClusterStats> stats : tierStats) {
            if (Double.isFinite(rawLoad(stats))) {
                hasReporting = true;
                OptionalInt workers = workerCount(stats);
                if (workers.isEmpty() || workers.orElseThrow() <= 0) {
                    return false;
                }
            }
        }
        return hasReporting;
    }

    /**
     * Computes same-unit effective loads for a collection of backends in the same health tier.
     * Normalizes by worker count only when every reporting backend has a positive worker count;
     * otherwise compares the entire tier on raw load units. Non-reporting backends and backends
     * explicitly reporting zero workers receive {@link Double#POSITIVE_INFINITY}.
     */
    public static Map<String, Double> effectiveLoads(Collection<ClusterStats> tierStats)
    {
        boolean normalize = canNormalizeTier(tierStats.stream().map(Optional::of).toList());
        Map<String, Double> loads = new HashMap<>(tierStats.size());
        for (ClusterStats stats : tierStats) {
            double raw = rawLoad(stats);
            if (!Double.isFinite(raw)) {
                loads.put(stats.clusterId(), Double.POSITIVE_INFINITY);
            }
            else if (normalize) {
                loads.put(stats.clusterId(), raw / workerCount(stats).orElseThrow());
            }
            else {
                loads.put(stats.clusterId(), raw);
            }
        }
        return loads;
    }

    /**
     * Load of a single coordinator: {@link #rawLoad(ClusterStats)} divided by
     * {@link #workerCount(ClusterStats)} when a positive worker count is known, or raw load when
     * worker count is unavailable. Returns {@link Double#POSITIVE_INFINITY} when query counts are
     * unknown or when an external load source explicitly reports {@code 0} workers.
     * <p>
     * Callers ranking multiple candidates in the same health tier must use {@link #effectiveLoads(Collection)}
     * or {@link #canNormalizeTier(Collection)} rather than calling this method independently per
     * candidate, so partial worker-count availability does not mix normalized and raw units.
     */
    public static double load(ClusterStats stats)
    {
        double raw = rawLoad(stats);
        if (!Double.isFinite(raw)) {
            return Double.POSITIVE_INFINITY;
        }
        OptionalInt workers = workerCount(stats);
        if (workers.isPresent()) {
            int count = workers.orElseThrow();
            return count > 0 ? raw / count : Double.POSITIVE_INFINITY;
        }
        return raw;
    }

    /**
     * Load from optional statistics. Missing statistics give {@link Double#POSITIVE_INFINITY}, so the
     * item sorts after every item with statistics.
     */
    public static double load(Optional<ClusterStats> stats)
    {
        return stats.map(BackendLoad::load).orElse(Double.POSITIVE_INFINITY);
    }
}
