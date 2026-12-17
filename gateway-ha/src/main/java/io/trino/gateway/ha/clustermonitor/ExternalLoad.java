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
package io.trino.gateway.ha.clustermonitor;

import java.util.OptionalDouble;
import java.util.OptionalInt;
import java.util.OptionalLong;

import static java.util.Objects.requireNonNull;

/**
 * Load of one backend from an external load source for pooled routing. When it is present,
 * pooled routing uses only these values, and ignores the load fields of the monitor. An
 * empty value is not known. Other consumers of {@link ClusterStats} do not read it.
 */
public record ExternalLoad(
        OptionalInt queuedQueryCount,
        OptionalInt runningQueryCount,
        OptionalLong reservedQueryMemoryBytes,
        OptionalLong maxQueryMemoryBytes,
        OptionalInt workerCount,
        boolean rawMemoryPressureConfigured,
        OptionalDouble rawMemoryPressure)
{
    public ExternalLoad
    {
        requireNonNull(queuedQueryCount, "queuedQueryCount is null");
        requireNonNull(runningQueryCount, "runningQueryCount is null");
        requireNonNull(reservedQueryMemoryBytes, "reservedQueryMemoryBytes is null");
        requireNonNull(maxQueryMemoryBytes, "maxQueryMemoryBytes is null");
        requireNonNull(workerCount, "workerCount is null");
        requireNonNull(rawMemoryPressure, "rawMemoryPressure is null");
    }

    public ExternalLoad(
            OptionalInt queuedQueryCount,
            OptionalInt runningQueryCount,
            OptionalLong reservedQueryMemoryBytes,
            OptionalLong maxQueryMemoryBytes,
            OptionalInt workerCount)
    {
        this(queuedQueryCount, runningQueryCount, reservedQueryMemoryBytes, maxQueryMemoryBytes, workerCount, false, OptionalDouble.empty());
    }

    public ExternalLoad(
            OptionalInt queuedQueryCount,
            OptionalInt runningQueryCount,
            OptionalLong reservedQueryMemoryBytes,
            OptionalLong maxQueryMemoryBytes)
    {
        this(queuedQueryCount, runningQueryCount, reservedQueryMemoryBytes, maxQueryMemoryBytes, OptionalInt.empty());
    }

    public static ExternalLoad unknown()
    {
        return unknown(false);
    }

    public static ExternalLoad unknown(boolean rawMemoryPressureConfigured)
    {
        return new ExternalLoad(OptionalInt.empty(), OptionalInt.empty(), OptionalLong.empty(), OptionalLong.empty(), OptionalInt.empty(), rawMemoryPressureConfigured, OptionalDouble.empty());
    }
}
