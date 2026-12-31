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

import java.util.List;

public interface TrinoClusterStatsObserver
{
    /// Receives stats as they become available. A call can hold only some of the backends.
    void observe(List<ClusterStats> stats);

    /// Receives the stats of every backend reported in a monitoring cycle, once at the end of the
    /// cycle and after the same stats were passed to [#observe(List)].
    default void observeCycle(List<ClusterStats> stats) {}
}
