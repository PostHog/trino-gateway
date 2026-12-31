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

import com.google.common.collect.ImmutableMap;
import io.airlift.units.Duration;

import java.util.Map;

import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;

public class MonitorConfiguration
{
    private Duration taskDelay = new Duration(1, MINUTES);

    private int retries;

    private int threadPoolSize = 20;

    private Duration queryTimeout = new Duration(10, SECONDS);

    private Duration clusterMetricsRegistryRefreshPeriod = new Duration(30, SECONDS);

    private boolean explicitPrepare;

    private boolean checkInactiveBackends;

    private String metricsEndpoint = "/metrics";

    private String runningQueriesMetricName = "trino_execution_name_QueryManager_RunningQueries";

    private String queuedQueriesMetricName = "trino_execution_name_QueryManager_QueuedQueries";

    // Optional. When set, the metrics monitor reads reserved and maximum query memory for load-aware
    // pooled routing. A missing metric does not make the backend unhealthy.
    private String reservedQueryMemoryMetricName;

    private String maxQueryMemoryMetricName;

    // Optional load source for pooled routing. Empty disables it. See PrometheusClusterLoadSource.
    private String loadPrometheusUrl = "";

    private String loadQueuedQueriesQuery = "";

    private String loadRunningQueriesQuery = "";

    private String loadReservedMemoryQuery = "";

    private String loadMaxMemoryQuery = "";
    private String loadRawMemoryPressureQuery = "";
    private String loadRawMemoryPressureTimestampQuery = "";

    private String loadWorkerCountQuery = "";

    private Duration loadQueryTimeout = new Duration(5, SECONDS);

    // Require 1 node for health by default. This configuration only applies to the ClusterStatsMetricsMonitor.
    // Trino 477 renamed this metric from trino_metadata_name_DiscoveryNodeManager_ActiveNodeCount, and the
    // monitor accepts either name, so the default also works for clusters running Trino 476 or earlier.
    private Map<String, Float> metricMinimumValues = ImmutableMap.of("trino_node_name_CoordinatorNodeManager_ActiveNodeCount", 1f);

    private Map<String, Float> metricMaximumValues = ImmutableMap.of();

    public MonitorConfiguration() {}

    public Duration getTaskDelay()
    {
        return this.taskDelay;
    }

    public void setTaskDelay(Duration taskDelay)
    {
        this.taskDelay = taskDelay;
    }

    public int getRetries()
    {
        return retries;
    }

    public void setRetries(int retries)
    {
        this.retries = retries;
    }

    /// The number of monitor threads that run the health checks of the backends in each cycle.
    /// Set it to at least the number of backends, so that every check can start before the `taskDelay` ends.
    public int getThreadPoolSize()
    {
        return threadPoolSize;
    }

    public void setThreadPoolSize(int threadPoolSize)
    {
        this.threadPoolSize = threadPoolSize;
    }

    public Duration getQueryTimeout()
    {
        return queryTimeout;
    }

    public void setQueryTimeout(Duration queryTimeout)
    {
        this.queryTimeout = queryTimeout;
    }

    public boolean isExplicitPrepare()
    {
        return explicitPrepare;
    }

    public void setExplicitPrepare(boolean explicitPrepare)
    {
        this.explicitPrepare = explicitPrepare;
    }

    public boolean isCheckInactiveBackends()
    {
        return checkInactiveBackends;
    }

    public void setCheckInactiveBackends(boolean checkInactiveBackends)
    {
        this.checkInactiveBackends = checkInactiveBackends;
    }

    public String getMetricsEndpoint()
    {
        return metricsEndpoint;
    }

    public void setMetricsEndpoint(String metricsEndpoint)
    {
        this.metricsEndpoint = metricsEndpoint;
    }

    public String getRunningQueriesMetricName()
    {
        return runningQueriesMetricName;
    }

    public void setRunningQueriesMetricName(String runningQueriesMetricName)
    {
        this.runningQueriesMetricName = runningQueriesMetricName;
    }

    public String getQueuedQueriesMetricName()
    {
        return queuedQueriesMetricName;
    }

    public void setQueuedQueriesMetricName(String queuedQueriesMetricName)
    {
        this.queuedQueriesMetricName = queuedQueriesMetricName;
    }

    public String getReservedQueryMemoryMetricName()
    {
        return reservedQueryMemoryMetricName;
    }

    public void setReservedQueryMemoryMetricName(String reservedQueryMemoryMetricName)
    {
        this.reservedQueryMemoryMetricName = reservedQueryMemoryMetricName;
    }

    public String getMaxQueryMemoryMetricName()
    {
        return maxQueryMemoryMetricName;
    }

    public void setMaxQueryMemoryMetricName(String maxQueryMemoryMetricName)
    {
        this.maxQueryMemoryMetricName = maxQueryMemoryMetricName;
    }

    public Map<String, Float> getMetricMinimumValues()
    {
        return metricMinimumValues;
    }

    public void setMetricMinimumValues(Map<String, Float> metricMinimumValues)
    {
        this.metricMinimumValues = ImmutableMap.copyOf(metricMinimumValues);
    }

    public Map<String, Float> getMetricMaximumValues()
    {
        return ImmutableMap.copyOf(metricMaximumValues);
    }

    public void setMetricMaximumValues(Map<String, Float> metricMaximumValues)
    {
        this.metricMaximumValues = metricMaximumValues;
    }

    public Duration getClusterMetricsRegistryRefreshPeriod()
    {
        return clusterMetricsRegistryRefreshPeriod;
    }

    public void setClusterMetricsRegistryRefreshPeriod(Duration clusterMetricsRegistryRefreshPeriod)
    {
        this.clusterMetricsRegistryRefreshPeriod = clusterMetricsRegistryRefreshPeriod;
    }

    public String getLoadPrometheusUrl()
    {
        return loadPrometheusUrl;
    }

    public void setLoadPrometheusUrl(String loadPrometheusUrl)
    {
        this.loadPrometheusUrl = loadPrometheusUrl;
    }

    public String getLoadQueuedQueriesQuery()
    {
        return loadQueuedQueriesQuery;
    }

    public void setLoadQueuedQueriesQuery(String loadQueuedQueriesQuery)
    {
        this.loadQueuedQueriesQuery = loadQueuedQueriesQuery;
    }

    public String getLoadRunningQueriesQuery()
    {
        return loadRunningQueriesQuery;
    }

    public void setLoadRunningQueriesQuery(String loadRunningQueriesQuery)
    {
        this.loadRunningQueriesQuery = loadRunningQueriesQuery;
    }

    public String getLoadReservedMemoryQuery()
    {
        return loadReservedMemoryQuery;
    }

    public void setLoadReservedMemoryQuery(String loadReservedMemoryQuery)
    {
        this.loadReservedMemoryQuery = loadReservedMemoryQuery;
    }

    public String getLoadMaxMemoryQuery()
    {
        return loadMaxMemoryQuery;
    }

    public void setLoadMaxMemoryQuery(String loadMaxMemoryQuery)
    {
        this.loadMaxMemoryQuery = loadMaxMemoryQuery;
    }

    public String getLoadRawMemoryPressureQuery()
    {
        return loadRawMemoryPressureQuery;
    }

    public void setLoadRawMemoryPressureQuery(String loadRawMemoryPressureQuery)
    {
        this.loadRawMemoryPressureQuery = loadRawMemoryPressureQuery;
    }

    public String getLoadRawMemoryPressureTimestampQuery()
    {
        return loadRawMemoryPressureTimestampQuery;
    }

    public void setLoadRawMemoryPressureTimestampQuery(String loadRawMemoryPressureTimestampQuery)
    {
        this.loadRawMemoryPressureTimestampQuery = loadRawMemoryPressureTimestampQuery;
    }

    public String getLoadWorkerCountQuery()
    {
        return loadWorkerCountQuery;
    }

    public void setLoadWorkerCountQuery(String loadWorkerCountQuery)
    {
        this.loadWorkerCountQuery = loadWorkerCountQuery;
    }

    public Duration getLoadQueryTimeout()
    {
        return loadQueryTimeout;
    }

    public void setLoadQueryTimeout(Duration loadQueryTimeout)
    {
        this.loadQueryTimeout = loadQueryTimeout;
    }
}
