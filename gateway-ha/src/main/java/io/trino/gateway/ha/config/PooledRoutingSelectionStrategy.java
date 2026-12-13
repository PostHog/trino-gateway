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

public enum PooledRoutingSelectionStrategy
{
    /**
     * Draw two members independently at random from the best health tier and prefer the lower-load one.
     */
    POWER_OF_TWO_CHOICES,
    /**
     * Pick between the two lowest-load members of the best health tier using inverse-load weights
     * {@code 1 / (load + 1)} (or uniformly across members tied for the minimum load), avoiding
     * saturated members ranked third or worse while still spreading bursts across the two coolest
     * members.
     */
    TOP_TWO_WEIGHTED,
}
