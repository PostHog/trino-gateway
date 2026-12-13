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

import io.airlift.units.Duration;
import io.trino.gateway.ha.config.TransactionAwarenessConfiguration;
import jakarta.ws.rs.WebApplicationException;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestTransactionRequestCapacity
{
    @Test
    void overloadAndShutdownHaveDistinctSafeErrorCodes()
    {
        TransactionAwarenessConfiguration config = new TransactionAwarenessConfiguration();
        config.setMaxInFlightRequests(1);
        config.setMaxInFlightContinuations(1);
        config.setCompletionThreads(1);
        TransactionRequestCapacity capacity = new TransactionRequestCapacity(config);
        try (TransactionRequestCapacity.Lease ignoredSubmission = capacity.acquireSubmission();
                TransactionRequestCapacity.Lease ignoredContinuation = capacity.acquireContinuation()) {
            assertRejectionCode(capacity::acquireSubmission, "CAPACITY_EXHAUSTED");
            assertRejectionCode(capacity::acquireContinuation, "CAPACITY_EXHAUSTED");
            capacity.shutdown();
            assertRejectionCode(capacity::acquireSubmission, "GATEWAY_STOPPING");
            assertRejectionCode(capacity::acquireContinuation, "GATEWAY_STOPPING");
        }
        assertRejectionCode(capacity::acquireSubmission, "GATEWAY_STOPPING");
        assertRejectionCode(capacity::acquireContinuation, "GATEWAY_STOPPING");
    }

    @Test
    void submissionExhaustionDoesNotBlockContinuationsAndViceVersa()
    {
        TransactionAwarenessConfiguration config = new TransactionAwarenessConfiguration();
        config.setMaxInFlightRequests(2);
        config.setMaxInFlightContinuations(3);
        config.setCompletionThreads(2);
        TransactionRequestCapacity capacity = new TransactionRequestCapacity(config);
        try (TransactionRequestCapacity.Lease sub1 = capacity.acquireSubmission();
                TransactionRequestCapacity.Lease sub2 = capacity.acquireSubmission()) {
            assertRejectionCode(capacity::acquireSubmission, "CAPACITY_EXHAUSTED");
            // Continuations still acquire up to their dedicated limit while submissions are saturated.
            try (TransactionRequestCapacity.Lease cont1 = capacity.acquireContinuation();
                    TransactionRequestCapacity.Lease cont2 = capacity.acquireContinuation();
                    TransactionRequestCapacity.Lease cont3 = capacity.acquireContinuation()) {
                assertRejectionCode(capacity::acquireContinuation, "CAPACITY_EXHAUSTED");
            }
            // Released continuations are immediately reusable while submissions remain full.
            try (TransactionRequestCapacity.Lease cont4 = capacity.acquireContinuation()) {
                assertRejectionCode(capacity::acquireSubmission, "CAPACITY_EXHAUSTED");
            }
        }
        // Exhausting continuations does not block submissions either.
        try (TransactionRequestCapacity.Lease cont1 = capacity.acquireContinuation();
                TransactionRequestCapacity.Lease cont2 = capacity.acquireContinuation();
                TransactionRequestCapacity.Lease cont3 = capacity.acquireContinuation()) {
            assertRejectionCode(capacity::acquireContinuation, "CAPACITY_EXHAUSTED");
            try (TransactionRequestCapacity.Lease sub = capacity.acquireSubmission()) {
                assertThat(sub.isDispatched()).isFalse();
            }
        }
        capacity.shutdown();
    }

    private static void assertRejectionCode(Runnable action, String code)
    {
        assertThatThrownBy(action::run).isInstanceOfSatisfying(
                WebApplicationException.class,
                failure -> {
                    assertThat(failure.getResponse().getStatus()).isEqualTo(503);
                    assertThat(failure.getResponse().getHeaderString("X-Trino-Gateway-Error")).isEqualTo(code);
                    assertThat(failure.getResponse().getHeaderString("Retry-After")).isEqualTo("1");
                    assertThat(failure.getResponse().getEntity().toString()).contains("no backend request was dispatched");
                });
    }

    @Test
    void completionWorkersAndWaitingBodiesRemainBoundedDuringShutdown()
            throws Exception
    {
        TransactionAwarenessConfiguration config = new TransactionAwarenessConfiguration();
        config.setMaxInFlightRequests(4);
        config.setMaxInFlightContinuations(12);
        config.setCompletionThreads(4);
        TransactionRequestCapacity capacity = new TransactionRequestCapacity(config);
        List<TransactionRequestCapacity.Lease> leases = new ArrayList<>();
        CountDownLatch running = new CountDownLatch(4);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch finished = new CountDownLatch(16);
        AtomicInteger active = new AtomicInteger();
        AtomicInteger peak = new AtomicInteger();
        try {
            for (int index = 0; index < 4; index++) {
                leases.add(capacity.acquireSubmission());
            }
            for (int index = 0; index < 12; index++) {
                leases.add(capacity.acquireContinuation());
            }
            capacity.shutdown();
            assertOverloaded(capacity::acquireSubmission);
            assertOverloaded(capacity::acquireContinuation);
            // Submitting all combined submission + continuation completions never overflows the queue.
            for (TransactionRequestCapacity.Lease lease : leases) {
                capacity.completions().execute(() -> {
                    peak.accumulateAndGet(active.incrementAndGet(), Math::max);
                    running.countDown();
                    try {
                        assertThat(release.await(5, SECONDS)).isTrue();
                    }
                    catch (InterruptedException failure) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(failure);
                    }
                    finally {
                        active.decrementAndGet();
                        lease.close();
                        finished.countDown();
                    }
                });
            }
            assertThat(running.await(5, SECONDS)).isTrue();
            assertThat(finished.getCount()).isEqualTo(16);
            assertThat(peak.get()).isEqualTo(4);
        }
        finally {
            release.countDown();
        }
        assertThat(finished.await(5, SECONDS)).isTrue();
        assertThat(peak.get()).isEqualTo(4);
        assertOverloaded(capacity::acquireSubmission);
        assertOverloaded(capacity::acquireContinuation);
    }

    @Test
    void shutdownWaitsForBothSubmissionAndContinuationPoolsToDrain()
            throws Exception
    {
        TransactionAwarenessConfiguration config = new TransactionAwarenessConfiguration();
        config.setMaxInFlightRequests(1);
        config.setMaxInFlightContinuations(1);
        config.setCompletionThreads(1);
        TransactionRequestCapacity capacity = new TransactionRequestCapacity(config);
        TransactionRequestCapacity.Lease submission = capacity.acquireSubmission();
        TransactionRequestCapacity.Lease continuation = capacity.acquireContinuation();
        capacity.shutdown();

        // Releasing only the submission permit must NOT shut down the completion executor while
        // the continuation permit is still active.
        submission.close();
        CountDownLatch continuationCompleted = new CountDownLatch(1);
        capacity.completions().execute(() -> {
            continuation.close();
            continuationCompleted.countDown();
        });
        assertThat(continuationCompleted.await(5, SECONDS)).isTrue();
        // Once both pools have drained, the completion executor shuts down and rejects further work.
        assertThatThrownBy(() -> capacity.completions().execute(() -> {}))
                .isInstanceOf(java.util.concurrent.RejectedExecutionException.class);
    }

    @Test
    void duplicateReleaseCannotIncreaseCapacity()
    {
        TransactionAwarenessConfiguration config = new TransactionAwarenessConfiguration();
        config.setMaxInFlightRequests(1);
        config.setMaxInFlightContinuations(1);
        config.setCompletionThreads(1);
        TransactionRequestCapacity capacity = new TransactionRequestCapacity(config);
        TransactionRequestCapacity.Lease first = capacity.acquireSubmission();
        first.close();
        first.close();
        try (TransactionRequestCapacity.Lease second = capacity.acquireSubmission()) {
            assertOverloaded(capacity::acquireSubmission);
            second.dispatch();
            assertThatThrownBy(second::dispatch).isInstanceOf(IllegalStateException.class);
        }
        TransactionRequestCapacity.Lease firstContinuation = capacity.acquireContinuation();
        firstContinuation.close();
        firstContinuation.close();
        try (TransactionRequestCapacity.Lease secondContinuation = capacity.acquireContinuation()) {
            assertOverloaded(capacity::acquireContinuation);
        }
        capacity.shutdown();
    }

    @Test
    void routingDeadlineCanBeShorterThanFeatureDeadline()
            throws Exception
    {
        TransactionRequestCapacity capacity = new TransactionRequestCapacity(new TransactionAwarenessConfiguration(), new Duration(5, MILLISECONDS));
        try (TransactionRequestCapacity.Lease lease = capacity.acquireSubmission()) {
            MILLISECONDS.sleep(20);
            assertThatThrownBy(lease::dispatch).isInstanceOfSatisfying(
                    WebApplicationException.class,
                    failure -> assertThat(failure.getResponse().getStatus()).isEqualTo(504));
            assertThat(lease.isDispatched()).isFalse();
        }
        capacity.shutdown();
    }

    private static void assertOverloaded(Runnable action)
    {
        assertThatThrownBy(action::run).isInstanceOfSatisfying(
                WebApplicationException.class,
                failure -> assertThat(failure.getResponse().getStatus()).isEqualTo(503));
    }
}
