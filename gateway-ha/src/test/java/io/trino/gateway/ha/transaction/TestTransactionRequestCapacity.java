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
            // Submitting all combined submission + continuation completions never overflows either queue.
            for (TransactionRequestCapacity.Lease lease : leases) {
                capacity.completions(lease).execute(() -> {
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
    void blockedSubmissionCompletionsDoNotStarveContinuationCompletions()
            throws Exception
    {
        for (int completionThreads : new int[] {1, 4, 16}) {
            TransactionAwarenessConfiguration config = new TransactionAwarenessConfiguration();
            config.setMaxInFlightRequests(4);
            config.setMaxInFlightContinuations(12);
            config.setCompletionThreads(completionThreads);
            TransactionRequestCapacity capacity = new TransactionRequestCapacity(config);

            int submissionThreads = capacity.submissionCompletionThreads();
            CountDownLatch allSubmissionWorkersBlocked = new CountDownLatch(submissionThreads);
            CountDownLatch releaseSubmissions = new CountDownLatch(1);
            CountDownLatch submissionsFinished = new CountDownLatch(submissionThreads);
            try {
                for (int index = 0; index < submissionThreads; index++) {
                    TransactionRequestCapacity.Lease lease = capacity.acquireSubmission();
                    capacity.completions(lease).execute(() -> {
                        allSubmissionWorkersBlocked.countDown();
                        try {
                            assertThat(releaseSubmissions.await(5, SECONDS)).isTrue();
                        }
                        catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(e);
                        }
                        finally {
                            lease.close();
                            submissionsFinished.countDown();
                        }
                    });
                }
                assertThat(allSubmissionWorkersBlocked.await(5, SECONDS)).isTrue();

                // While EVERY submission completion thread is blocked, continuation completions still
                // execute and complete immediately on their dedicated executor.
                CountDownLatch continuationsDone = new CountDownLatch(6);
                for (int index = 0; index < 6; index++) {
                    TransactionRequestCapacity.Lease cont = capacity.acquireContinuation();
                    capacity.completions(cont).execute(() -> {
                        try {
                            continuationsDone.countDown();
                        }
                        finally {
                            cont.close();
                        }
                    });
                }
                assertThat(continuationsDone.await(5, SECONDS)).isTrue();
            }
            finally {
                releaseSubmissions.countDown();
            }
            assertThat(submissionsFinished.await(5, SECONDS)).isTrue();
            capacity.shutdown();
        }
    }

    @Test
    void completionThreadsSplitProportionallyAcrossSubmissionAndContinuationPools()
    {
        assertThreadSplit(16, 48, 16, 4, 12);
        assertThreadSplit(16, 64, 4, 1, 3);
        assertThreadSplit(1, 1, 1, 1, 1);
        assertThreadSplit(16, 1, 10, 9, 1);
        assertThreadSplit(1, 16, 10, 1, 9);
    }

    private static void assertThreadSplit(int submissions, int continuations, int totalThreads, int expectedSub, int expectedCont)
    {
        TransactionAwarenessConfiguration config = new TransactionAwarenessConfiguration();
        config.setMaxInFlightRequests(submissions);
        config.setMaxInFlightContinuations(continuations);
        config.setCompletionThreads(totalThreads);
        TransactionRequestCapacity capacity = new TransactionRequestCapacity(config);
        try {
            assertThat(capacity.submissionCompletionThreads()).isEqualTo(expectedSub);
            assertThat(capacity.continuationCompletionThreads()).isEqualTo(expectedCont);
        }
        finally {
            capacity.shutdown();
        }
    }

    @Test
    void shutdownWaitsForEachPoolToDrainBeforeShuttingDownItsExecutor()
            throws Exception
    {
        TransactionAwarenessConfiguration config = new TransactionAwarenessConfiguration();
        config.setMaxInFlightRequests(1);
        config.setMaxInFlightContinuations(1);
        config.setCompletionThreads(2);
        TransactionRequestCapacity capacity = new TransactionRequestCapacity(config);
        TransactionRequestCapacity.Lease submission = capacity.acquireSubmission();
        TransactionRequestCapacity.Lease continuation = capacity.acquireContinuation();
        capacity.shutdown();

        // Releasing only the submission permit shuts down submissionCompletions once drained,
        // while continuationCompletions remains active until the continuation permit drains.
        submission.close();
        assertThatThrownBy(() -> capacity.submissionCompletions().execute(() -> {}))
                .isInstanceOf(java.util.concurrent.RejectedExecutionException.class);
        CountDownLatch continuationCompleted = new CountDownLatch(1);
        capacity.continuationCompletions().execute(() -> {
            continuation.close();
            continuationCompleted.countDown();
        });
        assertThat(continuationCompleted.await(5, SECONDS)).isTrue();
        // Once the continuation pool drains, continuationCompletions also shuts down.
        assertThatThrownBy(() -> capacity.continuationCompletions().execute(() -> {}))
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
