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
import jakarta.ws.rs.core.Response;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicBoolean;

import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.gateway.ha.transaction.TransactionIdentity.error;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

final class TransactionRequestCapacity
{
    enum RequestClass
    {
        SUBMISSION,
        CONTINUATION,
    }

    private final int submissionLimit;
    private final int continuationLimit;
    private final int submissionCompletionThreads;
    private final int continuationCompletionThreads;
    private final long requestNanos;
    private final Semaphore submissionPermits;
    private final Semaphore continuationPermits;
    private final ThreadPoolExecutor submissionCompletions;
    private final ThreadPoolExecutor continuationCompletions;
    private final AtomicBoolean stopping = new AtomicBoolean();

    TransactionRequestCapacity(TransactionAwarenessConfiguration config)
    {
        this(config, new Duration(config.getRequestTimeoutMillis(), MILLISECONDS));
    }

    TransactionRequestCapacity(TransactionAwarenessConfiguration config, Duration routingTimeout)
    {
        submissionLimit = config.getMaxInFlightRequests();
        continuationLimit = config.effectiveMaxInFlightContinuations();
        requestNanos = MILLISECONDS.toNanos(Math.max(1, Math.min(config.getRequestTimeoutMillis(), routingTimeout.toMillis())));
        submissionPermits = new Semaphore(submissionLimit);
        continuationPermits = new Semaphore(continuationLimit);
        int totalThreads = Math.max(1, config.getCompletionThreads());
        int subThreads;
        int contThreads;
        if (totalThreads == 1) {
            // Keep both completion pools isolated even at completionThreads=1 so slow submission
            // completions can never starve continuation completions.
            subThreads = 1;
            contThreads = 1;
        }
        else {
            long totalCapacity = (long) submissionLimit + continuationLimit;
            int desiredSubmission = (int) Math.round((double) totalThreads * submissionLimit / totalCapacity);
            subThreads = Math.max(1, Math.min(submissionLimit, Math.min(totalThreads - 1, desiredSubmission)));
            contThreads = Math.max(1, Math.min(continuationLimit, totalThreads - subThreads));
            int allocated = subThreads + contThreads;
            if (allocated < totalThreads && subThreads < submissionLimit) {
                subThreads += Math.min(submissionLimit - subThreads, totalThreads - allocated);
            }
        }
        submissionCompletionThreads = subThreads;
        continuationCompletionThreads = contThreads;
        submissionCompletions = new ThreadPoolExecutor(
                submissionCompletionThreads,
                submissionCompletionThreads,
                0,
                MILLISECONDS,
                new ArrayBlockingQueue<>(submissionLimit),
                daemonThreadsNamed("transaction-submission-completion-%s"));
        continuationCompletions = new ThreadPoolExecutor(
                continuationCompletionThreads,
                continuationCompletionThreads,
                0,
                MILLISECONDS,
                new ArrayBlockingQueue<>(continuationLimit),
                daemonThreadsNamed("transaction-continuation-completion-%s"));
    }

    Lease acquireSubmission()
    {
        return acquire(RequestClass.SUBMISSION);
    }

    Lease acquireContinuation()
    {
        return acquire(RequestClass.CONTINUATION);
    }

    Lease acquire(RequestClass requestClass)
    {
        if (stopping.get()) {
            throw unavailable(true, requestClass);
        }
        Semaphore permits = permitsFor(requestClass);
        if (!permits.tryAcquire()) {
            throw unavailable(stopping.get(), requestClass);
        }
        if (stopping.get()) {
            release(requestClass);
            throw unavailable(true, requestClass);
        }
        return new Lease(requestClass, System.nanoTime() + requestNanos);
    }

    private Semaphore permitsFor(RequestClass requestClass)
    {
        return switch (requestClass) {
            case SUBMISSION -> submissionPermits;
            case CONTINUATION -> continuationPermits;
        };
    }

    private static WebApplicationException unavailable(boolean stopping, RequestClass requestClass)
    {
        String entity;
        if (stopping) {
            entity = "Gateway is shutting down; no backend request was dispatched";
        }
        else if (requestClass == RequestClass.SUBMISSION) {
            entity = "Transaction-aware submission capacity is unavailable; no backend request was dispatched";
        }
        else {
            entity = "Transaction-aware continuation capacity is unavailable; no backend request was dispatched";
        }
        return new WebApplicationException(Response.status(503).header("Retry-After", "1")
                .header("X-Trino-Gateway-Error", stopping ? "GATEWAY_STOPPING" : "CAPACITY_EXHAUSTED")
                .type("text/plain")
                .entity(entity).build());
    }

    Executor completions(RequestClass requestClass)
    {
        return switch (requestClass) {
            case SUBMISSION -> submissionCompletions;
            case CONTINUATION -> continuationCompletions;
        };
    }

    Executor completions(Lease lease)
    {
        return completions(lease.requestClass);
    }

    Executor submissionCompletions()
    {
        return submissionCompletions;
    }

    Executor continuationCompletions()
    {
        return continuationCompletions;
    }

    int submissionCompletionThreads()
    {
        return submissionCompletionThreads;
    }

    int continuationCompletionThreads()
    {
        return continuationCompletionThreads;
    }

    void shutdown()
    {
        stopping.set(true);
        stopWhenDrained();
    }

    private void release(RequestClass requestClass)
    {
        permitsFor(requestClass).release();
        stopWhenDrained();
    }

    private void stopWhenDrained()
    {
        if (!stopping.get()) {
            return;
        }
        if (submissionPermits.availablePermits() == submissionLimit) {
            submissionCompletions.shutdown();
        }
        if (continuationPermits.availablePermits() == continuationLimit) {
            continuationCompletions.shutdown();
        }
    }

    final class Lease
            implements AutoCloseable
    {
        private final RequestClass requestClass;
        private final long deadlineNanos;
        private final AtomicBoolean closed = new AtomicBoolean();
        private final AtomicBoolean dispatched = new AtomicBoolean();
        private final AtomicBoolean completionManaged = new AtomicBoolean();

        private Lease(RequestClass requestClass, long deadlineNanos)
        {
            this.requestClass = requestClass;
            this.deadlineNanos = deadlineNanos;
        }

        long deadlineNanos()
        {
            return deadlineNanos;
        }

        Duration remaining()
        {
            long remaining = deadlineNanos - System.nanoTime();
            if (remaining <= 0) {
                throw error(504, "Transaction-aware request deadline expired before dispatch");
            }
            return new Duration(remaining, NANOSECONDS);
        }

        void dispatch()
        {
            remaining();
            if (!dispatched.compareAndSet(false, true)) {
                throw new IllegalStateException("A request must not be dispatched twice");
            }
        }

        boolean isDispatched()
        {
            return dispatched.get();
        }

        void manageCompletion()
        {
            completionManaged.set(true);
        }

        boolean isCompletionManaged()
        {
            return completionManaged.get();
        }

        @Override
        public void close()
        {
            if (closed.compareAndSet(false, true)) {
                release(requestClass);
            }
        }
    }
}
