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

import com.google.common.collect.ImmutableListMultimap;
import io.airlift.http.client.HeaderName;
import io.airlift.http.client.HttpClient;
import io.airlift.http.client.Request;
import io.airlift.http.client.StringResponseHandler.StringResponse;
import io.trino.gateway.ha.clustermonitor.ClusterStats;
import io.trino.gateway.ha.clustermonitor.ExternalLoad;
import io.trino.gateway.ha.clustermonitor.TrinoStatus;
import io.trino.gateway.ha.config.DataStoreConfiguration;
import io.trino.gateway.ha.config.HaGatewayConfiguration;
import io.trino.gateway.ha.config.ProxyBackendConfiguration;
import io.trino.gateway.ha.handler.schema.RoutingTargetResponse;
import io.trino.gateway.ha.router.GatewayBackendManager;
import io.trino.gateway.ha.router.RoutingGroupSelector;
import io.trino.gateway.ha.router.RoutingManager;
import io.trino.gateway.ha.router.schema.RoutingSelectorResponse;
import io.trino.gateway.ha.transaction.TransactionStore.Admission;
import io.trino.gateway.ha.transaction.TransactionStore.BackendRef;
import io.trino.gateway.ha.transaction.TransactionStore.ErrorCode;
import io.trino.gateway.ha.transaction.TransactionStore.QueryBinding;
import io.trino.gateway.ha.transaction.TransactionStore.ResponseObservation;
import io.trino.gateway.ha.transaction.TransactionStore.StoreException;
import io.trino.gateway.ha.transaction.TransactionStore.TransactionBinding;
import io.trino.gateway.proxyserver.ProxyResponseHandler.ProxyResponse;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.ws.rs.WebApplicationException;
import org.jdbi.v3.core.Jdbi;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedConstruction;

import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Random;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Handler;
import java.util.logging.LogRecord;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.SoftAssertions.assertSoftly;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class TestTransactionAwarenessService
{
    private static final String QUERY = "20260909_120000_00001_abcde";
    private static final String TRANSACTION = "00000000-0000-0000-0000-000000000001";
    private static final String CONTINUATION = "/v1/statement/executing/" + QUERY + "/capability/1";
    private static final String RESULTS = "{\"id\":\"" + QUERY + "\",\"stats\":{\"state\":\"FINISHED\"}}";
    private static final BackendRef BACKEND = new BackendRef("blue", UUID.randomUUID(), "http://blue.example.test", "http://blue.example.test", "group", "node", "abcde", "group");
    private MockedConstruction<TransactionStore> construction;
    private TransactionStore store;
    private MockedConstruction<PoolStore> poolConstruction;
    private PoolStore pools;
    private TransactionAwarenessService service;
    private HaGatewayConfiguration configuration;
    private GatewayBackendManager backendManager;
    private HttpClient httpClient;
    private RoutingGroupSelector selector;
    private TransactionLifecycleStats lifecycleStats;

    @BeforeEach
    void setup()
    {
        construction = mockConstruction(TransactionStore.class);
        poolConstruction = mockConstruction(PoolStore.class);
        configuration = new HaGatewayConfiguration();
        DataStoreConfiguration database = new DataStoreConfiguration();
        database.setJdbcUrl("jdbc:postgresql://localhost/unused_unit_test_database");
        configuration.setDataStore(database);
        configuration.getTransactionAwareness().setEnabled(true);
        configuration.getTransactionAwareness().getPool().setEnabled(true);
        configuration.getTransactionAwareness().setIdentityKey("synthetic-identity-key-for-adapter-tests");
        configuration.getTransactionAwareness().setAdminToken("synthetic-admin-key-for-adapter-tests");
        backendManager = mock(GatewayBackendManager.class);
        httpClient = mock(HttpClient.class);
        selector = mock(RoutingGroupSelector.class);
        lifecycleStats = new TransactionLifecycleStats();
        service = new TransactionAwarenessService(configuration, mock(Jdbi.class), backendManager, httpClient, selector, lifecycleStats);
        store = construction.constructed().getFirst();
        pools = poolConstruction.constructed().getFirst();
        when(selector.findRoutingDestination(any())).thenReturn(new RoutingSelectorResponse("group"));
        when(pools.routing("group")).thenReturn(new PoolStore.PoolRouting(true, List.of(new PoolStore.Candidate("blue", BACKEND.incarnation(), "blue", BACKEND.url(), "r-1", false)), ""));
        io.trino.gateway.ha.config.ProxyBackendConfiguration backend = new io.trino.gateway.ha.config.ProxyBackendConfiguration();
        backend.setName("blue");
        backend.setRoutingGroup("group");
        backend.setProxyTo(BACKEND.url());
        when(backendManager.getAllBackends()).thenReturn(List.of(backend));
        when(store.getBackend("blue")).thenReturn(Optional.of(BACKEND));
    }

    @AfterEach
    void closeConstruction()
    {
        service.shutdown();
        construction.close();
        poolConstruction.close();
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "{", "{}", "[]", "null", "{\"id\":1,\"stats\":{}}", "{\"id\":\"20260909_120000_00001_abcde\"}", "{\"id\":\"20260909_120000_00001_abcde\",\"stats\":{}} {}"})
    void malformedOrTruncatedResultsCannotSettleAdmission(String body)
    {
        HttpServletRequest request = admitted("POST", "/v1/statement", null, null);
        expectStatus(502, () -> service.recordResponse(request, response(200, body)));
        verifyNoInteractions(store);
        service.requestFailed(request);
        verify(store).markUncertain(any(UUID.class), eq(false));
    }

    @ParameterizedTest
    @ValueSource(strings = {"{}", "{\"state\":null}", "{\"state\":1}", "{\"state\":\"RUNNING\"}", "{\"state\":\"QUEUED\"}", "{\"state\":\"FINISHING\"}", "{\"state\":\"UNKNOWN\"}"})
    void absentContinuationRequiresTerminalQueryState(String stats)
    {
        HttpServletRequest request = admitted("GET", CONTINUATION, QUERY, TRANSACTION);
        String body = "{\"id\":\"" + QUERY + "\",\"stats\":" + stats + "}";
        expectStatus(502, () -> service.recordResponse(request, response(200, body, "X-Trino-Clear-Transaction-Id", "true")));
        verifyNoInteractions(store);
    }

    @ParameterizedTest
    @ValueSource(strings = {"FINISHED", "FAILED"})
    void validTerminalStatesSettleQueryWithoutInferringTransactionClosure(String state)
    {
        HttpServletRequest request = admitted("GET", CONTINUATION, QUERY, TRANSACTION);
        String body = "{\"id\":\"" + QUERY + "\",\"stats\":{\"state\":\"" + state + "\"}}";
        service.recordResponse(request, response(200, body));
        verify(store).recordResponse(admission(request).id(), new ResponseObservation(QUERY, null, false, true, 120));
    }

    @Test
    void unsupportedEncodedResponseCannotSettleAdmission()
    {
        HttpServletRequest request = admitted("GET", CONTINUATION, QUERY, null);
        String body = RESULTS.substring(0, RESULTS.length() - 1) + ",\"data\":{\"encoding\":\"json+zstd\",\"segments\":[]}}";
        expectStatus(502, () -> service.recordResponse(request, response(200, body)));
        verifyNoInteractions(store);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "{\"id\":\"20260909_120000_00001_abcde\",\"stats\":{\"state\":\"FINISHED\"},\"nextUri\":\"http://blue.example.test/v1/statement/executing/20260909_120000_00001_abcde/capability/1\",\"nextUri\":null}",
            "{\"id\":\"20260909_120000_00002_abcde\",\"id\":\"20260909_120000_00001_abcde\",\"stats\":{\"state\":\"FINISHED\"}}",
            "{\"id\":\"20260909_120000_00001_abcde\",\"stats\":null,\"stats\":{\"state\":\"FINISHED\"}}",
            "{\"id\":\"20260909_120000_00001_abcde\",\"stats\":{\"state\":\"FINISHED\"},\"partialCancelUri\":\"http://blue.example.test/v1/statement/executing/partialCancel/20260909_120000_00001_abcde/1/capability/1\",\"partialCancelUri\":null}",
    })
    void duplicateResultFieldsCannotSettleAdmissionOrRecordCapabilities(String body)
    {
        HttpServletRequest request = admitted("GET", CONTINUATION, QUERY, TRANSACTION);
        assertSoftly(softly -> {
            softly.assertThatThrownBy(() -> service.recordResponse(request, response(200, body, "X-Trino-Clear-Transaction-Id", "true")))
                    .isInstanceOfSatisfying(WebApplicationException.class, failure -> assertThat(failure.getResponse().getStatus()).isEqualTo(502));
            softly.assertThatCode(() -> verifyNoInteractions(store)).doesNotThrowAnyException();
        });
    }

    @Test
    void heartbeatSettlesOnlyItsAdmissionWithoutTerminalObservation()
    {
        HttpServletRequest request = admitted("HEAD", CONTINUATION, QUERY, null);
        Admission admission = admission(request);
        ProxyResponse response = response(200, "");
        assertThat(service.recordResponse(request, response)).isSameAs(response);
        verify(store).recordResponse(admission.id(), new ResponseObservation(QUERY, null, false, false, 120));
    }

    @ParameterizedTest
    @ValueSource(strings = {"X-Trino-Started-Transaction-Id", "X-Trino-Clear-Transaction-Id"})
    void heartbeatCannotForwardUnrecordedLifecycleHeaders(String header)
    {
        HttpServletRequest request = admitted("HEAD", CONTINUATION, QUERY, TRANSACTION);
        expectStatus(502, () -> service.recordResponse(request, response(200, "", header, TRANSACTION)));
        verifyNoInteractions(store);
    }

    @Test
    void metadataCannotDeclareResultDeliveryComplete()
    {
        HttpServletRequest request = admitted("GET", "/v1/query/" + QUERY, QUERY, null);
        Admission admission = admission(request);
        ProxyResponse response = response(200, "{\"queryId\":\"" + QUERY + "\",\"state\":\"FINISHED\"}");
        assertThat(service.recordResponse(request, response)).isSameAs(response);
        verify(store).recordResponse(admission.id(), new ResponseObservation(QUERY, null, false, false, 120));
    }

    @Test
    void forgottenExecutingQuerySettlesQueryWithoutClosingTransaction()
    {
        HttpServletRequest request = admitted("GET", CONTINUATION, QUERY, TRANSACTION);
        ProxyResponse forgotten = response(404, "Query not found");
        assertThat(service.recordResponse(request, forgotten)).isSameAs(forgotten);
        verify(store).recordResponse(admission(request).id(), new ResponseObservation(QUERY, null, false, true, 120));
        verify(store, never()).markUncertain(any(), anyBoolean());
        verify(store, never()).rejectAdmission(any());
    }

    @Test
    void failedRequestWhoseResultWasDeliveredCountsAsSuperseded()
    {
        HttpServletRequest request = admitted("GET", CONTINUATION, QUERY, TRANSACTION);
        when(store.markUncertain(admission(request).id(), true)).thenReturn(true);
        service.requestFailed(request);
        assertThat(lifecycleStats.getSupersededAdmissions().getTotalCount()).isEqualTo(1);
        assertThat(lifecycleStats.getMarkUncertainSuccesses().getTotalCount()).isZero();
    }

    @Test
    void failedRecordingOfReceivedResponseIsNeverSuperseded()
    {
        HttpServletRequest request = admitted("GET", CONTINUATION, QUERY, TRANSACTION);
        doThrow(new IllegalStateException("synthetic database outage")).when(store).recordResponse(any(), any());
        expectStatus(503, () -> service.recordResponse(request, response(200, RESULTS)));
        service.requestFailed(request);
        verify(store).markUncertain(admission(request).id(), false);
        verify(store, never()).markUncertain(any(), eq(true));
    }

    @Test
    void sweepCountsSettledAdmissionsAndSurvivesFailures()
    {
        HttpServletRequest request = admitted("GET", CONTINUATION, QUERY, TRANSACTION);
        service.shutdown();
        Admission settled = admission(request);
        when(store.settleSupersededAdmissions(anyInt())).thenReturn(new TransactionStore.SupersededSweep(List.of(settled), 1, Optional.empty())).thenThrow(new IllegalStateException("database unavailable"));
        service.settleSupersededAdmissions();
        service.settleSupersededAdmissions();
        assertThat(lifecycleStats.getSweptSupersededAdmissions().getTotalCount()).isEqualTo(1);
        assertThat(lifecycleStats.getSupersededSweepFailures().getTotalCount()).isEqualTo(1);
    }

    @Test
    void sweepCountsBatchesWithUnsettledAdmissions()
    {
        service.shutdown();
        when(store.settleSupersededAdmissions(anyInt())).thenReturn(new TransactionStore.SupersededSweep(List.of(), 1, Optional.of(new IllegalStateException("lock timeout"))));
        service.settleSupersededAdmissions();
        assertThat(lifecycleStats.getSupersededSweepFailures().getTotalCount()).isEqualTo(1);
    }

    @Test
    void disabledLedgerRetentionDeletesNothing()
    {
        service.shutdown();
        configuration.getTransactionAwareness().setLedgerRetentionDays(0);
        service.purgeSettledLedger();
        verify(store, never()).purgeSettledQueries(anyInt(), anyInt(), any());
        verify(store, never()).purgeRejectedAdmissions(anyInt(), anyInt(), any());
    }

    @Test
    void ledgerRetentionRunsBatchesUntilExhaustedAndCountsRows()
    {
        service.shutdown();
        configuration.getTransactionAwareness().setLedgerRetentionBatchSize(2);
        configuration.getTransactionAwareness().setLedgerRetentionBatchPauseMillis(0);
        TransactionStore.RetentionCursor next = new TransactionStore.RetentionCursor("2026-01-01 00:00:00+00", "q");
        when(store.purgeSettledQueries(7, 2, TransactionStore.RetentionCursor.START)).thenReturn(new TransactionStore.RetentionBatch(2, 2, 5, 1, 1, next));
        when(store.purgeSettledQueries(7, 2, next)).thenReturn(new TransactionStore.RetentionBatch(1, 1, 2, 0, 0, next));
        when(store.purgeRejectedAdmissions(anyInt(), anyInt(), any())).thenReturn(new TransactionStore.RetentionBatch(0, 0, 0, 0, 0, TransactionStore.RetentionCursor.START));
        service.purgeSettledLedger();
        verify(store).purgeSettledQueries(7, 2, TransactionStore.RetentionCursor.START);
        verify(store).purgeSettledQueries(7, 2, next);
        verify(store).purgeRejectedAdmissions(7, 2, TransactionStore.RetentionCursor.START);
        assertThat(lifecycleStats.getLedgerRowsDeleted().getTotalCount()).isEqualTo(12);
    }

    @Test
    void ledgerRetentionFailureIsCountedAndDoesNotEscape()
    {
        service.shutdown();
        when(store.purgeSettledQueries(anyInt(), anyInt(), any())).thenThrow(new IllegalStateException("database unavailable"));
        when(store.purgeRejectedAdmissions(anyInt(), anyInt(), any())).thenReturn(new TransactionStore.RetentionBatch(0, 0, 1, 0, 0, TransactionStore.RetentionCursor.START));
        service.purgeSettledLedger();
        assertThat(lifecycleStats.getLedgerRetentionFailures().getTotalCount()).isEqualTo(1);
        // A failing phase does not starve the other one.
        assertThat(lifecycleStats.getLedgerRowsDeleted().getTotalCount()).isEqualTo(1);
        // The next run retries the same position with a smaller batch.
        service.purgeSettledLedger();
        verify(store).purgeSettledQueries(7, 50, TransactionStore.RetentionCursor.START);
    }

    @ParameterizedTest
    @ValueSource(strings = {CONTINUATION, "/v1/query/" + QUERY, "/v1/query/" + QUERY + "/unknown"})
    void goneResponsesCannotCompleteQuery(String path)
    {
        HttpServletRequest request = admitted("GET", path, QUERY, TRANSACTION);
        service.recordResponse(request, response(410, "Gone"));
        verify(store).markUncertain(admission(request).id(), false);
        verify(store, never()).recordResponse(any(), any());
    }

    @ParameterizedTest
    @ValueSource(strings = {"X-Trino-Started-Transaction-Id", "X-Trino-Clear-Transaction-Id"})
    void goneMetadataWithLifecycleSignalRemainsUncertain(String header)
    {
        HttpServletRequest request = admitted("GET", "/v1/query/" + QUERY, QUERY, TRANSACTION);
        service.recordResponse(request, response(410, "Gone", header, TRANSACTION));
        verify(store).markUncertain(admission(request).id(), false);
        verify(store, never()).recordResponse(any(), any());
    }

    @ParameterizedTest
    @ValueSource(strings = {"X-Trino-Started-Transaction-Id", "X-Trino-Clear-Transaction-Id"})
    void metadataCannotForwardUnrecordedLifecycleHeaders(String header)
    {
        HttpServletRequest request = admitted("GET", "/v1/query/" + QUERY, QUERY, TRANSACTION);
        expectStatus(502, () -> service.recordResponse(request, response(200, "{\"queryId\":\"" + QUERY + "\"}", header, TRANSACTION)));
        verifyNoInteractions(store);
    }

    @Test
    void mismatchedMetadataCannotSettleAnotherQuery()
    {
        HttpServletRequest request = admitted("GET", "/v1/query/" + QUERY, QUERY, null);
        expectStatus(502, () -> service.recordResponse(request, response(200, "{\"queryId\":\"20260909_120000_00002_abcde\"}")));
        verifyNoInteractions(store);
    }

    @Test
    void replayedStartCannotReExposeClosedTransaction()
    {
        HttpServletRequest request = admitted("GET", CONTINUATION, QUERY, null);
        Admission admission = admission(request);
        when(store.getTransaction(TRANSACTION)).thenReturn(Optional.of(new TransactionBinding(TRANSACTION, "owner", BACKEND, QUERY, "CLOSED")));
        expectStatus(409, () -> service.recordResponse(request, response(200, RESULTS, "X-Trino-Started-Transaction-Id", TRANSACTION)));
        verify(store).recordResponse(admission.id(), new ResponseObservation(QUERY, TRANSACTION, false, true, 120));
    }

    @Test
    void clearHeaderUsesProtocolPresenceRatherThanBooleanParsing()
    {
        HttpServletRequest request = admitted("GET", CONTINUATION, QUERY, TRANSACTION);
        Admission admission = admission(request);
        service.recordResponse(request, response(200, RESULTS, "X-Trino-Clear-Transaction-Id", "false"));
        verify(store).recordResponse(admission.id(), new ResponseObservation(QUERY, null, true, true, 120));
    }

    @ParameterizedTest
    @ValueSource(strings = {"X-Trino-Started-Transaction-Id", "X-Trino-Clear-Transaction-Id"})
    void duplicateOrEmptyLifecycleHeadersCannotSettleAdmission(String header)
    {
        HttpServletRequest request = admitted("GET", CONTINUATION, QUERY, TRANSACTION);
        expectStatus(502, () -> service.recordResponse(request, response(200, RESULTS, header, TRANSACTION, header, TRANSACTION)));
        expectStatus(502, () -> service.recordResponse(request, response(200, RESULTS, header, "")));
        verifyNoInteractions(store);
    }

    @Test
    void malformedAndContradictoryLifecycleHeadersCannotSettleAdmission()
    {
        HttpServletRequest request = admitted("GET", CONTINUATION, QUERY, TRANSACTION);
        expectStatus(502, () -> service.recordResponse(request, response(200, RESULTS, "X-Trino-Started-Transaction-Id", "not-a-uuid")));
        expectStatus(502, () -> service.recordResponse(request, response(200, RESULTS, "X-Trino-Started-Transaction-Id", TRANSACTION, "X-Trino-Clear-Transaction-Id", "true")));
        verifyNoInteractions(store);
    }

    @ParameterizedTest
    @ValueSource(ints = {400, 409, 429, 500, 503})
    void unprovenNonSuccessResponsesRemainUncertain(int status)
    {
        HttpServletRequest request = admitted("DELETE", CONTINUATION, QUERY, null);
        Admission admission = admission(request);
        ProxyResponse response = response(status, "upstream outcome unavailable");
        assertThat(service.recordResponse(request, response)).isSameAs(response);
        verify(store).markUncertain(admission.id(), false);
        verify(store, never()).rejectAdmission(any());
        verify(store, never()).recordResponse(any(), any());
    }

    @Test
    void uncertaintyPersistenceFailureIsCountedWithoutChangingFailureHandling()
    {
        HttpServletRequest request = admitted("GET", CONTINUATION, QUERY, null);
        doThrow(new IllegalStateException("private database connection detail")).when(store).markUncertain(any(), anyBoolean());
        expectStatus(503, () -> service.recordResponse(request, response(503, "private upstream detail")));
        assertThat(lifecycleStats.getMarkUncertainFailures().getTotalCount()).isEqualTo(1);
        assertThat(lifecycleStats.getMarkUncertainSuccesses().getTotalCount()).isZero();
        service.requestFailed(request);
        assertThat(lifecycleStats.getMarkUncertainFailures().getTotalCount()).isEqualTo(2);
    }

    @ParameterizedTest
    @ValueSource(ints = {401, 403})
    void authenticationRejectionWithoutLifecycleSignalSettlesOnlyAdmission(int status)
    {
        HttpServletRequest request = admitted("POST", "/v1/statement", null, null);
        Admission admission = admission(request);
        service.recordResponse(request, response(status, "authentication rejected"));
        verify(store).rejectAdmission(admission.id());
        verify(store, never()).recordResponse(any(), any());
    }

    @ParameterizedTest
    @ValueSource(strings = {"HEAD", "DELETE"})
    void rejectedCapabilitySettlesTransportWithoutCompletingQuery(String method)
    {
        HttpServletRequest request = admitted(method, CONTINUATION, QUERY, TRANSACTION);
        Admission admission = admission(request);
        ProxyResponse rejected = response(404, "Query not found");
        assertThat(service.recordResponse(request, rejected)).isSameAs(rejected);
        verify(store).rejectAdmission(admission.id());
        verify(store, never()).markUncertain(any(), anyBoolean());
        verify(store, never()).recordResponse(any(), any());
    }

    @Test
    void executingNotFoundEmitsSafeDiagnostic()
    {
        var messages = new CopyOnWriteArrayList<String>();
        Handler handler = new Handler()
        {
            @Override
            public void publish(LogRecord record)
            {
                messages.add(record.getMessage());
            }

            @Override
            public void flush() {}

            @Override
            public void close() {}
        };
        var logger = java.util.logging.Logger.getLogger("io.trino.gateway.ha.transaction.TransactionLifecycleStats");
        logger.addHandler(handler);
        try {
            HttpServletRequest request = admitted("GET", CONTINUATION, QUERY, TRANSACTION);
            service.recordResponse(request, response(404, "sensitive upstream body"));
            assertThat(lifecycleStats.getExecutingNotFoundResponses().getTotalCount()).isEqualTo(1);
            assertThat(messages).anySatisfy(message -> assertThat(message)
                    .contains("reason=EXECUTING_RESULT_NOT_FOUND", "query=" + QUERY)
                    .doesNotContain("capability", TRANSACTION, "sensitive upstream body", "http://"));
        }
        finally {
            logger.removeHandler(handler);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "/v1/statement/queued/" + QUERY + "/capability/1",
            "/v1/statement/executing/partialCancel/" + QUERY + "/1/capability/1",
            "/v1/query/" + QUERY,
            CONTINUATION + "/extra",
    })
    void notFoundOutsideExactExecutingCapabilityCannotCompleteQuery(String path)
    {
        HttpServletRequest request = admitted("GET", path, QUERY, TRANSACTION);
        service.recordResponse(request, response(404, "Query not found"));
        verify(store).rejectAdmission(admission(request).id());
        verify(store, never()).recordResponse(any(), any());
    }

    @ParameterizedTest
    @ValueSource(strings = {CONTINUATION, "/v1/statement/queued/" + QUERY + "/capability/1", "/v1/query/" + QUERY})
    void acknowledgedWholeQueryCancellationCompletesQueryWithoutClosingTransaction(String path)
    {
        HttpServletRequest request = admitted("DELETE", path, QUERY, TRANSACTION);
        Admission admission = admission(request);
        ProxyResponse acknowledged = response(204, "");
        assertThat(service.recordResponse(request, acknowledged)).isSameAs(acknowledged);
        verify(store).recordResponse(admission.id(), new ResponseObservation(QUERY, null, false, true, 120));
        verify(store, never()).rejectAdmission(any());
        verify(store, never()).markUncertain(any(), anyBoolean());
    }

    @ParameterizedTest
    @ValueSource(strings = {"/v1/statement/executing/partialCancel/" + QUERY + "/1/capability/1", "/v1/query/" + QUERY + "/unknown", CONTINUATION + "/extra"})
    void acknowledgedPartialOrUnrecognizedCancellationSettlesOnlyTransport(String path)
    {
        HttpServletRequest request = admitted("DELETE", path, QUERY, TRANSACTION);
        Admission admission = admission(request);
        ProxyResponse acknowledged = response(204, "");
        assertThat(service.recordResponse(request, acknowledged)).isSameAs(acknowledged);
        verify(store).rejectAdmission(admission.id());
        verify(store, never()).markUncertain(any(), anyBoolean());
        verify(store, never()).recordResponse(any(), any());
    }

    @ParameterizedTest
    @ValueSource(strings = {"POST", "GET", "HEAD"})
    void nonCancellationNoContentRemainsUncertain(String method)
    {
        HttpServletRequest request = admitted(method, method.equals("POST") ? "/v1/statement" : CONTINUATION, method.equals("POST") ? null : QUERY, TRANSACTION);
        service.recordResponse(request, response(204, ""));
        verify(store).markUncertain(admission(request).id(), false);
        verify(store, never()).rejectAdmission(any());
        verify(store, never()).recordResponse(any(), any());
    }

    @ParameterizedTest
    @ValueSource(strings = {"X-Trino-Started-Transaction-Id", "X-Trino-Clear-Transaction-Id"})
    void cancellationAcknowledgementWithLifecycleSignalRemainsUncertain(String header)
    {
        HttpServletRequest request = admitted("DELETE", CONTINUATION, QUERY, TRANSACTION);
        service.recordResponse(request, response(204, "", header, TRANSACTION));
        verify(store).markUncertain(admission(request).id(), false);
        verify(store, never()).rejectAdmission(any());
        verify(store, never()).recordResponse(any(), any());
    }

    @ParameterizedTest
    @ValueSource(strings = {"GET", "HEAD", "DELETE"})
    void rejectedCapabilityWithLifecycleSignalRemainsUncertain(String method)
    {
        HttpServletRequest request = admitted(method, CONTINUATION, QUERY, TRANSACTION);
        Admission admission = admission(request);
        service.recordResponse(request, response(404, "Query not found", "X-Trino-Started-Transaction-Id", TRANSACTION));
        verify(store).markUncertain(admission.id(), false);
        verify(store, never()).rejectAdmission(any());
        verify(store, never()).recordResponse(any(), any());
    }

    @Test
    void statementNotFoundRemainsUncertain()
    {
        HttpServletRequest request = admitted("POST", "/v1/statement", null, null);
        Admission admission = admission(request);
        service.recordResponse(request, response(404, "Query not found"));
        verify(store).markUncertain(admission.id(), false);
        verify(store, never()).rejectAdmission(any());
    }

    @Test
    void persistenceFailureCannotExposeTheBackendResponse()
    {
        HttpServletRequest request = admitted("POST", "/v1/statement", null, null);
        Admission admission = admission(request);
        doThrow(new IllegalStateException("synthetic database outage")).when(store).recordResponse(any(), any());
        expectStatus(503, () -> service.recordResponse(request, response(200, RESULTS)));
        service.requestFailed(request);
        verify(store).markUncertain(admission.id(), false);
        verifyNoInteractions(selector, backendManager, httpClient);
    }

    @ParameterizedTest
    @ValueSource(strings = {"/v1/statement/", "/v1/statement;parameter", "/v1/./statement", "/v1/%73tatement", "/ui/api/statement"})
    void noncanonicalSubmissionCannotBypassAdmission(String path)
    {
        HttpServletRequest request = request("POST", path, Map.of());
        expectStatus(400, () -> service.resolve(request));
        verifyNoInteractions(store, selector, backendManager, httpClient);
    }

    @ParameterizedTest
    @ValueSource(strings = {"GET", "HEAD", "DELETE"})
    void noncanonicalContinuationCannotFallThroughToOrdinaryRouting(String method)
    {
        for (String path : List.of(
                "/v1/statement;parameter/executing/" + QUERY + "/capability/1",
                "/v1/%73tatement/executing/" + QUERY + "/capability/1",
                "/v1/./statement/executing/" + QUERY + "/capability/1",
                "/v1/other/../statement/executing/" + QUERY + "/capability/1",
                "/v1//statement/executing/" + QUERY + "/capability/1",
                "/v1\\statement/executing/" + QUERY + "/capability/1",
                "/v1/query;parameter/" + QUERY,
                "/v1/%71uery/" + QUERY,
                "/v1/./query/" + QUERY,
                "/v1//query/" + QUERY)) {
            HttpServletRequest request = request(method, path, Map.of());
            expectStatus(400, () -> service.resolve(
                    request));
        }
        verifyNoInteractions(store, selector, backendManager, httpClient);
    }

    @ParameterizedTest
    @ValueSource(strings = {"X-Trino-Query-Data-Encoding", "x-trino-query-data-encoding", "X-TRINO-QUERY-DATA-ENCODING"})
    void inlineNegotiationRemovesAdvertisementOnlyFromForwardedRequest(String header)
    {
        String basic = "Basic " + Base64.getEncoder().encodeToString("alice:synthetic-password".getBytes(UTF_8));
        HttpServletRequest request = request("POST", "/v1/statement", Map.of("Authorization", List.of(basic), header, List.of("json+zstd,json+lz4,json")));
        Admission admission = new Admission(UUID.randomUUID(), BACKEND, "owner", null, null);
        when(selector.findRoutingDestination(request)).thenReturn(new RoutingSelectorResponse("group"));
        when(store.admitPooledMember(eq("group"), eq("blue"), anyString(), any())).thenReturn(admission);
        StringResponse process = mock(StringResponse.class);
        when(process.getStatusCode()).thenReturn(200);
        when(process.getBody()).thenReturn("{\"coordinator\":true,\"starting\":false,\"nodeId\":\"node\",\"coordinatorId\":\"abcde\"}");
        when(httpClient.execute(any(), any())).thenReturn(process);
        RoutingTargetResponse resolved = service.resolve(request);
        HttpServletRequest forwarded = resolved.modifiedRequest();
        assertThat(forwarded.getHeader(header)).isNull();
        assertThat(Collections.list(forwarded.getHeaders(header))).isEmpty();
        assertThat(Collections.list(forwarded.getHeaderNames())).noneMatch(name -> name.equalsIgnoreCase(header));
        assertThat(request.getHeader(header)).isEqualTo("json+zstd,json+lz4,json");
        assertThat(forwarded.getHeader("Authorization")).isEqualTo(basic);
        assertThat(admission(forwarded)).isEqualTo(admission);
        service.recordResponse(forwarded, response(200, RESULTS));
        verify(store).recordResponse(admission.id(), new ResponseObservation(QUERY, null, false, true, 120));
    }

    @Test
    void disabledFeatureCanConstructAServiceWithoutPooledSecrets()
    {
        configuration.getTransactionAwareness().setEnabled(false);
        configuration.getTransactionAwareness().getPool().setEnabled(false);
        configuration.getTransactionAwareness().setIdentityKey(null);
        configuration.getTransactionAwareness().setAdminToken(null);
        TransactionAwarenessService disabled = new TransactionAwarenessService(configuration, mock(Jdbi.class), backendManager, httpClient, selector, lifecycleStats);
        try {
            assertThat(disabled.isEnabled()).isFalse();
            expectStatus(404, () -> disabled.resolve(request("POST", "/v1/statement", Map.of())));
        }
        finally {
            disabled.shutdown();
        }
    }

    @Test
    void canonicalPathDoesNotRejectEncodedQueryParameters()
    {
        configureKnownQuery();
        HttpServletRequest request = request("GET", "/v1/info", Map.of());
        when(request.getQueryString()).thenReturn("example=%2Fpath%3Bvalue&dot=../segment");
        RoutingTargetResponse result = service.resolve(request);
        assertThat(result.routingDestination().clusterHost()).isEqualTo(BACKEND.url());
        assertThat(result.routingDestination().clusterUri().getRawQuery()).isEqualTo(request.getQueryString());
        verify(store, never()).admitPooledMember(anyString(), anyString(), anyString(), any());
    }

    @ParameterizedTest
    @ValueSource(strings = {"GET", "HEAD", "DELETE"})
    void queryIdWithoutCapabilityRequiresCredentials(String method)
    {
        configureKnownQuery();
        HttpServletRequest request = request(method, "/v1/query/" + QUERY, Map.of());
        expectStatus(401, () -> service.resolve(
                request));
        verify(store, never()).admitQuery(anyString(), any(), any(), any());
        verifyNoInteractions(httpClient);
    }

    @ParameterizedTest
    @ValueSource(strings = {"GET", "HEAD", "DELETE"})
    void resultCapabilityStillSupportsHeaderlessContinuation(String method)
    {
        Admission admission = configureKnownQuery();
        HttpServletRequest request = request(method, CONTINUATION, Map.of());
        RoutingTargetResponse response = service.resolve(
                request);
        assertThat(admission(response.modifiedRequest())).isEqualTo(admission);
        assertThat(response.routingDestination().clusterHost()).isEqualTo(BACKEND.url());
        verify(store).admitQuery(QUERY, Optional.of("owner"), Optional.empty(), Optional.of(TransactionAwarenessService.capabilityHash(CONTINUATION)));
    }

    @ParameterizedTest
    @ValueSource(strings = {"GET", "HEAD", "DELETE"})
    void unadvertisedCapabilityCannotReachBackend(String method)
    {
        configureKnownQuery();
        String forged = CONTINUATION.replace("capability", "forged");
        when(store.admitQuery(eq(QUERY), any(), any(), eq(Optional.of(TransactionAwarenessService.capabilityHash(forged)))))
                .thenThrow(new StoreException(ErrorCode.NOT_FOUND, "Unknown capability"));
        HttpServletRequest request = request(method, forged, Map.of());
        expectStatus(404, () -> service.resolve(
                request));
        assertThat(admission(request)).isNull();
        verify(store, never()).admitQuery(anyString(), any(), any());
        verify(store, never()).admitQuery(anyString(), any(), any(), eq(Optional.empty()));
        verifyNoInteractions(httpClient, backendManager);
    }

    @ParameterizedTest
    @ValueSource(strings = {"GET", "HEAD", "DELETE"})
    void validCapabilityPreservesOriginalPathAndQueryParameters(String method)
    {
        configureKnownQuery();
        HttpServletRequest request = request(method, CONTINUATION, Map.of());
        when(request.getQueryString()).thenReturn("maxWait=1s&example=%2Fencoded");
        RoutingTargetResponse resolved = service.resolve(
                request);
        assertThat(resolved.modifiedRequest().getRequestURI()).isEqualTo(CONTINUATION);
        assertThat(resolved.modifiedRequest().getQueryString()).isEqualTo(request.getQueryString());
        assertThat(resolved.routingDestination().clusterUri().getRawPath()).isEqualTo(CONTINUATION);
        assertThat(resolved.routingDestination().clusterUri().getRawQuery()).isEqualTo(request.getQueryString());
        verify(store).admitQuery(QUERY, Optional.of("owner"), Optional.empty(), Optional.of(TransactionAwarenessService.capabilityHash(CONTINUATION)));
    }

    @ParameterizedTest
    @ValueSource(strings = {"GET", "HEAD", "DELETE"})
    void authenticatedMetadataUsesOwnerWithoutResultCapability(String method)
    {
        configureKnownQuery();
        String basic = "Basic " + Base64.getEncoder().encodeToString("alice:synthetic-password".getBytes(UTF_8));
        HttpServletRequest request = request(method, "/v1/query/" + QUERY, Map.of("Authorization", List.of(basic)));
        String owner = new TransactionIdentity(configuration.getTransactionAwareness().getIdentityKey()).owner(request);
        when(store.getQuery(QUERY)).thenReturn(Optional.of(new QueryBinding(QUERY, owner, BACKEND, null, false)));
        service.resolve(request);
        verify(store).admitQuery(QUERY, Optional.of(owner), Optional.empty(), Optional.empty());
    }

    @Test
    void capabilityHashMatchesCanonicalRawPathSha256()
    {
        assertThat(TransactionAwarenessService.capabilityHash(CONTINUATION)).isEqualTo("528710e9ad15ed24ba4252d2c744d8fbe2c3818700e5f0d791237d355154bcb6");
    }

    @Test
    void advertisedNextAndPartialCancelCapabilitiesShareAtomicObservation()
    {
        HttpServletRequest request = admitted("GET", CONTINUATION, QUERY, null);
        String next = CONTINUATION.replace("/1", "/2");
        String cancel = "/v1/statement/executing/partialCancel/" + QUERY + "/1/capability/1";
        String body = RESULTS.substring(0, RESULTS.length() - 1) + ",\"nextUri\":\"https://gateway.example.test" + next + "?maxWait=1s\",\"partialCancelUri\":\"http://blue.example.test" + cancel + "\"}";
        ProxyResponse response = response(200, body);
        assertThat(service.recordResponse(request, response)).isSameAs(response);
        assertThat(response.body()).isEqualTo(body);
        verify(store).recordResponse(admission(request).id(), new ResponseObservation(
                QUERY,
                null,
                false,
                false,
                120,
                List.of(TransactionAwarenessService.capabilityHash(next), TransactionAwarenessService.capabilityHash(cancel))));
    }

    @ParameterizedTest
    @ValueSource(strings = {"nextUri", "partialCancelUri"})
    void invalidAdvertisedCapabilityCannotSettleAnyLifecycle(String field)
    {
        HttpServletRequest request = admitted("GET", CONTINUATION, QUERY, TRANSACTION);
        for (String uri : List.of(
                "http://blue.example.test" + CONTINUATION.replace(QUERY, "20260909_120000_00002_abcde"),
                "http://blue.example.test" + CONTINUATION.replace("statement", "%73tatement"),
                "http://blue.example.test" + CONTINUATION.replace("/executing/", "/./executing/"),
                "http://blue.example.test" + CONTINUATION + "#fragment",
                "http://user@blue.example.test" + CONTINUATION,
                "ftp://blue.example.test" + CONTINUATION,
                CONTINUATION,
                "http://[invalid")) {
            String body = RESULTS.substring(0, RESULTS.length() - 1) + ",\"" + field + "\":\"" + uri + "\"}";
            expectStatus(502, () -> service.recordResponse(request, response(200, body, "X-Trino-Clear-Transaction-Id", "true")));
        }
        verifyNoInteractions(store);
    }

    @Test
    void malformedPartialCapabilityCannotPartiallyRecordValidNextCapability()
    {
        HttpServletRequest request = admitted("GET", CONTINUATION, QUERY, null);
        String body = RESULTS.substring(0, RESULTS.length() - 1) + ",\"nextUri\":\"http://blue.example.test" + CONTINUATION + "\",\"partialCancelUri\":42}";
        expectStatus(502, () -> service.recordResponse(request, response(200, body)));
        verifyNoInteractions(store);
    }

    private Admission configureKnownQuery()
    {
        Admission admission = new Admission(UUID.randomUUID(), BACKEND, "owner", null, QUERY);
        when(store.getQuery(QUERY)).thenReturn(Optional.of(new QueryBinding(QUERY, "owner", BACKEND, null, false)));
        when(store.admitQuery(eq(QUERY), any(), any(), any())).thenReturn(admission);
        StringResponse process = mock(StringResponse.class);
        when(process.getStatusCode()).thenReturn(200);
        when(process.getBody()).thenReturn("{\"coordinator\":true,\"starting\":false,\"nodeId\":\"node\",\"coordinatorId\":\"abcde\"}");
        when(httpClient.execute(any(), any())).thenReturn(process);
        return admission;
    }

    @Test
    void overloadIsRejectedBeforeDurableAdmissionOrProbe()
    {
        configureKnownQuery();
        int continuationLimit = configuration.getTransactionAwareness().effectiveMaxInFlightContinuations();
        for (int index = 0; index < continuationLimit; index++) {
            service.resolve(request("GET", CONTINUATION, Map.of()));
        }
        expectStatus(503, () -> service.resolve(
                request("HEAD", CONTINUATION, Map.of())));
        verify(store, times(continuationLimit)).admitQuery(anyString(), any(), any(), any());
        verify(httpClient, times(continuationLimit)).execute(any(), any());
    }

    @Test
    void exhaustingSubmissionsStillAllowsContinuationsAndCancellations()
    {
        service.shutdown();
        configuration.getTransactionAwareness().setMaxInFlightRequests(2);
        configuration.getTransactionAwareness().setMaxInFlightContinuations(4);
        configuration.getTransactionAwareness().setCompletionThreads(2);
        service = new TransactionAwarenessService(configuration, mock(Jdbi.class), backendManager, httpClient, selector, lifecycleStats);
        store = construction.constructed().getLast();
        pools = poolConstruction.constructed().getLast();
        when(pools.routing("group")).thenReturn(new PoolStore.PoolRouting(true, List.of(new PoolStore.Candidate("blue", BACKEND.incarnation(), "blue", BACKEND.url(), "r-1", false)), ""));
        when(store.admitPooledMember(eq("group"), eq("blue"), anyString(), any()))
                .thenAnswer(_ -> new Admission(UUID.randomUUID(), BACKEND, "owner", null, null));
        configureKnownQuery();

        String basic = "Basic " + Base64.getEncoder().encodeToString("alice:synthetic-password".getBytes(UTF_8));
        // Exhaust all submission permits with POST /v1/statement requests.
        RoutingTargetResponse firstSub = service.resolve(request("POST", "/v1/statement", Map.of("Authorization", List.of(basic))));
        RoutingTargetResponse secondSub = service.resolve(request("POST", "/v1/statement", Map.of("Authorization", List.of(basic))));
        expectStatus(503, () -> service.resolve(request("POST", "/v1/statement", Map.of("Authorization", List.of(basic)))));

        // Existing query GET polls, HEAD heartbeats, and DELETE cancellations MUST STILL SUCCEED!
        RoutingTargetResponse getPoll = service.resolve(request("GET", CONTINUATION, Map.of()));
        RoutingTargetResponse headBeat = service.resolve(request("HEAD", CONTINUATION, Map.of()));
        RoutingTargetResponse deleteCancel = service.resolve(request("DELETE", CONTINUATION, Map.of()));
        assertThat(getPoll.routingDestination().clusterHost()).isEqualTo(BACKEND.url());
        assertThat(headBeat.routingDestination().clusterHost()).isEqualTo(BACKEND.url());
        assertThat(deleteCancel.routingDestination().clusterHost()).isEqualTo(BACKEND.url());

        // Release everything cleanly.
        service.completeRequest(firstSub.modifiedRequest());
        service.completeRequest(secondSub.modifiedRequest());
        service.completeRequest(getPoll.modifiedRequest());
        service.completeRequest(headBeat.modifiedRequest());
        service.completeRequest(deleteCancel.modifiedRequest());
        // After submissions release, new POST submissions succeed again.
        RoutingTargetResponse thirdSub = service.resolve(request("POST", "/v1/statement", Map.of("Authorization", List.of(basic))));
        assertThat(thirdSub.routingDestination().clusterHost()).isEqualTo(BACKEND.url());
        service.completeRequest(thirdSub.modifiedRequest());
    }

    @Test
    void normalizedLeastLoadedRoutingNeverMissesIdleCellAndSpreadsBurstsByWorkerCount()
    {
        service.shutdown();
        configuration.getRouting().setLoadAwarePooledRoutingEnabled(true);
        configuration.getMonitor().setTaskDelay(new io.airlift.units.Duration(5, java.util.concurrent.TimeUnit.SECONDS));
        service = new TransactionAwarenessService(configuration, mock(Jdbi.class), backendManager, httpClient, selector, lifecycleStats);
        store = construction.constructed().getLast();
        pools = poolConstruction.constructed().getLast();
        RoutingManager routingManager = mock(RoutingManager.class);
        service.setRoutingManager(routingManager);
        service.setRandom(new Random(42));
        AtomicLong clockNanos = new AtomicLong(1_000_000_000L);
        service.setNanoTime(clockNanos::get);

        List<String> names = List.of("cell-1", "cell-2", "cell-3", "cell-4", "cell-5");
        Map<String, BackendRef> refs = new HashMap<>();
        List<PoolStore.Candidate> candidates = new java.util.ArrayList<>();
        List<ProxyBackendConfiguration> registered = new java.util.ArrayList<>();
        for (String name : names) {
            UUID inc = UUID.randomUUID();
            String url = "http://" + name + ".example.test";
            BackendRef ref = new BackendRef(name, inc, url, url, "group", "node-" + name, "abcde", "group");
            refs.put(name, ref);
            candidates.add(new PoolStore.Candidate(name, inc, name, url, "r-1", false));
            ProxyBackendConfiguration b = new ProxyBackendConfiguration();
            b.setName(name);
            b.setRoutingGroup("group");
            b.setProxyTo(url);
            registered.add(b);
            when(routingManager.getBackEndHealth(name)).thenReturn(Optional.of(TrinoStatus.HEALTHY));
            when(store.admitPooledMember(eq("group"), eq(name), anyString(), any()))
                    .thenAnswer(_ -> new Admission(UUID.randomUUID(), ref, "owner", null, null));
        }
        when(pools.routing("group")).thenReturn(new PoolStore.PoolRouting(true, candidates, ""));
        when(backendManager.getAllBackends()).thenReturn(registered);
        when(httpClient.execute(any(), any())).thenAnswer(call -> {
            Request probe = call.getArgument(0);
            String host = probe.getUri().getHost();
            String name = host.substring(0, host.indexOf('.'));
            StringResponse response = mock(StringResponse.class);
            when(response.getStatusCode()).thenReturn(200);
            when(response.getBody()).thenReturn("{\"coordinator\":true,\"starting\":false,\"nodeId\":\"node-" + name + "\",\"coordinatorId\":\"abcde\"}");
            return response;
        });

        String basic = "Basic " + Base64.getEncoder().encodeToString("alice:synthetic-password".getBytes(UTF_8));
        // Scenario 1: 4 cells busy (4 running / 4 workers = 1.0), 1 cell idle (0 / 4 = 0.0).
        // With decay between arrivals, every single arrival picks the idle cell (0% miss rate).
        for (String name : names) {
            int running = name.equals("cell-3") ? 0 : 4;
            when(routingManager.getClusterStats(name)).thenReturn(Optional.of(ClusterStats.builder(name)
                    .trinoStatus(TrinoStatus.HEALTHY)
                    .externalLoad(Optional.of(new ExternalLoad(OptionalInt.of(0), OptionalInt.of(running), OptionalLong.empty(), OptionalLong.empty(), OptionalInt.of(4))))
                    .build()));
        }
        for (int i = 0; i < 50; i++) {
            clockNanos.addAndGet(java.util.concurrent.TimeUnit.SECONDS.toNanos(60));
            RoutingTargetResponse res = service.resolve(request("POST", "/v1/statement", Map.of("Authorization", List.of(basic))));
            assertThat(res.routingDestination().clusterHost()).isEqualTo("http://cell-3.example.test");
            service.completeRequest(res.modifiedRequest());
        }

        // Scenario 2: All 5 cells idle (0 / 4 workers). A concurrent burst of 20 queries at the same instant
        // spreads evenly (exactly 4 queries per cell, zero herding).
        clockNanos.addAndGet(java.util.concurrent.TimeUnit.SECONDS.toNanos(120));
        for (String name : names) {
            when(routingManager.getClusterStats(name)).thenReturn(Optional.of(ClusterStats.builder(name)
                    .trinoStatus(TrinoStatus.HEALTHY)
                    .externalLoad(Optional.of(new ExternalLoad(OptionalInt.of(0), OptionalInt.of(0), OptionalLong.empty(), OptionalLong.empty(), OptionalInt.of(4))))
                    .build()));
        }
        Map<String, Integer> burst = new HashMap<>();
        for (int i = 0; i < 20; i++) {
            RoutingTargetResponse res = service.resolve(request("POST", "/v1/statement", Map.of("Authorization", List.of(basic))));
            burst.merge(res.routingDestination().clusterHost(), 1, Integer::sum);
            service.completeRequest(res.modifiedRequest());
        }
        assertThat(burst.values()).containsExactlyInAnyOrder(4, 4, 4, 4, 4);

        // Scenario 3: Asymmetric worker counts (cell-1 has 8 workers, cell-2 has 4 workers, cells 3-5 unhealthy).
        // Under a burst of 12 queries, cell-1 (8w) absorbs 8 and cell-2 (4w) absorbs 4.
        clockNanos.addAndGet(java.util.concurrent.TimeUnit.SECONDS.toNanos(120));
        when(routingManager.getBackEndHealth("cell-3")).thenReturn(Optional.of(TrinoStatus.UNHEALTHY));
        when(routingManager.getBackEndHealth("cell-4")).thenReturn(Optional.of(TrinoStatus.UNHEALTHY));
        when(routingManager.getBackEndHealth("cell-5")).thenReturn(Optional.of(TrinoStatus.UNHEALTHY));
        when(routingManager.getClusterStats("cell-1")).thenReturn(Optional.of(ClusterStats.builder("cell-1")
                .trinoStatus(TrinoStatus.HEALTHY)
                .externalLoad(Optional.of(new ExternalLoad(OptionalInt.of(0), OptionalInt.of(0), OptionalLong.empty(), OptionalLong.empty(), OptionalInt.of(8))))
                .build()));
        when(routingManager.getClusterStats("cell-2")).thenReturn(Optional.of(ClusterStats.builder("cell-2")
                .trinoStatus(TrinoStatus.HEALTHY)
                .externalLoad(Optional.of(new ExternalLoad(OptionalInt.of(0), OptionalInt.of(0), OptionalLong.empty(), OptionalLong.empty(), OptionalInt.of(4))))
                .build()));
        Map<String, Integer> weighted = new HashMap<>();
        for (int i = 0; i < 12; i++) {
            RoutingTargetResponse res = service.resolve(request("POST", "/v1/statement", Map.of("Authorization", List.of(basic))));
            weighted.merge(res.routingDestination().clusterHost(), 1, Integer::sum);
            service.completeRequest(res.modifiedRequest());
        }
        assertThat(weighted.get("http://cell-1.example.test")).isEqualTo(8);
        assertThat(weighted.get("http://cell-2.example.test")).isEqualTo(4);
    }

    @Test
    void processProbeHasAnExplicitBoundedRequestTimeout()
    {
        configureKnownQuery();
        service.resolve(request("GET", CONTINUATION, Map.of()));
        org.mockito.ArgumentCaptor<Request> probe = org.mockito.ArgumentCaptor.forClass(Request.class);
        verify(httpClient).execute(probe.capture(), any());
        assertThat(probe.getValue().getRequestTimeout()).isPresent();
        assertThat(probe.getValue().getRequestTimeout().orElseThrow().toMillis()).isBetween(1L, 5000L);
    }

    @ParameterizedTest
    @ValueSource(strings = {"GET", "HEAD", "DELETE"})
    void rejectedAdmissionsReleaseCapacityForEveryContinuationMethod(String method)
    {
        configureKnownQuery();
        for (int index = 0; index < 32; index++) {
            RoutingTargetResponse result = service.resolve(
                    request(method, CONTINUATION, Map.of()));
            service.requestRejectedBeforeDispatch(result.modifiedRequest());
        }
        verify(store, times(32)).rejectAdmission(any());
    }

    @Test
    void failedProcessProbesDoNotLeakAdmissionCapacity()
    {
        configureKnownQuery();
        when(httpClient.execute(any(), any())).thenThrow(new IllegalStateException("synthetic probe failure"));
        for (int index = 0; index < 32; index++) {
            expectStatus(503, () -> service.resolve(
                    request("GET", CONTINUATION, Map.of())));
        }
        verify(store, times(32)).admitQuery(anyString(), any(), any(), any());
        verify(store, times(32)).rejectAdmission(any());
    }

    @Test
    void unexpectedRoutingFailureHasSafeClassificationWithoutExceptionDetails()
    {
        when(store.getTransaction(TRANSACTION)).thenThrow(new IllegalStateException("private connection string and credentials"));
        assertThatThrownBy(() -> service.transaction(TRANSACTION)).isInstanceOfSatisfying(
                WebApplicationException.class,
                failure -> {
                    assertThat(failure.getResponse().getStatus()).isEqualTo(503);
                    assertThat(failure.getResponse().getHeaderString("X-Trino-Gateway-Error")).isEqualTo("ROUTING_STATE_UNAVAILABLE");
                    assertThat(failure.getResponse().getEntity().toString()).doesNotContain("private", "connection string", "credentials");
                });
    }

    @Test
    void rejectedRoutingStateHasItsOwnSafeClassification()
    {
        when(store.getTransaction(TRANSACTION)).thenThrow(new StoreException(ErrorCode.NOT_ACTIVE, "private backend name"));
        assertThatThrownBy(() -> service.transaction(TRANSACTION)).isInstanceOfSatisfying(
                WebApplicationException.class,
                failure -> {
                    assertThat(failure.getResponse().getStatus()).isEqualTo(503);
                    assertThat(failure.getResponse().getHeaderString("X-Trino-Gateway-Error")).isEqualTo("ROUTING_STATE_NOT_ACTIVE");
                    assertThat(failure.getResponse().getEntity().toString()).doesNotContain("private");
                });
    }

    @Test
    void deadlineThatExpiresDuringProbeRejectsKnownAdmissionBeforeDispatch()
    {
        service.shutdown();
        configuration.getRouting().setAsyncTimeout(new io.airlift.units.Duration(50, java.util.concurrent.TimeUnit.MILLISECONDS));
        service = new TransactionAwarenessService(configuration, mock(Jdbi.class), backendManager, httpClient, selector, lifecycleStats);
        store = construction.constructed().getLast();
        Admission admission = configureKnownQuery();
        StringResponse process = mock(StringResponse.class);
        when(process.getStatusCode()).thenReturn(200);
        when(process.getBody()).thenReturn("{\"coordinator\":true,\"starting\":false,\"nodeId\":\"node\",\"coordinatorId\":\"abcde\"}");
        when(httpClient.execute(any(), any())).thenAnswer(_ -> {
            java.util.concurrent.TimeUnit.MILLISECONDS.sleep(100);
            return process;
        });
        expectStatus(504, () -> service.resolve(
                request("GET", CONTINUATION, Map.of())));
        verify(store).rejectAdmission(admission.id());
        verify(store, never()).markUncertain(any(), anyBoolean());
    }

    private static HttpServletRequest admitted(String method, String path, String queryId, String transactionId)
    {
        HttpServletRequest request = request(method, path, Map.of());
        request.setAttribute(TransactionAwarenessService.class.getName() + ".admission", new Admission(UUID.randomUUID(), BACKEND, "owner", transactionId, queryId));
        return request;
    }

    private static Admission admission(HttpServletRequest request)
    {
        return (Admission) request.getAttribute(TransactionAwarenessService.class.getName() + ".admission");
    }

    private static HttpServletRequest request(String method, String path, Map<String, List<String>> suppliedHeaders)
    {
        HttpServletRequest request = mock(HttpServletRequest.class);
        Map<String, List<String>> headers = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        headers.putAll(suppliedHeaders);
        Map<String, Object> attributes = new HashMap<>();
        when(request.getMethod()).thenReturn(method);
        when(request.getRequestURI()).thenReturn(path);
        when(request.getHeaders(anyString())).thenAnswer(call -> Collections.enumeration(headers.getOrDefault(call.getArgument(0), List.of())));
        when(request.getHeader(anyString())).thenAnswer(call -> headers.getOrDefault(call.getArgument(0), List.of()).stream().findFirst().orElse(null));
        when(request.getHeaderNames()).thenAnswer(_ -> Collections.enumeration(headers.keySet()));
        when(request.getAttribute(anyString())).thenAnswer(call -> attributes.get(call.getArgument(0)));
        doAnswer(call -> attributes.put(call.getArgument(0), call.getArgument(1))).when(request).setAttribute(anyString(), any());
        return request;
    }

    private static ProxyResponse response(int status, String body, String... headers)
    {
        ImmutableListMultimap.Builder<HeaderName, String> values = ImmutableListMultimap.builder();
        for (int index = 0; index < headers.length; index += 2) {
            values.put(HeaderName.of(headers[index]), headers[index + 1]);
        }
        return new ProxyResponse(status, values.build(), body);
    }

    private static void expectStatus(int status, Runnable action)
    {
        assertThatThrownBy(action::run).isInstanceOfSatisfying(WebApplicationException.class, failure -> assertThat(failure.getResponse().getStatus()).isEqualTo(status));
    }
}
