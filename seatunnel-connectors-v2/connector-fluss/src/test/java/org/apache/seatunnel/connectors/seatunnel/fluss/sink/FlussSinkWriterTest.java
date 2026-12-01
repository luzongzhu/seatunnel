/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.connectors.seatunnel.fluss.sink;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.exception.SeaTunnelRuntimeException;
import org.apache.seatunnel.connectors.seatunnel.fluss.config.FlussSinkOptions;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.admin.FlussAdmin;
import org.apache.fluss.client.metadata.MetadataUpdater;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.writer.Append;
import org.apache.fluss.client.table.writer.AppendResult;
import org.apache.fluss.client.table.writer.AppendWriter;
import org.apache.fluss.client.table.writer.Upsert;
import org.apache.fluss.client.table.writer.UpsertResult;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.NetworkException;
import org.apache.fluss.exception.UnknownServerException;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.RpcClient;
import org.apache.fluss.rpc.messages.ListDatabasesRequest;
import org.apache.fluss.rpc.messages.ListDatabasesResponse;
import org.apache.fluss.rpc.messages.MetadataResponse;
import org.apache.fluss.rpc.protocol.ApiKeys;
import org.apache.fluss.rpc.protocol.Errors;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.mockito.MockedStatic;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Verifies that the Fluss sink releases all partially or fully initialized client resources.
 *
 * <p>The tests preserve the primary failure while checking every later cleanup failure.
 */
public class FlussSinkWriterTest {

    private SinkWriter.Context context;
    private CatalogTable catalogTable;
    private ReadonlyConfig pluginConfig;
    private Connection connection;
    private Table table;
    private Admin admin;
    private AppendWriter appendWriter;

    /**
     * Creates the common writer dependencies with an append-only Fluss table.
     *
     * <p>Individual tests override only the lifecycle stage that they need to fail.
     */
    @BeforeEach
    void setUp() {
        context = mock(SinkWriter.Context.class);
        catalogTable = mock(CatalogTable.class);
        pluginConfig = mock(ReadonlyConfig.class);
        connection = mock(Connection.class);
        table = mock(Table.class);
        admin = mock(Admin.class);
        when(connection.getAdmin()).thenReturn(admin);

        TableSchema tableSchema = mock(TableSchema.class);
        SeaTunnelRowType rowType = new SeaTunnelRowType(new String[0], new SeaTunnelDataType<?>[0]);
        when(catalogTable.getTableSchema()).thenReturn(tableSchema);
        when(tableSchema.toPhysicalRowDataType()).thenReturn(rowType);

        when(pluginConfig.get(FlussSinkOptions.BOOTSTRAP_SERVERS)).thenReturn("localhost:9123");
        when(pluginConfig.getOptional(FlussSinkOptions.CLIENT_CONFIG)).thenReturn(Optional.empty());
        when(pluginConfig.getOptional(FlussSinkOptions.DATABASE))
                .thenReturn(Optional.of("database"));
        when(pluginConfig.getOptional(FlussSinkOptions.TABLE)).thenReturn(Optional.of("table"));

        TableInfo tableInfo = mock(TableInfo.class);
        Append append = mock(Append.class);
        appendWriter = mock(AppendWriter.class);
        when(connection.getTable(any(TablePath.class))).thenReturn(table);
        when(table.getTableInfo()).thenReturn(tableInfo);
        when(tableInfo.hasPrimaryKey()).thenReturn(false);
        when(table.newAppend()).thenReturn(append);
        when(append.createWriter()).thenReturn(appendWriter);
    }

    /** 通过真实元数据更新器验证备节点优先时会释放旧连接，再继续发现Leader。 */
    @Test
    void shouldDisconnectStandbyBeforeDiscoveringNextBootstrapLeader() {
        Configuration config = new Configuration();
        config.setString("bootstrap.servers", "127.0.0.1:9124,127.0.0.2:9124,127.0.0.3:9124");
        RpcClient rpc = mock(RpcClient.class);
        List<String> visited = new ArrayList<>();
        when(rpc.disconnect(anyString())).thenReturn(CompletableFuture.completedFuture(null));
        when(rpc.sendRequest(any(), eq(ApiKeys.GET_METADATA), any()))
                .thenAnswer(
                        call -> {
                            ServerNode node = call.getArgument(0);
                            visited.add(node.host());
                            // 每次切换启动地址前必须释放上一个连接，避免复用备节点。
                            verify(rpc, times(visited.size() - 1)).disconnect(anyString());
                            if (!node.host().equals("127.0.0.3")) {
                                CompletableFuture<MetadataResponse> failure =
                                        new CompletableFuture<>();
                                failure.completeExceptionally(
                                        new UnknownServerException(
                                                "This coordinator server is not the current leader."));
                                return failure;
                            }
                            MetadataResponse response = new MetadataResponse();
                            response.setCoordinatorServer()
                                    .setNodeId(0)
                                    .setHost(node.host())
                                    .setPort(node.port());
                            response.addTabletServer()
                                    .setNodeId(1)
                                    .setHost("127.0.1.1")
                                    .setPort(9124);
                            return CompletableFuture.completedFuture(response);
                        });
        MetadataUpdater updater = new MetadataUpdater(config, rpc);
        assertEquals("127.0.0.3", updater.getCoordinatorServer().host());
        assertEquals(Arrays.asList("127.0.0.1", "127.0.0.2", "127.0.0.3"), visited);
    }

    @Test
    void shouldRecognizeStandbyCoordinatorProtocolError() {
        assertEquals("NOT_COORDINATOR_LEADER_EXCEPTION", Errors.forCode(65).name());
    }

    @Test
    void shouldCloseAdminOnNormalAndRepeatedClose() throws Exception {
        FlussSinkWriter sink = createSinkWriter();
        sink.close();
        sink.close();
        verify(admin, times(1)).close();
        verify(table, times(1)).close();
        verify(connection, times(1)).close(any(Duration.class));
    }

    @Test
    void shouldCloseAdminBeforeConnection() throws Exception {
        FlussSinkWriter sink = createSinkWriter();
        InOrder order = inOrder(admin, connection);
        sink.close();
        order.verify(admin).close();
        order.verify(connection).close(any(Duration.class));
    }

    @Test
    void shouldCloseAdminWhenTableCreationFails() throws Exception {
        RuntimeException failure = new RuntimeException("table initialization failed");
        when(connection.getTable(any(TablePath.class))).thenThrow(failure);
        assertSame(failure, assertThrows(RuntimeException.class, this::createSinkWriter));
        verify(admin).close();
        verify(connection).close(any(Duration.class));
    }

    @Test
    void shouldReleaseConnectionEvenWhenAdminAndTableCloseFail() throws Exception {
        FlussSinkWriter sink = createSinkWriter();
        Exception tableFailure = new Exception("table close failed");
        RuntimeException adminFailure = new RuntimeException("admin close failed");
        doThrow(tableFailure).when(table).close();
        doThrow(adminFailure).when(admin).close();
        SeaTunnelRuntimeException failure =
                assertThrows(SeaTunnelRuntimeException.class, sink::close);
        assertSame(tableFailure, failure.getCause());
        assertTrue(Arrays.asList(failure.getCause().getSuppressed()).contains(adminFailure));
        verify(connection).close(any(Duration.class));
    }

    @Test
    void shouldFailCheckpointAndNextWriteAfterAsyncAppendFailure() throws Exception {
        CompletableFuture<AppendResult> writeResult = new CompletableFuture<>();
        when(appendWriter.append(any())).thenReturn(writeResult);
        FlussSinkWriter sink = createSinkWriter();
        try {
            sink.write(new SeaTunnelRow(new Object[0]));
            RuntimeException error = new RuntimeException("append rejected");
            writeResult.completeExceptionally(error);
            assertSame(
                    error,
                    assertThrows(RuntimeException.class, () -> sink.prepareCommit(1)).getCause());
            assertThrows(RuntimeException.class, () -> sink.write(new SeaTunnelRow(new Object[0])));
            verify(appendWriter, times(1)).append(any());
        } finally {
            assertThrows(SeaTunnelRuntimeException.class, sink::close);
        }
    }

    @Test
    void shouldCloseRealAdminRefreshThreadAfterMetadataRetry() throws Exception {
        Configuration config = new Configuration();
        config.setString("bootstrap.servers", "127.0.0.1:9124");
        RpcClient rpc = mock(RpcClient.class);
        AtomicInteger attempts = new AtomicInteger();
        when(rpc.sendRequest(any(), any(), any()))
                .thenAnswer(
                        call -> {
                            if (call.getArgument(2) instanceof ListDatabasesRequest) {
                                if (attempts.incrementAndGet() == 1) {
                                    CompletableFuture<ListDatabasesResponse> failed =
                                            new CompletableFuture<>();
                                    failed.completeExceptionally(
                                            new NetworkException("temporary failure"));
                                    return failed;
                                }
                                return CompletableFuture.completedFuture(
                                        new ListDatabasesResponse());
                            }
                            MetadataResponse response = new MetadataResponse();
                            response.setCoordinatorServer()
                                    .setNodeId(0)
                                    .setHost("127.0.0.1")
                                    .setPort(9124);
                            response.addTabletServer()
                                    .setNodeId(1)
                                    .setHost("127.0.0.2")
                                    .setPort(9124);
                            return CompletableFuture.completedFuture(response);
                        });
        Admin realAdmin = new FlussAdmin(rpc, new MetadataUpdater(config, rpc));
        Set<Thread> baseline = Thread.getAllStackTraces().keySet();
        when(connection.getAdmin()).thenReturn(realAdmin);
        try {
            realAdmin.listDatabases().get(5, TimeUnit.SECONDS);
            List<Thread> owned = new ArrayList<>();
            for (Thread thread : Thread.getAllStackTraces().keySet()) {
                if (!baseline.contains(thread)
                        && thread.getName().startsWith("fluss-admin-metadata-refresh"))
                    owned.add(thread);
            }
            assertFalse(owned.isEmpty());
            createSinkWriter().close();
            for (Thread thread : owned) {
                thread.join(2000);
                assertFalse(thread.isAlive(), "Admin metadata refresh thread must terminate");
            }
        } finally {
            realAdmin.close();
        }
    }

    @Test
    void shouldRejectCheckpointWhenUpsertFailsDuringFlush() throws Exception {
        Upsert upsert = mock(Upsert.class);
        UpsertWriter writer = mock(UpsertWriter.class);
        when(table.getTableInfo().hasPrimaryKey()).thenReturn(true);
        when(table.newUpsert()).thenReturn(upsert);
        when(upsert.createWriter()).thenReturn(writer);
        CompletableFuture<UpsertResult> pending = new CompletableFuture<>();
        when(writer.upsert(any())).thenReturn(pending);
        RuntimeException failure = new RuntimeException("upsert failed during checkpoint");
        doAnswer(
                        call -> {
                            pending.completeExceptionally(failure);
                            return null;
                        })
                .when(writer)
                .flush();
        FlussSinkWriter sink = createSinkWriter();
        try {
            sink.write(new SeaTunnelRow(new Object[0]));
            assertSame(
                    failure,
                    assertThrows(RuntimeException.class, () -> sink.prepareCommit(1)).getCause());
        } finally {
            assertThrows(SeaTunnelRuntimeException.class, sink::close);
        }
    }

    @Test
    void shouldNotBlockPerRecordAndShouldCommitSuccessfulWrites() throws Exception {
        CompletableFuture<AppendResult> pending = new CompletableFuture<>();
        when(appendWriter.append(any())).thenReturn(pending);
        doAnswer(
                        call -> {
                            pending.complete(null);
                            return null;
                        })
                .when(appendWriter)
                .flush();
        FlussSinkWriter sink = createSinkWriter();
        try {
            sink.write(new SeaTunnelRow(new Object[0]));
            assertFalse(pending.isDone());
            sink.prepareCommit(1);
            assertTrue(pending.isDone());
        } finally {
            sink.close();
        }
    }

    @Test
    void shouldCloseConnectionWhenTableCreationFails() throws Exception {
        RuntimeException initializationFailure = new RuntimeException("table creation failed");
        Exception connectionCloseFailure = new Exception("connection close failed");
        when(connection.getTable(any(TablePath.class))).thenThrow(initializationFailure);
        doThrow(connectionCloseFailure).when(connection).close(any(Duration.class));

        try (MockedStatic<ConnectionFactory> connectionFactory =
                mockStatic(ConnectionFactory.class)) {
            connectionFactory
                    .when(() -> ConnectionFactory.createConnection(any(Configuration.class)))
                    .thenReturn(connection);

            RuntimeException thrown =
                    assertThrows(
                            RuntimeException.class,
                            () -> new FlussSinkWriter(context, catalogTable, pluginConfig));

            assertSame(initializationFailure, thrown);
            assertEquals(1, thrown.getSuppressed().length);
            assertSame(connectionCloseFailure, thrown.getSuppressed()[0]);
            verify(connection).close(any(Duration.class));
        }
    }

    /**
     * Verifies that normal shutdown closes every initialized resource without an error.
     *
     * <p>This is the primary successful lifecycle path for the shared close helper.
     *
     * @throws Exception if the mocked resources cannot be verified for close invocation
     */
    @Test
    void shouldCloseAllResourcesWithoutFailure() throws Exception {
        FlussSinkWriter sinkWriter = createSinkWriter();

        sinkWriter.close();

        verify(table).close();
        verify(connection).close(any(Duration.class));
    }

    /**
     * Verifies that normal shutdown closes both resources and retains both close failures.
     *
     * @throws Exception if the mocked resources cannot be configured for close failures
     */
    @Test
    void shouldCloseAllResourcesAndAggregateFailures() throws Exception {
        FlussSinkWriter sinkWriter = createSinkWriter();

        Exception tableCloseFailure = new Exception("table close failed");
        Exception connectionCloseFailure = new Exception("connection close failed");
        doThrow(tableCloseFailure).when(table).close();
        doThrow(connectionCloseFailure).when(connection).close(any(Duration.class));

        SeaTunnelRuntimeException thrown =
                assertThrows(SeaTunnelRuntimeException.class, sinkWriter::close);

        assertSame(tableCloseFailure, thrown.getCause());
        assertEquals(1, thrown.getCause().getSuppressed().length);
        assertSame(connectionCloseFailure, thrown.getCause().getSuppressed()[0]);
        assertTrue(thrown.getMessage().contains(FlussSinkOptions.CONNECTOR_IDENTITY));
        verify(table).close();
        verify(connection).close(any(Duration.class));
    }

    /**
     * Creates a fully initialized writer while keeping the static factory mock scoped locally.
     *
     * @return the initialized Fluss sink writer
     */
    private FlussSinkWriter createSinkWriter() {
        try (MockedStatic<ConnectionFactory> connectionFactory =
                mockStatic(ConnectionFactory.class)) {
            connectionFactory
                    .when(() -> ConnectionFactory.createConnection(any(Configuration.class)))
                    .thenReturn(connection);
            return new FlussSinkWriter(context, catalogTable, pluginConfig);
        }
    }
}
