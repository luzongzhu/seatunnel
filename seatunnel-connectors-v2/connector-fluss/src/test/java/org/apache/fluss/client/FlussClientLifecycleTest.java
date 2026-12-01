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
package org.apache.fluss.client;

import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.admin.FlussAdmin;
import org.apache.fluss.client.metadata.MetadataUpdater;
import org.apache.fluss.client.metrics.WriterMetricGroup;
import org.apache.fluss.client.table.scanner.RemoteFileDownloader;
import org.apache.fluss.client.table.scanner.log.LogFetcher;
import org.apache.fluss.client.table.scanner.log.LogScannerImpl;
import org.apache.fluss.client.write.WriterClient;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.TableConfig;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.metrics.registry.MetricRegistry;
import org.apache.fluss.rpc.RpcClient;
import org.apache.fluss.rpc.metrics.ClientMetricGroup;
import org.apache.fluss.rpc.netty.NettyUtils;
import org.apache.fluss.rpc.netty.client.NettyClient;
import org.apache.fluss.security.auth.AuthenticationFactory;
import org.apache.fluss.shaded.netty4.io.netty.channel.nio.NioEventLoopGroup;
import org.apache.fluss.types.DataTypes;

import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** 固定官方SDK的部分初始化与失败关闭回归，外部RPC和Metrics使用最小替身。 */
class FlussClientLifecycleTest {
    @Test
    void tableMetadataWaitMustRespectRequestTimeout() throws Exception {
        Configuration config = new Configuration();
        config.setString("client.request-timeout", "20ms");
        RpcClient rpc = mock(RpcClient.class);
        MetricRegistry metrics = mock(MetricRegistry.class);
        when(metrics.closeAsync()).thenReturn(CompletableFuture.completedFuture(null));
        try (MockedStatic<RpcClient> factory = mockStatic(RpcClient.class);
                MockedConstruction<MetadataUpdater> metadata =
                        mockConstruction(MetadataUpdater.class);
                MockedConstruction<FlussAdmin> admins =
                        mockConstruction(
                                FlussAdmin.class,
                                (admin, context) ->
                                        when(admin.getTableInfo(any()))
                                                .thenReturn(new CompletableFuture<>()))) {
            factory.when(() -> RpcClient.create(eq(config), any(ClientMetricGroup.class)))
                    .thenReturn(rpc);
            Connection connection = ConnectionFactory.createConnection(config, metrics);
            try {
                connection.getAdmin();
                assertTimeoutPreemptively(
                        Duration.ofSeconds(2),
                        () -> {
                            RuntimeException failure =
                                    assertThrows(
                                            RuntimeException.class,
                                            () ->
                                                    connection.getTable(
                                                            TablePath.of("db", "unavailable")));
                            assertTrue(
                                    failure.getCause()
                                            instanceof java.util.concurrent.TimeoutException);
                        });
            } finally {
                connection.close();
            }
        }
    }

    @Test
    void scannerMetadataFailureMustCloseCreatedFetcher() throws Exception {
        Configuration config = new Configuration();
        config.setString("client.scanner.io.tmp-dir", System.getProperty("java.io.tmpdir"));
        TableInfo table = mock(TableInfo.class);
        when(table.getTablePath()).thenReturn(TablePath.of("db", "orders"));
        when(table.getRowType()).thenReturn(DataTypes.ROW(DataTypes.FIELD("id", DataTypes.INT())));
        when(table.getTableConfig()).thenReturn(new TableConfig(config));
        MetadataUpdater metadata = mock(MetadataUpdater.class);
        RuntimeException expected = new RuntimeException("metadata rejected");
        doThrow(expected).when(metadata).checkAndUpdateTableMetadata(any());
        ClientMetricGroup metrics =
                new ClientMetricGroup(mock(MetricRegistry.class), "scanner-test");
        try (MockedConstruction<LogFetcher> fetchers = mockConstruction(LogFetcher.class)) {
            assertSame(
                    expected,
                    assertThrows(
                            RuntimeException.class,
                            () ->
                                    new LogScannerImpl(
                                            config,
                                            table,
                                            metadata,
                                            metrics,
                                            mock(RemoteFileDownloader.class),
                                            null,
                                            mock(SchemaGetter.class),
                                            null)));
            verify(fetchers.constructed().get(0)).close();
        } finally {
            metrics.close();
        }
    }

    @Test
    void scannerInitializationFailureMustTerminateActualDownloadThread() throws Exception {
        Configuration config = new Configuration();
        config.setString("client.scanner.io.tmp-dir", System.getProperty("java.io.tmpdir"));
        TableInfo table = mock(TableInfo.class);
        TablePath path = TablePath.of("db", "failed_scanner");
        when(table.getTablePath()).thenReturn(path);
        when(table.getRowType()).thenReturn(DataTypes.ROW(DataTypes.FIELD("id", DataTypes.INT())));
        when(table.getTableConfig()).thenReturn(new TableConfig(config));
        MetadataUpdater metadata = mock(MetadataUpdater.class);
        java.util.List<Thread> started = new java.util.ArrayList<>();
        java.util.Set<Thread> baseline = Thread.getAllStackTraces().keySet();
        RuntimeException expected = new RuntimeException("scanner metadata rejected");
        doAnswer(
                        call -> {
                            for (Thread thread : Thread.getAllStackTraces().keySet())
                                if (!baseline.contains(thread)
                                        && thread.getName().startsWith("DownloadRemoteLog-"))
                                    started.add(thread);
                            throw expected;
                        })
                .when(metadata)
                .checkAndUpdateTableMetadata(any());
        ClientMetricGroup metrics =
                new ClientMetricGroup(mock(MetricRegistry.class), "actual-scanner-test");
        try {
            assertSame(
                    expected,
                    assertThrows(
                            RuntimeException.class,
                            () ->
                                    new LogScannerImpl(
                                            config,
                                            table,
                                            metadata,
                                            metrics,
                                            mock(RemoteFileDownloader.class),
                                            null,
                                            mock(SchemaGetter.class),
                                            null)));
            assertFalse(started.isEmpty());
            for (Thread thread : started) {
                thread.join(2000);
                assertFalse(thread.isAlive());
            }
        } finally {
            metrics.close();
        }
    }

    @Test
    void failedAuthenticatorInitializationMustTerminateAllocatedNettyGroup() throws Exception {
        Configuration config = new Configuration();
        NioEventLoopGroup group = new NioEventLoopGroup(1);
        try (MockedStatic<NettyUtils> utils = mockStatic(NettyUtils.class, CALLS_REAL_METHODS);
                MockedStatic<AuthenticationFactory> auth =
                        mockStatic(AuthenticationFactory.class)) {
            utils.when(() -> NettyUtils.newEventLoopGroup(anyInt(), anyString())).thenReturn(group);
            RuntimeException expected =
                    new RuntimeException("authentication configuration invalid");
            auth.when(() -> AuthenticationFactory.loadClientAuthenticatorSupplier(config))
                    .thenThrow(expected);
            assertSame(
                    expected,
                    assertThrows(
                            RuntimeException.class,
                            () -> new NettyClient(config, mock(ClientMetricGroup.class))));
            assertTrue(group.terminationFuture().await(2000));
        } finally {
            group.shutdownGracefully(0, 1, java.util.concurrent.TimeUnit.SECONDS).sync();
        }
    }

    @Test
    void initializationFailureMustCloseAllocatedRpcAndMetrics() throws Exception {
        Configuration config = new Configuration();
        config.setString("bootstrap.servers", "127.0.0.1:1,127.0.0.2:1");
        RpcClient rpc = mock(RpcClient.class);
        MetricRegistry metrics = mock(MetricRegistry.class);
        when(metrics.closeAsync()).thenReturn(CompletableFuture.completedFuture(null));
        when(rpc.disconnect(anyString())).thenReturn(CompletableFuture.completedFuture(null));
        when(rpc.sendRequest(any(), any(), any()))
                .thenAnswer(
                        call -> {
                            CompletableFuture<Object> failed = new CompletableFuture<>();
                            failed.completeExceptionally(
                                    new IllegalStateException("metadata rejected"));
                            return failed;
                        });
        try (MockedStatic<RpcClient> factory = mockStatic(RpcClient.class)) {
            factory.when(() -> RpcClient.create(eq(config), any(ClientMetricGroup.class)))
                    .thenReturn(rpc);
            assertThrows(
                    IllegalStateException.class,
                    () -> ConnectionFactory.createConnection(config, metrics));
            verify(rpc).close();
            verify(metrics).closeAsync();
        }
    }

    @Test
    void invalidConfigurationMustCloseTransferredMetrics() {
        Configuration config = new Configuration();
        config.setString("client.connect-timeout", "0ms");
        MetricRegistry metrics = mock(MetricRegistry.class);
        when(metrics.closeAsync()).thenReturn(CompletableFuture.completedFuture(null));
        assertThrows(
                RuntimeException.class, () -> ConnectionFactory.createConnection(config, metrics));
        verify(metrics).closeAsync();
    }

    @Test
    void writerCloseFailureMustNotSkipAdminRpcAndMetrics() throws Exception {
        Configuration config = new Configuration();
        RpcClient rpc = mock(RpcClient.class);
        MetricRegistry metrics = mock(MetricRegistry.class);
        when(metrics.closeAsync()).thenReturn(CompletableFuture.completedFuture(null));
        try (MockedStatic<RpcClient> factory = mockStatic(RpcClient.class);
                MockedConstruction<MetadataUpdater> metadata =
                        mockConstruction(MetadataUpdater.class);
                MockedConstruction<FlussAdmin> admins = mockConstruction(FlussAdmin.class);
                MockedConstruction<WriterClient> writers =
                        mockConstruction(
                                WriterClient.class,
                                (writer, context) ->
                                        doThrow(new IllegalStateException("writer close failed"))
                                                .when(writer)
                                                .close(any(Duration.class)))) {
            factory.when(() -> RpcClient.create(eq(config), any(ClientMetricGroup.class)))
                    .thenReturn(rpc);
            FlussConnection connection =
                    (FlussConnection) ConnectionFactory.createConnection(config, metrics);
            Admin admin = connection.getAdmin();
            connection.getOrCreateWriterClient();
            assertThrows(Exception.class, () -> connection.close(Duration.ofMillis(100)));
            verify(admin).close();
            verify(rpc).close();
            verify(metrics).closeAsync();
        }
    }

    @Test
    void partialWriterInitializationMustPreserveConfigurationFailure() {
        Configuration config = new Configuration();
        config.setString("client.writer.request-max-size", "invalid-size");
        WriterMetricGroup metrics = mock(WriterMetricGroup.class);
        RuntimeException failure =
                assertThrows(
                        RuntimeException.class,
                        () ->
                                new WriterClient(
                                        config,
                                        mock(MetadataUpdater.class),
                                        metrics,
                                        mock(Admin.class)));
        assertFalse(failure instanceof NullPointerException);
        verify(metrics).close();
    }
}
