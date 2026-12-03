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

package org.apache.seatunnel.connectors.seatunnel.paimon.sink.schema.handler;

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.PrimaryKey;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.schema.event.AlterTableAddColumnEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableChangeColumnEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableColumnsEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableModifyColumnEvent;
import org.apache.seatunnel.api.table.schema.event.SchemaChangeEvent;
import org.apache.seatunnel.api.table.schema.handler.TableSchemaChangeEventDispatcher;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.paimon.catalog.PaimonCatalog;
import org.apache.seatunnel.connectors.seatunnel.paimon.config.PaimonHadoopConfiguration;
import org.apache.seatunnel.connectors.seatunnel.paimon.config.PaimonSinkConfig;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.PaimonSinkWriter;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.bucket.PaimonBucketAssigner;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.bucket.PaimonBucketAssignerFactory;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.bucket.RowAssignerChannelComputer;
import org.apache.seatunnel.connectors.seatunnel.paimon.utils.RowConverter;

import org.apache.paimon.data.InternalRow;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

class AlterPaimonTableSchemaEventHandlerTest {
    private static final TableIdentifier ID = TableIdentifier.of("test", "default", "positions");
    private static final TablePath PATH = TablePath.of("default", "positions");
    @TempDir private Path temporaryFolder;
    private PaimonCatalog catalog;
    private TableSchema source;

    @BeforeEach
    void openCatalog() {
        Map<String, Object> options = new HashMap<>();
        options.put("warehouse", temporaryFolder.toUri().toString());
        options.put("database", "default");
        options.put("table", "positions");
        catalog = new PaimonCatalog("test", ReadonlyConfig.fromMap(options));
        catalog.open();
        source =
                TableSchema.builder()
                        .column(column("id"))
                        .column(column("a"))
                        .column(column("b"))
                        .build();
        catalog.createDatabase(PATH, true);
        catalog.createTable(
                PATH,
                CatalogTable.of(ID, source, Collections.emptyMap(), Collections.emptyList(), null),
                false);
    }

    @AfterEach
    void closeCatalog() {
        if (catalog != null) catalog.close();
    }

    @Test
    void addFirstAndAfterPreservePhysicalColumnOrderAndValues() {
        apply(AlterTableAddColumnEvent.addFirst(ID, column("first")));
        apply(AlterTableAddColumnEvent.addAfter(ID, column("middle"), "id"));
        assertOrderAndValues("first", "id", "middle", "a", "b");
    }

    @Test
    void modifyFirstAndChangeAfterPreservePositionWithoutTypeChange() {
        apply(AlterTableModifyColumnEvent.modifyFirst(ID, column("b")));
        assertOrderAndValues("b", "id", "a");
        apply(AlterTableChangeColumnEvent.changeAfter(ID, "b", column("renamed"), "a"));
        assertOrderAndValues("id", "a", "renamed");
        apply(AlterTableChangeColumnEvent.changeFirst(ID, "renamed", column("first")));
        assertOrderAndValues("first", "id", "a");
    }

    @Test
    void batchUsesSchemaProducedByPreviousColumnEvent() {
        apply(
                new AlterTableColumnsEvent(ID)
                        .addEvent(AlterTableAddColumnEvent.addAfter(ID, column("added"), "id"))
                        .addEvent(AlterTableModifyColumnEvent.modifyFirst(ID, column("added")))
                        .addEvent(
                                AlterTableChangeColumnEvent.changeAfter(
                                        ID, "added", column("renamed"), "b")));
        assertOrderAndValues("id", "a", "b", "renamed");
    }

    @Test
    void batchRefreshesBranchSchemaWithoutChangingMainTable() {
        FileStoreTable main = table();
        main.createBranch("positions_branch");
        FileStoreTable branchTable = main.switchToBranch("positions_branch");
        source =
                new AlterPaimonTableSchemaEventHandler(
                                source, catalog, branchTable.schema(), PATH, "positions_branch")
                        .apply(
                                new AlterTableColumnsEvent(ID)
                                        .addEvent(
                                                AlterTableAddColumnEvent.addFirst(
                                                        ID, column("added")))
                                        .addEvent(
                                                AlterTableChangeColumnEvent.changeAfter(
                                                        ID, "added", column("renamed"), "b")));
        assertEquals(List.of("id", "a", "b"), table().schema().fieldNames());
        assertEquals(
                List.of("id", "a", "b", "renamed"),
                table().switchToBranch("positions_branch").schema().fieldNames());
        assertEquals(List.of("id", "a", "b", "renamed"), List.of(source.getFieldNames()));
    }

    @Test
    void dynamicBucketWriterKeepsRoutingAndBucketIdentityAfterFirstColumnForDelete()
            throws Exception {
        catalog.dropTable(PATH, false);
        catalog.close();
        Map<String, Object> options = new HashMap<>();
        options.put("warehouse", temporaryFolder.toUri().toString());
        options.put("database", "default");
        options.put("table", "positions");
        options.put(
                "paimon.table.write-props",
                Map.of("bucket", "-1", "dynamic-bucket.target-row-num", "1"));
        ReadonlyConfig config = ReadonlyConfig.fromMap(options);
        catalog = new PaimonCatalog("test", config);
        catalog.open();
        source =
                TableSchema.builder()
                        .column(
                                PhysicalColumn.of(
                                        "id", BasicType.INT_TYPE, (Long) null, false, null, null))
                        .column(column("a"))
                        .column(column("b"))
                        .primaryKey(PrimaryKey.of("pk", List.of("id")))
                        .build();
        CatalogTable catalogTable =
                CatalogTable.of(ID, source, Collections.emptyMap(), Collections.emptyList(), null);
        catalog.createTable(PATH, catalogTable, false);
        TrackingBucketFactory factory = new TrackingBucketFactory();
        PaimonSinkWriter sink =
                new PaimonSinkWriter(
                        new SinkWriter.Context() {
                            @Override
                            public int getIndexOfSubtask() {
                                return 0;
                            }

                            @Override
                            public int getNumberOfParallelSubtasks() {
                                return 4;
                            }

                            @Override
                            public MetricsContext getMetricsContext() {
                                return null;
                            }

                            @Override
                            public EventListener getEventListener() {
                                return null;
                            }
                        },
                        config,
                        catalogTable,
                        table(),
                        "positions",
                        null,
                        new PaimonSinkConfig(config),
                        new PaimonHadoopConfiguration(),
                        factory);
        try {
            sink.write(new SeaTunnelRow(new Object[] {7, 8, 9}));
            int originalBucket = factory.lastBucket;
            sink.applySchemaChange(AlterTableAddColumnEvent.addFirst(ID, column("prefix")));
            // 写入器持有独立 Catalog，本测试的观测入口刷新缓存后读取实际变更结构。
            catalog.close();
            catalog.open();
            RowAssignerChannelComputer expected =
                    new RowAssignerChannelComputer(table().schema(), 4);
            expected.setup(4);
            TableSchema after =
                    new TableSchemaChangeEventDispatcher()
                            .reset(source)
                            .apply(AlterTableAddColumnEvent.addFirst(ID, column("prefix")));
            for (int prefix = 0; prefix < 16; prefix++) {
                SeaTunnelRow row = new SeaTunnelRow(new Object[] {prefix, 7, 8, 9});
                row.setRowKind(RowKind.DELETE);
                int expectedChannel =
                        expected.channel(
                                RowConverter.reconvert(
                                        row, after.toPhysicalRowDataType(), table().schema()));
                sink.write(row);
                assertEquals(expectedChannel, factory.lastChannel, "删除必须按当前结构提取相同主键");
                assertEquals(originalBucket, factory.lastBucket, "新增首列不能改变已有主键的桶索引");
            }
        } finally {
            sink.close();
        }
    }

    private static class TrackingBucketFactory extends PaimonBucketAssignerFactory {
        private final Map<Integer, PaimonBucketAssigner> assigners = new HashMap<>();
        private int lastChannel;
        private int lastBucket;

        @Override
        public void init(TablePath path, Table table, int count) {
            for (int i = 0; i < count; i++) {
                assigners.put(
                        i,
                        new PaimonBucketAssigner(table, count, i) {
                            @Override
                            public int assign(InternalRow row) {
                                lastBucket = super.assign(row);
                                return lastBucket;
                            }
                        });
            }
        }

        @Override
        public PaimonBucketAssigner getBucketAssigner(TablePath path, int channel) {
            lastChannel = channel;
            return assigners.get(channel);
        }

        @Override
        public void clear(TablePath path, int channel) {
            assigners.values().forEach(PaimonBucketAssigner::finish);
        }
    }

    private void apply(SchemaChangeEvent event) {
        source =
                new AlterPaimonTableSchemaEventHandler(
                                source, catalog, table().schema(), PATH, null)
                        .apply(event);
    }

    private FileStoreTable table() {
        return (FileStoreTable) catalog.getPaimonTable(PATH);
    }

    private void assertOrderAndValues(String... names) {
        assertEquals(List.of(names), table().schema().fieldNames());
        assertEquals(List.of(names), List.of(source.getFieldNames()));
        Object[] values = new Object[names.length];
        for (int i = 0; i < names.length; i++) values[i] = 100 + i;
        InternalRow row =
                RowConverter.reconvert(
                        new SeaTunnelRow(values), source.toPhysicalRowDataType(), table().schema());
        for (int i = 0; i < names.length; i++) assertEquals(100 + i, row.getInt(i), names[i]);
    }

    private static PhysicalColumn column(String name) {
        return PhysicalColumn.of(name, BasicType.INT_TYPE, (Long) null, true, null, null);
    }
}
