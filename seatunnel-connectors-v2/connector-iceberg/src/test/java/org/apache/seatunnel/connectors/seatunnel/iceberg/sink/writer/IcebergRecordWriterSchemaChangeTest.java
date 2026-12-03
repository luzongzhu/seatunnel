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

package org.apache.seatunnel.connectors.seatunnel.iceberg.sink.writer;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.PrimaryKey;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.schema.event.AlterTableAddColumnEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableChangeColumnEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableColumnsEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableModifyColumnEvent;
import org.apache.seatunnel.api.table.schema.event.RestoreTableSchemaEvent;
import org.apache.seatunnel.api.table.schema.event.SchemaChangeEvent;
import org.apache.seatunnel.api.table.schema.handler.TableSchemaChangeEventDispatcher;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.iceberg.IcebergCatalogLoader;
import org.apache.seatunnel.connectors.seatunnel.iceberg.IcebergTableLoader;
import org.apache.seatunnel.connectors.seatunnel.iceberg.config.IcebergSinkConfig;
import org.apache.seatunnel.connectors.seatunnel.iceberg.data.RowConverter;
import org.apache.seatunnel.connectors.seatunnel.iceberg.sink.IcebergSinkWriter;

import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Types;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;

class IcebergRecordWriterSchemaChangeTest {
    private static final TableIdentifier ID = TableIdentifier.of("test", "default", "positions");
    private InMemoryCatalog catalog;
    private Table table;
    private IcebergRecordWriter writer;
    private IcebergSinkConfig config;
    private TableSchema source;

    @BeforeEach
    void openCatalog() {
        catalog = new InMemoryCatalog();
        catalog.initialize("test", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("default"));
        table =
                catalog.createTable(
                        org.apache.iceberg.catalog.TableIdentifier.of("default", "positions"),
                        new Schema(
                                Types.NestedField.optional(1, "id", Types.IntegerType.get()),
                                Types.NestedField.optional(2, "a", Types.IntegerType.get()),
                                Types.NestedField.optional(3, "b", Types.IntegerType.get())));
        config =
                new IcebergSinkConfig(
                        ReadonlyConfig.fromMap(
                                Collections.singletonMap(
                                        "iceberg.catalog.config", Collections.emptyMap())));
        writer = new IcebergRecordWriter(table, new IcebergWriterFactory(null, config), config);
        source =
                TableSchema.builder()
                        .column(column("id"))
                        .column(column("a"))
                        .column(column("b"))
                        .build();
    }

    @AfterEach
    void closeCatalog() throws Exception {
        writer.complete();
        catalog.close();
    }

    @Test
    void addFirstAndAfterPreservePhysicalColumnOrderAndValues() {
        apply(AlterTableAddColumnEvent.addFirst(ID, column("first")));
        apply(AlterTableAddColumnEvent.addAfter(ID, column("middle"), "id"));
        assertOrderAndValues("first", "id", "middle", "a", "b");
    }

    @Test
    void positionOnlyModifyAndRenameHonorFirstAndAfter() {
        apply(AlterTableModifyColumnEvent.modifyFirst(ID, column("b")));
        assertOrderAndValues("b", "id", "a");
        apply(AlterTableModifyColumnEvent.modifyAfter(ID, column("b"), "a"));
        assertOrderAndValues("id", "a", "b");
        apply(AlterTableChangeColumnEvent.changeFirst(ID, "b", column("renamed")));
        assertOrderAndValues("renamed", "id", "a");
        apply(AlterTableChangeColumnEvent.changeAfter(ID, "renamed", column("last"), "a"));
        assertOrderAndValues("id", "a", "last");
    }

    @Test
    void batchAppliesPositionAgainstIntermediatePhysicalSchema() {
        apply(
                new AlterTableColumnsEvent(ID)
                        .addEvent(AlterTableAddColumnEvent.addFirst(ID, column("first")))
                        .addEvent(AlterTableAddColumnEvent.addAfter(ID, column("second"), "first"))
                        .addEvent(
                                AlterTableChangeColumnEvent.changeAfter(
                                        ID, "first", column("renamed"), "b")));
        assertOrderAndValues("second", "id", "a", "b", "renamed");
    }

    @Test
    void configuredEqualityKeyKeepsPhysicalIdentityAcrossConsecutiveRenames() {
        configureEquality("id");
        apply(AlterTableChangeColumnEvent.changeFirst(ID, "id", column("first_key")));
        apply(
                new AlterTableColumnsEvent(ID)
                        .addEvent(
                                AlterTableChangeColumnEvent.changeAfter(
                                        ID, "first_key", column("next_key"), "a"))
                        .addEvent(
                                AlterTableChangeColumnEvent.changeFirst(
                                        ID, "next_key", column("last_key"))));
        assertEqualityDelete(writer, source.toPhysicalRowDataType(), 1);
        assertEquals(List.of("id"), config.getPrimaryKeys());
    }

    @Test
    void explicitEqualityKeyDoesNotBecomePhysicalTableIdentifierKey() {
        table.updateSchema()
                .allowIncompatibleChanges()
                .requireColumn("id")
                .setIdentifierFields("id")
                .commit();
        configureEquality("a");
        apply(AlterTableChangeColumnEvent.changeFirst(ID, "a", column("equality_key")));
        assertEqualityDelete(writer, source.toPhysicalRowDataType(), 2);
        assertEquals(List.of("a"), config.getPrimaryKeys());
    }

    @Test
    void writersWithSharedConfigKeepIndependentPhysicalKeyIds() {
        configureEquality("id");
        Table sibling =
                catalog.createTable(
                        org.apache.iceberg.catalog.TableIdentifier.of("default", "sibling"),
                        new Schema(
                                Types.NestedField.optional(1, "extra", Types.IntegerType.get()),
                                Types.NestedField.optional(2, "id", Types.IntegerType.get()),
                                Types.NestedField.optional(3, "a", Types.IntegerType.get()),
                                Types.NestedField.optional(4, "b", Types.IntegerType.get())));
        IcebergRecordWriter siblingWriter =
                new IcebergRecordWriter(sibling, new IcebergWriterFactory(null, config), config);
        apply(AlterTableChangeColumnEvent.changeFirst(ID, "id", column("renamed")));
        assertEqualityDelete(writer, source.toPhysicalRowDataType(), 1);
        assertEqualityDelete(
                siblingWriter,
                new SeaTunnelRowType(
                        new String[] {"extra", "id", "a", "b"},
                        new SeaTunnelDataType[] {
                            BasicType.INT_TYPE,
                            BasicType.INT_TYPE,
                            BasicType.INT_TYPE,
                            BasicType.INT_TYPE
                        }),
                2);
        assertEquals(List.of("id"), config.getPrimaryKeys());
    }

    @Test
    void coldRestoreFollowsAuthoritativePrimaryKeyRenameWithoutChangingConfig() throws Exception {
        configureEquality("id");
        TableSchema original = primaryKeySchema("id");
        table.updateSchema().renameColumn("id", "restored_key").commit();
        TableSchema restored = primaryKeySchema("restored_key");
        IcebergSinkWriter sink = new IcebergSinkWriter(loader(table), config, original, null);
        try {
            sink.applySchemaChange(new RestoreTableSchemaEvent(catalogTable(restored)));
            SeaTunnelRow row = new SeaTunnelRow(new Object[] {100, 101, 102});
            row.setRowKind(RowKind.DELETE);
            sink.write(row);
            assertEquals(
                    List.of(1),
                    sink.prepareCommit(1)
                            .get()
                            .getResults()
                            .get(0)
                            .getDeleteFiles()
                            .get(0)
                            .equalityFieldIds());
        } finally {
            sink.close();
        }
        assertEquals(List.of("id"), config.getPrimaryKeys());
    }

    @Test
    void coldRestoreDoesNotReplaceIndependentConfiguredEqualityKeyWithSourcePrimaryKey()
            throws Exception {
        configureEquality("a");
        TableSchema original = primaryKeySchema("id");
        table.updateSchema().renameColumn("id", "restored_key").commit();
        IcebergSinkWriter sink = new IcebergSinkWriter(loader(table), config, original, null);
        try {
            sink.applySchemaChange(
                    new RestoreTableSchemaEvent(catalogTable(primaryKeySchema("restored_key"))));
            SeaTunnelRow row = new SeaTunnelRow(new Object[] {100, 101, 102});
            row.setRowKind(RowKind.DELETE);
            sink.write(row);
            assertEquals(
                    List.of(2),
                    sink.prepareCommit(1)
                            .get()
                            .getResults()
                            .get(0)
                            .getDeleteFiles()
                            .get(0)
                            .equalityFieldIds());
        } finally {
            sink.close();
        }
        assertEquals(List.of("a"), config.getPrimaryKeys());
    }

    @Test
    void warmRestoreRefreshesWriterAndPreservesUpdateDeleteValues() throws Exception {
        configureEquality("id");
        IcebergSinkWriter sink =
                new IcebergSinkWriter(loader(table), config, primaryKeySchema("id"), null);
        try {
            sink.write(new SeaTunnelRow(new Object[] {7, 8, 9}));
            commit(sink.prepareCommit(1).get().getResults());
            table.updateSchema().renameColumn("id", "restored_key").commit();
            sink.applySchemaChange(
                    new RestoreTableSchemaEvent(catalogTable(primaryKeySchema("restored_key"))));
            SeaTunnelRow update = new SeaTunnelRow(new Object[] {7, 80, 90});
            update.setRowKind(RowKind.UPDATE_AFTER);
            sink.write(update);
            List<WriteResult> updated = sink.prepareCommit(2).get().getResults();
            assertEquals(List.of(1), updated.get(0).getDeleteFiles().get(0).equalityFieldIds());
            commit(updated);
            try (CloseableIterable<Record> rows = IcebergGenerics.read(table).build()) {
                Record row = rows.iterator().next();
                assertEquals(7, row.getField("restored_key"));
                assertEquals(80, row.getField("a"));
                assertEquals(90, row.getField("b"));
            }
            SeaTunnelRow delete = new SeaTunnelRow(new Object[] {7, 80, 90});
            delete.setRowKind(RowKind.DELETE);
            sink.write(delete);
            commit(sink.prepareCommit(3).get().getResults());
            try (CloseableIterable<Record> rows = IcebergGenerics.read(table).build()) {
                assertEquals(false, rows.iterator().hasNext());
            }
        } finally {
            sink.close();
        }
    }

    private void commit(List<WriteResult> results) {
        RowDelta delta = table.newRowDelta();
        for (WriteResult result : results) {
            result.getDataFiles().forEach(delta::addRows);
            result.getDeleteFiles().forEach(delta::addDeletes);
        }
        delta.commit();
    }

    private void configureEquality(String name) {
        writer.complete();
        Map<String, Object> options = new HashMap<>();
        options.put("iceberg.catalog.config", Collections.emptyMap());
        options.put("iceberg.table.schema-evolution-enabled", true);
        options.put("iceberg.table.upsert-mode-enabled", true);
        options.put("iceberg.table.primary-keys", name);
        config = new IcebergSinkConfig(ReadonlyConfig.fromMap(options));
        writer = new IcebergRecordWriter(table, new IcebergWriterFactory(null, config), config);
    }

    private static TableSchema primaryKeySchema(String name) {
        return TableSchema.builder()
                .column(column(name))
                .column(column("a"))
                .column(column("b"))
                .primaryKey(PrimaryKey.of("pk", List.of(name)))
                .build();
    }

    private static CatalogTable catalogTable(TableSchema schema) {
        return CatalogTable.of(ID, schema, Collections.emptyMap(), Collections.emptyList(), null);
    }

    private IcebergTableLoader loader(Table target) {
        return new IcebergTableLoader(
                new IcebergCatalogLoader(config),
                org.apache.iceberg.catalog.TableIdentifier.of("default", "positions")) {
            @Override
            public Table loadTable() {
                return target;
            }

            @Override
            public void close() {}
        };
    }

    private static void assertEqualityDelete(
            IcebergRecordWriter target, SeaTunnelRowType rowType, int fieldId) {
        Object[] values = new Object[rowType.getTotalFields()];
        for (int i = 0; i < values.length; i++) values[i] = i + 100;
        SeaTunnelRow row = new SeaTunnelRow(values);
        row.setRowKind(RowKind.DELETE);
        target.write(row, rowType);
        List<WriteResult> results = target.complete();
        List<Integer> ids =
                results.stream()
                        .flatMap(result -> result.getDeleteFiles().stream())
                        .filter(file -> file.equalityFieldIds() != null)
                        .findFirst()
                        .get()
                        .equalityFieldIds();
        assertEquals(List.of(fieldId), ids);
    }

    private void apply(SchemaChangeEvent event) {
        source = new TableSchemaChangeEventDispatcher().reset(source).apply(event);
        writer.applySchemaChange(source.toPhysicalRowDataType(), event);
    }

    private void assertOrderAndValues(String... names) {
        assertEquals(
                List.of(names),
                table.schema().columns().stream()
                        .map(Types.NestedField::name)
                        .collect(Collectors.toList()));
        Object[] values = new Object[names.length];
        for (int i = 0; i < names.length; i++) values[i] = 100 + i;
        Record record =
                new RowConverter(table, config)
                        .convert(new SeaTunnelRow(values), source.toPhysicalRowDataType());
        for (int i = 0; i < names.length; i++)
            assertEquals(100 + i, record.getField(names[i]), names[i]);
    }

    private static PhysicalColumn column(String name) {
        return PhysicalColumn.of(name, BasicType.INT_TYPE, (Long) null, true, null, null);
    }
}
