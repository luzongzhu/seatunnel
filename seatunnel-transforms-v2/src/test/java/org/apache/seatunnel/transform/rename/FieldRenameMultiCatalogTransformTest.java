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

package org.apache.seatunnel.transform.rename;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.PrimaryKey;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.schema.event.AlterTableAddColumnEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableChangeColumnEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableColumnsEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableDropColumnEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableModifyColumnEvent;
import org.apache.seatunnel.api.table.schema.event.RestoreTableSchemaEvent;
import org.apache.seatunnel.api.table.schema.event.SchemaChangeEvent;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.api.transform.SeaTunnelTransform;
import org.apache.seatunnel.transform.common.IdentityMapTransform;
import org.apache.seatunnel.transform.common.TransformCommonOptions;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;

class FieldRenameMultiCatalogTransformTest {

    @Test
    void dynamicFieldsKeepSchemaRowsAndEventsInOrder() {
        for (ConvertCase convertCase : ConvertCase.values()) {
            CatalogTable initial = table("Id", "Name");
            FieldRenameMultiCatalogTransform fields =
                    new FieldRenameMultiCatalogTransform(
                            List.of(initial),
                            ReadonlyConfig.fromMap(Map.of("convert_case", convertCase.name())));
            TableRenameMultiCatalogTransform tables =
                    new TableRenameMultiCatalogTransform(
                            fields.getProducedCatalogTables(),
                            ReadonlyConfig.fromMap(Map.of("prefix", "ods_")));

            AlterTableAddColumnEvent add =
                    AlterTableAddColumnEvent.addAfter(
                            initial.getTableId(),
                            PhysicalColumn.of(
                                    "Extra", BasicType.STRING_TYPE, 64L, true, null, "extra"),
                            "Id");
            add.setChangeAfter(table("Id", "Extra", "Name"));
            SchemaChangeEvent output = through(fields, tables, add);
            assertOutput(fields, tables, output, convertCase, "Id", "Extra", "Name");
            Assertions.assertEquals(
                    convert("Id", convertCase),
                    ((AlterTableAddColumnEvent) output).getAfterColumn());

            AlterTableChangeColumnEvent rename =
                    AlterTableChangeColumnEvent.changeAfter(
                            initial.getTableId(),
                            "Extra",
                            PhysicalColumn.of(
                                    "Renamed", BasicType.STRING_TYPE, 64L, true, null, "extra"),
                            "Id");
            rename.setChangeAfter(table("Id", "Renamed", "Name"));
            output = through(fields, tables, rename);
            assertOutput(fields, tables, output, convertCase, "Id", "Renamed", "Name");
            Assertions.assertEquals(
                    convert("Extra", convertCase),
                    ((AlterTableChangeColumnEvent) output).getOldColumn());
            Assertions.assertEquals(
                    convert("Renamed", convertCase),
                    ((AlterTableChangeColumnEvent) output).getColumn().getName());

            AlterTableModifyColumnEvent modify =
                    AlterTableModifyColumnEvent.modifyFirst(
                            initial.getTableId(),
                            PhysicalColumn.of(
                                    "Renamed", BasicType.INT_TYPE, 10L, true, null, "changed"));
            modify.setTypeChanged(true);
            CatalogTable modified =
                    CatalogTable.of(
                            initial.getTableId(),
                            TableSchema.builder()
                                    .column(modify.getColumn())
                                    .column(initial.getTableSchema().getColumn("Id"))
                                    .column(initial.getTableSchema().getColumn("Name"))
                                    .primaryKey(initial.getTableSchema().getPrimaryKey())
                                    .build(),
                            Map.of(),
                            List.of(),
                            "comment");
            modify.setChangeAfter(modified);
            output = through(fields, tables, modify);
            assertOutput(fields, tables, output, convertCase, "Renamed", "Id", "Name");
            Assertions.assertEquals(
                    Boolean.TRUE, ((AlterTableModifyColumnEvent) output).getTypeChanged());
            Assertions.assertEquals(
                    BasicType.INT_TYPE,
                    output.getChangeAfter().getTableSchema().getColumns().get(0).getDataType());

            AlterTableDropColumnEvent drop =
                    new AlterTableDropColumnEvent(initial.getTableId(), "Renamed");
            drop.setChangeAfter(initial);
            output = through(fields, tables, drop);
            assertOutput(fields, tables, output, convertCase, "Id", "Name");

            RestoreTableSchemaEvent restore =
                    new RestoreTableSchemaEvent(table("Id", "Restored", "Name"));
            restore.setJobId("job");
            restore.setStatement("restore");
            restore.setSourceDialectName("MySQL");
            output = through(fields, tables, restore);
            assertOutput(fields, tables, output, convertCase, "Id", "Restored", "Name");
            Assertions.assertInstanceOf(RestoreTableSchemaEvent.class, output);
            Assertions.assertEquals("job", ((RestoreTableSchemaEvent) output).getJobId());
            Assertions.assertEquals("restore", ((RestoreTableSchemaEvent) output).getStatement());

            SeaTunnelRow row = new SeaTunnelRow(new Object[] {9L, "restored", "value"});
            row.setTableId(initial.getTablePath().getFullName());
            row.setRowKind(RowKind.UPDATE_AFTER);
            SeaTunnelRow mapped = tables.map(fields.map(row));
            Assertions.assertArrayEquals(row.getFields(), mapped.getFields());
            Assertions.assertEquals(RowKind.UPDATE_AFTER, mapped.getRowKind());
            Assertions.assertEquals(output.tablePath().getFullName(), mapped.getTableId());
        }
    }

    @Test
    void batchEventsWithoutChangeAfterRefreshCachedSchema() {
        CatalogTable initial = table("Id", "Name");
        FieldRenameMultiCatalogTransform fields =
                new FieldRenameMultiCatalogTransform(
                        List.of(initial), ReadonlyConfig.fromMap(Map.of("convert_case", "UPPER")));
        fields.getProducedCatalogTables();
        AlterTableColumnsEvent batch =
                new AlterTableColumnsEvent(initial.getTableId())
                        .addEvent(
                                AlterTableAddColumnEvent.addFirst(
                                        initial.getTableId(),
                                        PhysicalColumn.of(
                                                "Added",
                                                BasicType.STRING_TYPE,
                                                64L,
                                                true,
                                                null,
                                                "")))
                        .addEvent(
                                AlterTableChangeColumnEvent.change(
                                        initial.getTableId(),
                                        "Name",
                                        PhysicalColumn.of(
                                                "NewName",
                                                BasicType.STRING_TYPE,
                                                64L,
                                                true,
                                                null,
                                                "")));
        SchemaChangeEvent output = fields.mapSchemaChangeEvent(batch);
        Assertions.assertArrayEquals(
                new String[] {"ADDED", "ID", "NEWNAME"},
                fields.getProducedCatalogTable().getTableSchema().getFieldNames());
        Assertions.assertEquals(fields.getProducedCatalogTable(), output.getChangeAfter());
        Assertions.assertEquals(
                "NAME",
                ((AlterTableChangeColumnEvent) ((AlterTableColumnsEvent) output).getEvents().get(1))
                        .getOldColumn());
    }

    @Test
    void upstreamProjectionIsAuthoritativeForUnmappedRename() {
        CatalogTable projected = table("Id");
        FieldRenameMultiCatalogTransform fields =
                new FieldRenameMultiCatalogTransform(
                        List.of(projected),
                        ReadonlyConfig.fromMap(Map.of("convert_case", "UPPER")));
        fields.setInputCatalogTables(List.of(projected));
        AlterTableChangeColumnEvent rename =
                AlterTableChangeColumnEvent.change(
                        projected.getTableId(),
                        "Unmapped",
                        PhysicalColumn.of("Other", BasicType.STRING_TYPE, 64L, true, null, ""));
        rename.setChangeAfter(projected);
        SchemaChangeEvent output = fields.mapSchemaChangeEvent(rename);
        Assertions.assertArrayEquals(
                new String[] {"ID"}, output.getChangeAfter().getTableSchema().getFieldNames());
    }

    @Test
    void caseConversionRejectsCollisionsAtCreationAndDuringDdl() {
        FieldRenameMultiCatalogTransform fields =
                new FieldRenameMultiCatalogTransform(
                        List.of(table("Id", "Name")),
                        ReadonlyConfig.fromMap(Map.of("convert_case", "UPPER")));
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () ->
                        new FieldRenameMultiCatalogTransform(
                                List.of(table("Id", "ID")),
                                ReadonlyConfig.fromMap(Map.of("convert_case", "UPPER"))));
        AlterTableAddColumnEvent add =
                AlterTableAddColumnEvent.add(
                        table("Id").getTableId(),
                        PhysicalColumn.of("ID", BasicType.STRING_TYPE, 64L, true, null, ""));
        add.setChangeAfter(table("Id", "ID", "Name"));
        Assertions.assertThrows(
                IllegalArgumentException.class, () -> fields.mapSchemaChangeEvent(add));
    }

    private static SchemaChangeEvent through(
            FieldRenameMultiCatalogTransform fields,
            TableRenameMultiCatalogTransform tables,
            SchemaChangeEvent event) {
        SchemaChangeEvent mapped = fields.mapSchemaChangeEvent(event);
        tables.setInputCatalogTables(fields.getProducedCatalogTables());
        return tables.mapSchemaChangeEvent(mapped);
    }

    private static void assertOutput(
            FieldRenameMultiCatalogTransform fields,
            TableRenameMultiCatalogTransform tables,
            SchemaChangeEvent event,
            ConvertCase mode,
            String... names) {
        String[] expected =
                Arrays.stream(names).map(name -> convert(name, mode)).toArray(String[]::new);
        Assertions.assertArrayEquals(
                expected, fields.getProducedCatalogTable().getTableSchema().getFieldNames());
        Assertions.assertArrayEquals(
                expected, tables.getProducedCatalogTable().getTableSchema().getFieldNames());
        Assertions.assertEquals(tables.getProducedCatalogTable(), event.getChangeAfter());
        Assertions.assertEquals(tables.getProducedCatalogTable().getTablePath(), event.tablePath());
        Assertions.assertEquals(
                List.of(convert("Id", mode)),
                event.getChangeAfter().getTableSchema().getPrimaryKey().getColumnNames());
    }

    private static String convert(String name, ConvertCase mode) {
        return mode == ConvertCase.UPPER
                ? name.toUpperCase(Locale.ROOT)
                : name.toLowerCase(Locale.ROOT);
    }

    private static CatalogTable table(String... names) {
        TableSchema.Builder schema = TableSchema.builder();
        for (String name : names) {
            schema.column(
                    PhysicalColumn.of(
                            name,
                            name.equals("Id") ? BasicType.LONG_TYPE : BasicType.STRING_TYPE,
                            64L,
                            !name.equals("Id"),
                            null,
                            name));
        }
        return CatalogTable.of(
                TableIdentifier.of("catalog", "database", "source"),
                schema.primaryKey(PrimaryKey.of("pk", List.of("Id"))).build(),
                Map.of(),
                List.of(),
                "comment");
    }

    @Test
    void testCreateIdentityTransform() {
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"id", "name"},
                        new org.apache.seatunnel.api.table.type.SeaTunnelDataType[] {
                            BasicType.INT_TYPE, BasicType.STRING_TYPE
                        });
        CatalogTable catalogTable =
                CatalogTableUtil.getCatalogTable("test", "test", "test", "test", rowType);
        List<CatalogTable> tables = Collections.singletonList(catalogTable);
        ReadonlyConfig config =
                ReadonlyConfig.fromMap(
                        Collections.singletonMap(
                                TransformCommonOptions.TABLE_MATCH_REGEX.key(), ".exclude"));

        TestRenameMultiCatalogTransform transform =
                new TestRenameMultiCatalogTransform(tables, config);

        Assertions.assertInstanceOf(
                IdentityMapTransform.class,
                transform
                        .getTransformMap()
                        .get(tables.get(0).getTableId().toTablePath().toString()));
    }

    private static class TestRenameMultiCatalogTransform extends FieldRenameMultiCatalogTransform {

        private TestRenameMultiCatalogTransform(
                List<CatalogTable> inputCatalogTables, ReadonlyConfig config) {
            super(inputCatalogTables, config);
        }

        private Map<String, SeaTunnelTransform<SeaTunnelRow>> getTransformMap() {
            return this.transformMap;
        }
    }
}
