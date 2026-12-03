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

package org.apache.seatunnel.transform.table;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.ConfigValidator;
import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.configuration.util.OptionValidationException;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.schema.event.AlterTableAddColumnEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableChangeColumnEvent;
import org.apache.seatunnel.api.table.schema.event.RestoreTableSchemaEvent;
import org.apache.seatunnel.api.table.schema.event.SchemaChangeEvent;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.transform.rename.FieldRenameMultiCatalogTransform;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

class TableFilterTransformFactoryTest {

    @Test
    void excludedTablesDoNotForwardSchemaChangeEvents() {
        CatalogTable ignored =
                CatalogTable.of(
                        TableIdentifier.of("catalog", "database", "ignored"),
                        TableSchema.builder()
                                .column(
                                        PhysicalColumn.of(
                                                "Id", BasicType.INT_TYPE, 10L, false, null, ""))
                                .build(),
                        Map.of(),
                        List.of(),
                        "");
        TableFilterMultiCatalogTransform filter =
                new TableFilterMultiCatalogTransform(
                        List.of(ignored), ReadonlyConfig.fromMap(Map.of("table_pattern", "users")));
        AlterTableAddColumnEvent add =
                AlterTableAddColumnEvent.add(
                        ignored.getTableId(),
                        PhysicalColumn.of("Extra", BasicType.STRING_TYPE, 64L, true, null, ""));
        Assertions.assertNull(filter.mapSchemaChangeEvent(add));
        Assertions.assertTrue(filter.getProducedCatalogTables().isEmpty());
    }

    @Test
    void filteredDynamicFieldsKeepAuthoritativeOrderThroughAddRenameAndRestore() {
        TableIdentifier identifier = TableIdentifier.of("catalog", "database", "users");
        CatalogTable initial =
                CatalogTable.of(
                        identifier,
                        TableSchema.builder()
                                .column(
                                        PhysicalColumn.of(
                                                "Id", BasicType.INT_TYPE, 10L, false, null, ""))
                                .column(
                                        PhysicalColumn.of(
                                                "Name", BasicType.STRING_TYPE, 64L, true, null, ""))
                                .build(),
                        Map.of(),
                        List.of(),
                        "");
        TableFilterMultiCatalogTransform filter =
                new TableFilterMultiCatalogTransform(
                        List.of(initial), ReadonlyConfig.fromMap(Map.of("table_pattern", "users")));
        FieldRenameMultiCatalogTransform fields =
                new FieldRenameMultiCatalogTransform(
                        filter.getProducedCatalogTables(),
                        ReadonlyConfig.fromMap(Map.of("convert_case", "UPPER")));
        AlterTableAddColumnEvent add =
                AlterTableAddColumnEvent.addFirst(
                        identifier,
                        PhysicalColumn.of("Extra", BasicType.STRING_TYPE, 64L, true, null, ""));
        CatalogTable added =
                CatalogTable.of(
                        identifier,
                        TableSchema.builder()
                                .column(add.getColumn())
                                .columns(initial.getTableSchema().getColumns())
                                .build(),
                        Map.of(),
                        List.of(),
                        "");
        add.setChangeAfter(added);
        SchemaChangeEvent mapped = filter.mapSchemaChangeEvent(add);
        Assertions.assertArrayEquals(
                new String[] {"Extra", "Id", "Name"},
                filter.getProducedCatalogTables().get(0).getTableSchema().getFieldNames());
        fields.setInputCatalogTables(filter.getProducedCatalogTables());
        mapped = fields.mapSchemaChangeEvent(mapped);
        Assertions.assertArrayEquals(
                new String[] {"EXTRA", "ID", "NAME"},
                mapped.getChangeAfter().getTableSchema().getFieldNames());
        AlterTableChangeColumnEvent rename =
                AlterTableChangeColumnEvent.change(
                        identifier,
                        "Extra",
                        PhysicalColumn.of("Renamed", BasicType.STRING_TYPE, 64L, true, null, ""));
        CatalogTable renamed =
                CatalogTable.of(
                        identifier,
                        TableSchema.builder()
                                .column(rename.getColumn())
                                .columns(initial.getTableSchema().getColumns())
                                .build(),
                        Map.of(),
                        List.of(),
                        "");
        rename.setChangeAfter(renamed);
        mapped = filter.mapSchemaChangeEvent(rename);
        fields.setInputCatalogTables(filter.getProducedCatalogTables());
        mapped = fields.mapSchemaChangeEvent(mapped);
        Assertions.assertArrayEquals(
                new String[] {"RENAMED", "ID", "NAME"},
                mapped.getChangeAfter().getTableSchema().getFieldNames());
        mapped = filter.mapSchemaChangeEvent(new RestoreTableSchemaEvent(added));
        fields.setInputCatalogTables(filter.getProducedCatalogTables());
        mapped = fields.mapSchemaChangeEvent(mapped);
        Assertions.assertArrayEquals(
                new String[] {"EXTRA", "ID", "NAME"},
                mapped.getChangeAfter().getTableSchema().getFieldNames());
        SeaTunnelRow row = new SeaTunnelRow(new Object[] {"extra", 1, "name"});
        row.setTableId(initial.getTablePath().getFullName());
        Assertions.assertArrayEquals(row.getFields(), fields.map(filter.map(row)).getFields());
    }

    private final OptionRule rule = new TableFilterTransformFactory().optionRule();

    private void validate(Map<String, Object> config) {
        ConfigValidator.of(ReadonlyConfig.fromMap(config)).validate(rule);
    }

    @Test
    void testValidWithTablePattern() {
        Map<String, Object> cfg = new HashMap<>();
        cfg.put("table_pattern", "user_.*");
        Assertions.assertDoesNotThrow(() -> validate(cfg));
    }

    @Test
    void testValidWithDatabasePattern() {
        Map<String, Object> cfg = new HashMap<>();
        cfg.put("database_pattern", "prod_.*");
        Assertions.assertDoesNotThrow(() -> validate(cfg));
    }

    @Test
    void testValidWithSchemaPattern() {
        Map<String, Object> cfg = new HashMap<>();
        cfg.put("schema_pattern", "public");
        Assertions.assertDoesNotThrow(() -> validate(cfg));
    }

    @Test
    void testInvalidDatabasePatternFails() {
        Map<String, Object> cfg = new HashMap<>();
        cfg.put("database_pattern", "[unclosed");
        Assertions.assertThrows(OptionValidationException.class, () -> validate(cfg));
    }

    @Test
    void testInvalidSchemaPatternFails() {
        Map<String, Object> cfg = new HashMap<>();
        cfg.put("schema_pattern", "(missing_paren");
        Assertions.assertThrows(OptionValidationException.class, () -> validate(cfg));
    }

    @Test
    void testInvalidTablePatternFails() {
        Map<String, Object> cfg = new HashMap<>();
        cfg.put("table_pattern", "*invalid");
        Assertions.assertThrows(OptionValidationException.class, () -> validate(cfg));
    }

    @Test
    void testPatternModeWithTablePatternValid() {
        Map<String, Object> cfg = new HashMap<>();
        cfg.put("pattern_mode", "EXCLUDE");
        cfg.put("table_pattern", "tmp_.*");
        Assertions.assertDoesNotThrow(() -> validate(cfg));
    }
}
