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

package org.apache.seatunnel.connectors.seatunnel.jdbc.sink;

import org.apache.seatunnel.api.common.error.RowErrorCollector;
import org.apache.seatunnel.api.common.error.RowErrorEvent;
import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.event.DefaultEventProcessor;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.sink.multitablesink.MultiTableSinkWriter;
import org.apache.seatunnel.api.sink.multitablesink.SinkIdentifier;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.Column;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.PrimaryKey;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.factory.TableSinkFactoryContext;
import org.apache.seatunnel.api.table.schema.event.AlterTableAddColumnEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableChangeColumnEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableColumnsEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableDropColumnEvent;
import org.apache.seatunnel.api.table.schema.event.RestoreTableSchemaEvent;
import org.apache.seatunnel.api.table.schema.event.SchemaChangeEvent;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.utils.function.RunnableWithException;
import org.apache.seatunnel.connectors.seatunnel.jdbc.config.JdbcConnectionConfig;
import org.apache.seatunnel.connectors.seatunnel.jdbc.config.JdbcSinkConfig;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.sqlite.SqliteDialect;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Real JDBC regression coverage for shared physical sink routing. Two different upstream tables can
 * collapse into one physical sink table through a sink-table template, so a DDL emitted for {@code
 * dbA.users} must also rebuild {@code dbB.users}'s JDBC writer before the sibling starts writing
 * with the new schema.
 */
class JdbcSinkWriterSharedPhysicalTableSchemaChangeTest {

    @Test
    void factoryRecordsInheritedEqualAndIndependentConfiguredKeyIdentity() throws Exception {
        String jdbcUrl = "jdbc:sqlite:" + tempDir.resolve("factory-key-identity.db");
        try (Connection connection = DriverManager.getConnection(jdbcUrl);
                Statement statement = connection.createStatement()) {
            statement.execute("CREATE TABLE shared_users (a INTEGER,b INTEGER,PRIMARY KEY(a,b))");
        }
        for (List<String> configured :
                List.of(List.<String>of(), List.of("a", "b"), List.of("b", "a"), List.of("b"))) {
            TableSchema schema =
                    TableSchema.builder()
                            .columns(List.of(intColumn("a"), intColumn("b")))
                            .primaryKey(PrimaryKey.of("source_pk", List.of("a", "b")))
                            .build();
            CatalogTable source =
                    CatalogTable.of(
                            TableIdentifier.of("catalog", "dbA", "users"),
                            schema,
                            new LinkedHashMap<>(),
                            List.of(),
                            "");
            Map<String, Object> options = new LinkedHashMap<>();
            options.put("url", jdbcUrl);
            options.put("driver", "org.sqlite.JDBC");
            options.put("database", "main");
            options.put("table", "shared_users");
            options.put("schema_save_mode", "CREATE_SCHEMA_WHEN_NOT_EXIST");
            options.put("data_save_mode", "APPEND_DATA");
            options.put("generate_sink_sql", true);
            if (!configured.isEmpty()) options.put("primary_keys", configured);
            JdbcSink sink =
                    (JdbcSink)
                            new JdbcSinkFactory()
                                    .createSink(
                                            new TableSinkFactoryContext(
                                                    source,
                                                    ReadonlyConfig.fromMap(options),
                                                    getClass().getClassLoader()))
                                    .createSink();
            AbstractJdbcSinkWriter<?> writer = sink.createWriter(new TestSinkWriterContext());
            assertEquals(configured.size() != 1, writer.jdbcSinkConfig.isPrimaryKeysFromSource());
        }
    }

    @Test
    void sharedReplicasFlushBeforeOnePhysicalBatchRenameAndKeepKeyIdentity() throws Exception {
        verifySharedReplicaBatchRename(true);
    }

    @Test
    void sharedReplicasWithoutChangeAfterExecutePhysicalBatchOnce() throws Exception {
        verifySharedReplicaBatchRename(false);
    }

    private void verifySharedReplicaBatchRename(boolean withChangeAfter) throws Exception {
        String jdbcUrl = "jdbc:sqlite:" + tempDir.resolve("replica-cycle.db");
        try (Connection connection = DriverManager.getConnection(jdbcUrl);
                Statement statement = connection.createStatement()) {
            statement.execute("CREATE TABLE shared_users (a INTEGER PRIMARY KEY, b INTEGER)");
        }
        TableSchema initial =
                TableSchema.builder()
                        .columns(List.of(intColumn("a"), intColumn("b")))
                        .primaryKey(PrimaryKey.of("pk", List.of("a")))
                        .build();
        JdbcSinkConfig config = buildSinkConfig(jdbcUrl);
        config.setPrimaryKeys(List.of("a"));
        config.setEnableUpsert(true);
        TestSinkWriterContext firstContext = new TestSinkWriterContext(),
                secondContext = new TestSinkWriterContext();
        SchemaSqliteDialect firstDialect = new SchemaSqliteDialect(),
                secondDialect = new SchemaSqliteDialect();
        JdbcSinkWriter first =
                new JdbcSinkWriter(
                        SHARED_SINK_TABLE,
                        firstContext,
                        firstDialect,
                        config,
                        initial,
                        null,
                        0,
                        true);
        JdbcSinkWriter second =
                new JdbcSinkWriter(
                        SHARED_SINK_TABLE,
                        secondContext,
                        secondDialect,
                        config,
                        initial,
                        null,
                        0,
                        true);
        firstDialect.refreshSchema = () -> refreshSqliteSchema(first);
        secondDialect.refreshSchema = () -> refreshSqliteSchema(second);
        Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> writers = new LinkedHashMap<>();
        SinkIdentifier firstId = SinkIdentifier.of(SOURCE_A, 0),
                secondId = SinkIdentifier.of(SOURCE_A, 1);
        writers.put(firstId, first);
        writers.put(secondId, second);
        MultiTableSinkWriter coordinator =
                new MultiTableSinkWriter(
                        writers, 2, Map.of(firstId, firstContext, secondId, secondContext));
        try {
            first.write(insertRow(SOURCE_A, 1, 10));
            second.write(insertRow(SOURCE_A, 2, 20));
            TableIdentifier identifier =
                    TableIdentifier.of("catalog", TablePath.of("dbA", "users"));
            AlterTableColumnsEvent swap =
                    new AlterTableColumnsEvent(identifier)
                            .addEvent(
                                    AlterTableChangeColumnEvent.change(
                                            identifier, "a", intColumn("tmp")))
                            .addEvent(
                                    AlterTableChangeColumnEvent.change(
                                            identifier, "b", intColumn("a")))
                            .addEvent(
                                    AlterTableChangeColumnEvent.change(
                                            identifier, "tmp", intColumn("b")));
            TableSchema swapped =
                    TableSchema.builder()
                            .columns(List.of(intColumn("b"), intColumn("a")))
                            .primaryKey(PrimaryKey.of("pk", List.of("b")))
                            .build();
            if (withChangeAfter)
                swap.setChangeAfter(CatalogTable.of(identifier, swapped, Map.of(), List.of(), ""));
            try {
                coordinator.applySchemaChange(swap);
            } catch (Exception failure) {
                throw new AssertionError(
                        "first="
                                + first.jdbcSinkConfig.getPrimaryKeys()
                                + ", second="
                                + second.jdbcSinkConfig.getPrimaryKeys()
                                + ", columns="
                                + queryColumnNames(jdbcUrl),
                        failure);
            }
            assertEquals(List.of("b", "a"), queryColumnNames(jdbcUrl));
            assertEquals(List.of("b"), first.tableSchema.getPrimaryKey().getColumnNames());
            assertEquals(List.of("b"), second.tableSchema.getPrimaryKey().getColumnNames());
            SeaTunnelRow update = insertRow(SOURCE_A, 1, 99);
            update.setRowKind(RowKind.UPDATE_AFTER);
            coordinator.write(update);
            SeaTunnelRow delete = insertRow(SOURCE_A, 2, 20);
            delete.setRowKind(RowKind.DELETE);
            coordinator.write(delete);
            coordinator.prepareCommit(1L);
            try (Connection connection = DriverManager.getConnection(jdbcUrl);
                    Statement statement = connection.createStatement();
                    ResultSet rows = statement.executeQuery("SELECT b,a FROM shared_users")) {
                assertEquals(true, rows.next());
                assertEquals(1, rows.getInt(1));
                assertEquals(99, rows.getInt(2));
                assertEquals(false, rows.next());
            }
        } finally {
            coordinator.close();
        }
    }

    @Test
    void runtimeRetryDerivesKeysFromTheSameBeforeSchemaUntilFormatOpens() throws Exception {
        String jdbcUrl = "jdbc:sqlite:" + tempDir.resolve("runtime-retry.db");
        try (Connection connection = DriverManager.getConnection(jdbcUrl);
                Statement statement = connection.createStatement()) {
            statement.execute("CREATE TABLE shared_users (a INTEGER PRIMARY KEY,b INTEGER)");
        }
        TableSchema initial =
                TableSchema.builder()
                        .columns(List.of(intColumn("a"), intColumn("b")))
                        .primaryKey(PrimaryKey.of("pk", List.of("a")))
                        .build();
        JdbcSinkConfig config = buildSinkConfig(jdbcUrl);
        config.setPrimaryKeys(List.of("a"));
        config.setEnableUpsert(true);
        SchemaSqliteDialect dialect = new SchemaSqliteDialect();
        JdbcSinkWriter writer =
                new JdbcSinkWriter(
                        SHARED_SINK_TABLE,
                        new TestSinkWriterContext(),
                        dialect,
                        config,
                        initial,
                        null,
                        0,
                        true);
        dialect.refreshSchema = () -> refreshSqliteSchema(writer);
        try {
            writer.write(insertRow(SOURCE_A, 1, 10));
            writer.prepareCommit();
            TableIdentifier identifier = TableIdentifier.of("catalog", "dbA", "users");
            AlterTableColumnsEvent swap =
                    new AlterTableColumnsEvent(identifier)
                            .addEvent(
                                    AlterTableChangeColumnEvent.change(
                                            identifier, "a", intColumn("tmp")))
                            .addEvent(
                                    AlterTableChangeColumnEvent.change(
                                            identifier, "b", intColumn("a")))
                            .addEvent(
                                    AlterTableChangeColumnEvent.change(
                                            identifier, "tmp", intColumn("b")));
            TableSchema finalSchema =
                    TableSchema.builder()
                            .columns(List.of(intColumn("b"), intColumn("a")))
                            .primaryKey(PrimaryKey.of("pk", List.of("b")))
                            .build();
            swap.setChangeAfter(CatalogTable.of(identifier, finalSchema, Map.of(), List.of(), ""));
            try (Connection connection = DriverManager.getConnection(jdbcUrl)) {
                dialect.applySchemaChange(connection, SHARED_SINK_TABLE, swap);
            }
            dialect.failNextUpsert = true;
            assertThrows(
                    IllegalStateException.class, () -> writer.applySchemaChangeToRuntime(swap));
            assertEquals(List.of("a"), writer.jdbcSinkConfig.getPrimaryKeys());
            assertEquals(List.of("a"), writer.tableSchema.getPrimaryKey().getColumnNames());
            writer.applySchemaChangeToRuntime(swap);
            assertEquals(List.of("b"), writer.jdbcSinkConfig.getPrimaryKeys());
            SeaTunnelRow update = insertRow(SOURCE_A, 1, 42);
            update.setRowKind(RowKind.UPDATE_AFTER);
            writer.write(update);
            writer.prepareCommit();
            try (Connection connection = DriverManager.getConnection(jdbcUrl);
                    Statement statement = connection.createStatement();
                    ResultSet rows = statement.executeQuery("SELECT b,a FROM shared_users")) {
                assertEquals(true, rows.next());
                assertEquals(1, rows.getInt(1));
                assertEquals(42, rows.getInt(2));
                assertEquals(false, rows.next());
            }
        } finally {
            writer.close();
        }
    }

    @Test
    void restoreUsesSourceKeyIdentityWhenItsOldNameIsReused() throws Exception {
        String jdbcUrl = "jdbc:sqlite:" + tempDir.resolve("restore-key-cycle.db");
        try (Connection connection = DriverManager.getConnection(jdbcUrl);
                Statement statement = connection.createStatement()) {
            statement.execute("CREATE TABLE shared_users (b INTEGER PRIMARY KEY, a INTEGER)");
        }
        TableSchema initial =
                TableSchema.builder()
                        .columns(List.of(intColumn("a"), intColumn("b")))
                        .primaryKey(PrimaryKey.of("pk", List.of("a")))
                        .build();
        JdbcSinkConfig config = buildSinkConfig(jdbcUrl);
        config.setPrimaryKeys(List.of("a"));
        config.setEnableUpsert(true);
        JdbcSinkWriter writer =
                new JdbcSinkWriter(
                        SHARED_SINK_TABLE,
                        new TestSinkWriterContext(),
                        new SchemaSqliteDialect(),
                        config,
                        initial,
                        null,
                        0,
                        true);
        try {
            TableSchema restored =
                    TableSchema.builder()
                            .columns(List.of(intColumn("b"), intColumn("a")))
                            .primaryKey(PrimaryKey.of("pk", List.of("b")))
                            .build();
            writer.applySchemaChange(
                    new RestoreTableSchemaEvent(
                            CatalogTable.of(
                                    TableIdentifier.of("catalog", "dbA", "users"),
                                    restored,
                                    Map.of(),
                                    List.of(),
                                    "")));
            assertEquals(List.of("b"), writer.tableSchema.getPrimaryKey().getColumnNames());
            assertEquals(Optional.of(0), writer.primaryKey());
        } finally {
            writer.close();
        }
    }

    @Test
    void ordinaryDdlKeepsConfiguredTargetPrimaryKeyDifferentFromSource() throws Exception {
        String jdbcUrl = "jdbc:sqlite:" + tempDir.resolve("configured-target-key.db");
        try (Connection connection = DriverManager.getConnection(jdbcUrl);
                Statement statement = connection.createStatement()) {
            statement.execute("CREATE TABLE shared_users (id INTEGER, name TEXT PRIMARY KEY)");
        }
        TableSchema initial =
                TableSchema.builder()
                        .columns(Arrays.asList(intColumn("id"), stringColumn("name")))
                        .primaryKey(PrimaryKey.of("configured", List.of("name")))
                        .build();
        JdbcSinkConfig config = buildSinkConfig(jdbcUrl);
        config.setPrimaryKeys(List.of("name"));
        config.setPrimaryKeysFromSource(false);
        config.setEnableUpsert(true);
        JdbcSinkWriter writer =
                new JdbcSinkWriter(
                        SHARED_SINK_TABLE,
                        new TestSinkWriterContext(),
                        new SchemaSqliteDialect(),
                        config,
                        initial,
                        null,
                        1,
                        true);
        try {
            AlterTableAddColumnEvent add =
                    AlterTableAddColumnEvent.add(
                            TableIdentifier.of("catalog", TablePath.of("dbA", "users")),
                            stringColumn("extra"));
            TableSchema sourceSchema =
                    TableSchema.builder()
                            .columns(initial.getColumns())
                            .column(add.getColumn())
                            .primaryKey(PrimaryKey.of("source", List.of("id")))
                            .build();
            add.setChangeAfter(
                    CatalogTable.of(add.tableIdentifier(), sourceSchema, Map.of(), List.of(), ""));
            writer.applySchemaChange(add);
            assertEquals(List.of("name"), config.getPrimaryKeys());
            assertEquals(Optional.of(1), writer.primaryKey());
            writer.write(insertRow(SOURCE_A, 1, "target-key", "first"));
            SeaTunnelRow update = insertRow(SOURCE_A, 2, "target-key", "updated");
            update.setRowKind(RowKind.UPDATE_AFTER);
            writer.write(update);
            writer.prepareCommit();
            try (Connection connection = DriverManager.getConnection(jdbcUrl);
                    Statement statement = connection.createStatement();
                    ResultSet rows =
                            statement.executeQuery("SELECT id,name,extra FROM shared_users")) {
                assertEquals(true, rows.next());
                assertEquals(2, rows.getInt(1));
                assertEquals("target-key", rows.getString(2));
                assertEquals("updated", rows.getString(3));
                assertEquals(false, rows.next());
            }
            AlterTableChangeColumnEvent renameSourceKey =
                    AlterTableChangeColumnEvent.change(
                            add.tableIdentifier(), "id", intColumn("source_id"));
            TableSchema renamedSource =
                    TableSchema.builder()
                            .columns(
                                    Arrays.asList(
                                            intColumn("source_id"),
                                            stringColumn("name"),
                                            stringColumn("extra")))
                            .primaryKey(PrimaryKey.of("source", List.of("source_id")))
                            .build();
            CatalogTable afterRename =
                    CatalogTable.of(add.tableIdentifier(), renamedSource, Map.of(), List.of(), "");
            renameSourceKey.setChangeAfter(afterRename);
            writer.applySchemaChange(renameSourceKey);
            assertEquals(List.of("name"), config.getPrimaryKeys());
            assertEquals(Optional.of(1), writer.primaryKey());
            writer.applySchemaChange(new RestoreTableSchemaEvent(afterRename));
            assertEquals(List.of("name"), config.getPrimaryKeys());
        } finally {
            writer.close();
        }
    }

    @Test
    void primaryKeyRenameReorderAndRestoreKeepRealUpdatesAndDeletesWorking() throws Exception {
        AtomicInteger successfulRows = new AtomicInteger();
        RowErrorCollector collector =
                new RowErrorCollector() {
                    @Override
                    public void collect(RowErrorEvent error) {
                        throw new AssertionError(error);
                    }

                    @Override
                    public void collectWriteSuccess(SeaTunnelRow row) {
                        successfulRows.incrementAndGet();
                    }
                };
        String jdbcUrl = "jdbc:sqlite:" + tempDir.resolve("evolving-primary-key.db");
        try (Connection connection = DriverManager.getConnection(jdbcUrl);
                Statement statement = connection.createStatement()) {
            statement.execute("CREATE TABLE shared_users (id INTEGER PRIMARY KEY, name TEXT)");
        }
        TableSchema initial =
                TableSchema.builder()
                        .columns(Arrays.asList(intColumn("id"), stringColumn("name")))
                        .primaryKey(PrimaryKey.of("pk", List.of("id")))
                        .build();
        JdbcSinkConfig config = buildSinkConfig(jdbcUrl);
        config.setPrimaryKeys(List.of("id"));
        config.setEnableUpsert(true);
        JdbcSinkWriter writer =
                new JdbcSinkWriter(
                        SHARED_SINK_TABLE,
                        new TestSinkWriterContext(collector),
                        new SchemaSqliteDialect(),
                        config,
                        initial,
                        null,
                        0,
                        true);
        try {
            writer.write(insertRow(SOURCE_A, 1, "buffered"));
            TableSchema renamed =
                    TableSchema.builder()
                            .columns(Arrays.asList(intColumn("new_id"), stringColumn("name")))
                            .primaryKey(PrimaryKey.of("pk", List.of("new_id")))
                            .build();
            AlterTableChangeColumnEvent rename =
                    AlterTableChangeColumnEvent.change(
                            TableIdentifier.of("catalog", TablePath.of("dbA", "users")),
                            "id",
                            intColumn("new_id"));
            rename.setChangeAfter(
                    CatalogTable.of(rename.tableIdentifier(), renamed, Map.of(), List.of(), ""));
            writer.applySchemaChange(rename);
            assertEquals(List.of("new_id"), writer.jdbcSinkConfig.getPrimaryKeys());
            SeaTunnelRow updated = insertRow(SOURCE_A, 1, "updated");
            updated.setRowKind(RowKind.UPDATE_AFTER);
            writer.write(updated);
            writer.prepareCommit();
            try (Connection connection = DriverManager.getConnection(jdbcUrl);
                    Statement statement = connection.createStatement();
                    ResultSet rows =
                            statement.executeQuery("SELECT new_id,name FROM shared_users")) {
                assertEquals(true, rows.next());
                assertEquals(1, rows.getInt(1));
                assertEquals("updated", rows.getString(2));
                assertEquals(false, rows.next());
            }
            TableSchema reordered =
                    TableSchema.builder()
                            .columns(
                                    Arrays.asList(
                                            stringColumn("prefix"),
                                            intColumn("new_id"),
                                            stringColumn("name")))
                            .primaryKey(PrimaryKey.of("pk", List.of("new_id")))
                            .build();
            try (Connection connection = DriverManager.getConnection(jdbcUrl);
                    Statement statement = connection.createStatement()) {
                statement.execute("ALTER TABLE shared_users ADD COLUMN prefix TEXT");
            }
            writer.applySchemaChangeToRuntime(
                    new RestoreTableSchemaEvent(
                            CatalogTable.of(
                                    rename.tableIdentifier(), reordered, Map.of(), List.of(), "")));
            assertEquals(Optional.of(1), writer.primaryKey());
            SeaTunnelRow deleted = insertRow(SOURCE_A, "prefix", 1, "updated");
            deleted.setRowKind(RowKind.DELETE);
            writer.write(deleted);
            writer.prepareCommit();
            try (Connection connection = DriverManager.getConnection(jdbcUrl);
                    Statement statement = connection.createStatement();
                    ResultSet rows = statement.executeQuery("SELECT COUNT(*) FROM shared_users")) {
                assertEquals(true, rows.next());
                assertEquals(0, rows.getInt(1));
            }
            assertEquals(3, successfulRows.get());
        } finally {
            writer.close();
        }
    }

    @Test
    void addFirstUsesAuthoritativeSchemaAndFlushesOldRowsBeforeSwitch() throws Exception {
        String jdbcUrl = "jdbc:sqlite:" + tempDir.resolve("authoritative-order.db");
        try (Connection connection = DriverManager.getConnection(jdbcUrl);
                Statement statement = connection.createStatement()) {
            statement.execute("CREATE TABLE shared_users (id INTEGER PRIMARY KEY, name TEXT)");
        }
        TableSchema initial =
                TableSchema.builder()
                        .columns(Arrays.asList(intColumn("id"), stringColumn("name")))
                        .primaryKey(PrimaryKey.of("pk", List.of("id")))
                        .build();
        JdbcSinkConfig config = buildSinkConfig(jdbcUrl);
        config.setPrimaryKeys(List.of("id"));
        config.setEnableUpsert(true);
        JdbcSinkWriter writer =
                new JdbcSinkWriter(
                        SHARED_SINK_TABLE,
                        new TestSinkWriterContext(),
                        new SchemaSqliteDialect(),
                        config,
                        initial,
                        null,
                        0,
                        true);
        try {
            writer.write(insertRow(SOURCE_A, 1, "old"));
            AlterTableAddColumnEvent add =
                    AlterTableAddColumnEvent.addFirst(
                            TableIdentifier.of("catalog", TablePath.of("dbA", "users")),
                            stringColumn("prefix"));
            // 实际上游布局可与原始位置提示不同，changeAfter 是行布局契约。
            TableSchema actual =
                    TableSchema.builder()
                            .columns(
                                    Arrays.asList(
                                            stringColumn("name"),
                                            stringColumn("prefix"),
                                            intColumn("id")))
                            .primaryKey(PrimaryKey.of("pk", List.of("id")))
                            .build();
            add.setChangeAfter(
                    CatalogTable.of(add.tableIdentifier(), actual, Map.of(), List.of(), ""));
            writer.applySchemaChange(add);
            assertEquals(Optional.of(2), writer.primaryKey());
            writer.write(insertRow(SOURCE_A, "new", "prefix", 2));
            writer.prepareCommit();
            try (Connection connection = DriverManager.getConnection(jdbcUrl);
                    Statement statement = connection.createStatement();
                    ResultSet rows =
                            statement.executeQuery(
                                    "SELECT id,name,prefix FROM shared_users ORDER BY id")) {
                assertEquals(true, rows.next());
                assertEquals("old", rows.getString(2));
                assertEquals(true, rows.next());
                assertEquals(2, rows.getInt(1));
                assertEquals("new", rows.getString(2));
                assertEquals("prefix", rows.getString(3));
            }
        } finally {
            writer.close();
        }
    }

    /** SQLite 原生支持 DDL；测试只补齐该方言尚未提供的类型转换入口。 */
    private static class SchemaSqliteDialect extends SqliteDialect {
        private List<String> batchKeys;
        private boolean failNextUpsert;
        private RunnableWithException refreshSchema;

        @Override
        public Optional<String> getUpsertStatement(
                String database, String table, String[] fields, String[] keys) {
            if (failNextUpsert) {
                failNextUpsert = false;
                throw new IllegalStateException("transient format initialization");
            }
            if (refreshSchema != null) {
                try {
                    refreshSchema.run();
                } catch (Exception failure) {
                    throw new IllegalStateException(failure);
                }
            }
            if (batchKeys != null) assertEquals(batchKeys, Arrays.asList(keys));
            return super.getUpsertStatement(database, table, fields, keys);
        }

        @Override
        public void applySchemaChange(
                Connection connection, TablePath path, SchemaChangeEvent event)
                throws SQLException {
            if (event instanceof AlterTableColumnsEvent) {
                for (SchemaChangeEvent child : ((AlterTableColumnsEvent) event).getEvents())
                    applySchemaChange(connection, path, child);
                if (event.getChangeAfter() != null) {
                    batchKeys =
                            event.getChangeAfter()
                                    .getTableSchema()
                                    .getPrimaryKey()
                                    .getColumnNames();
                    try (Statement check = connection.createStatement();
                            ResultSet columns =
                                    check.executeQuery("PRAGMA table_info(shared_users)")) {
                        List<String> primaryColumns = new ArrayList<>();
                        while (columns.next())
                            if (columns.getInt("pk") > 0)
                                primaryColumns.add(columns.getString("name"));
                        assertEquals(
                                event.getChangeAfter()
                                        .getTableSchema()
                                        .getPrimaryKey()
                                        .getColumnNames(),
                                primaryColumns);
                    }
                }
                return;
            }
            try (Statement statement = connection.createStatement()) {
                if (event instanceof AlterTableAddColumnEvent) {
                    statement.execute(
                            "ALTER TABLE shared_users ADD COLUMN "
                                    + ((AlterTableAddColumnEvent) event).getColumn().getName()
                                    + " TEXT");
                } else if (event instanceof AlterTableChangeColumnEvent) {
                    AlterTableChangeColumnEvent rename = (AlterTableChangeColumnEvent) event;
                    statement.execute(
                            "ALTER TABLE shared_users RENAME COLUMN "
                                    + rename.getOldColumn()
                                    + " TO "
                                    + rename.getColumn().getName());
                } else {
                    super.applySchemaChange(connection, path, event);
                }
            }
        }
    }

    private static void refreshSqliteSchema(JdbcSinkWriter writer) throws SQLException {
        // SQLite 3.39 的旧连接不会在重命名后自动刷新 ON CONFLICT 元数据，先读取驱动 Schema。
        try (Statement statement = writer.connectionProvider.getConnection().createStatement();
                ResultSet rows = statement.executeQuery("PRAGMA table_info(shared_users)")) {
            while (rows.next()) rows.getString("name");
        }
    }

    /** Temporary database directory for the real SQLite-backed validation. */
    @TempDir Path tempDir;

    /** Shared physical sink table used by both logical source-table writers. */
    private static final TablePath SHARED_SINK_TABLE = TablePath.of("main", "shared_users");

    /** Logical source table that triggers the schema change event. */
    private static final String SOURCE_A = "dbA.users";

    /** Logical sibling source table that must receive the same schema update by broadcast. */
    private static final String SOURCE_B = "dbB.users";

    /**
     * Validates the production path end to end: two real JdbcSinkWriters share one physical sink
     * table, source A drops a column, and source B can still write rows with the new two-column
     * schema because the coordinator broadcast rebuilt the sibling writer first.
     */
    @Test
    void dropColumnSchemaChangeKeepsSiblingJdbcWriterUsableOnSharedPhysicalTable()
            throws Exception {
        Path databaseFile = tempDir.resolve("shared-physical-sink.db");
        String jdbcUrl = "jdbc:sqlite:" + databaseFile;
        createInitialTable(jdbcUrl);

        TableSchema schemaBeforeDrop = schemaWithAge();
        JdbcSinkConfig sinkConfig = buildSinkConfig(jdbcUrl);
        SqliteDialect dialect = new SqliteDialect();

        JdbcSinkWriter writerA =
                new JdbcSinkWriter(
                        SHARED_SINK_TABLE,
                        new TestSinkWriterContext(),
                        dialect,
                        sinkConfig,
                        schemaBeforeDrop,
                        schemaBeforeDrop,
                        null,
                        true);
        JdbcSinkWriter writerB =
                new JdbcSinkWriter(
                        SHARED_SINK_TABLE,
                        new TestSinkWriterContext(),
                        dialect,
                        sinkConfig,
                        schemaBeforeDrop,
                        schemaBeforeDrop,
                        null,
                        true);

        Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> writers = new LinkedHashMap<>();
        writers.put(SinkIdentifier.of(SOURCE_A, 0), writerA);
        writers.put(SinkIdentifier.of(SOURCE_B, 0), writerB);

        MultiTableSinkWriter coordinator =
                new MultiTableSinkWriter(writers, 1, buildContextMap(writers));
        try {
            coordinator.write(insertRow(SOURCE_A, 1, "alice", 18));
            coordinator.prepareCommit(1L);

            AlterTableDropColumnEvent dropAgeEvent =
                    new AlterTableDropColumnEvent(
                            TableIdentifier.of("mysql-cdc", TablePath.of("dbA", "users")), "age");
            coordinator.applySchemaChange(dropAgeEvent);

            coordinator.write(insertRow(SOURCE_B, 2, "bob"));
            coordinator.prepareCommit(2L);
        } finally {
            coordinator.close();
        }

        assertEquals(Arrays.asList("id", "name"), queryColumnNames(jdbcUrl));
        assertEquals(Arrays.asList("1:alice", "2:bob"), queryRows(jdbcUrl));
    }

    /** Creates the pre-DDL table shape that still contains the column later dropped by source A. */
    private static void createInitialTable(String jdbcUrl) throws Exception {
        Class.forName("org.sqlite.JDBC");
        try (Connection connection = DriverManager.getConnection(jdbcUrl);
                Statement statement = connection.createStatement()) {
            statement.execute(
                    "CREATE TABLE `shared_users` (`id` INTEGER, `name` TEXT, `age` INTEGER)");
        }
    }

    /** Builds the JDBC sink config used by both logical writers that share one sink table. */
    private static JdbcSinkConfig buildSinkConfig(String jdbcUrl) {
        JdbcConnectionConfig connectionConfig =
                JdbcConnectionConfig.builder().url(jdbcUrl).driverName("org.sqlite.JDBC").build();
        return JdbcSinkConfig.builder()
                .jdbcConnectionConfig(connectionConfig)
                .database("main")
                .table("shared_users")
                .build();
    }

    /** Returns the original three-column sink schema before the DDL drops {@code age}. */
    private static TableSchema schemaWithAge() {
        return TableSchema.builder()
                .columns(Arrays.asList(intColumn("id"), stringColumn("name"), intColumn("age")))
                .build();
    }

    /** Creates a plain integer column definition for the SQLite test table. */
    private static Column intColumn(String name) {
        return PhysicalColumn.builder()
                .name(name)
                .dataType(BasicType.INT_TYPE)
                .sourceType("INTEGER")
                .build();
    }

    /** Creates a plain string column definition for the SQLite test table. */
    private static Column stringColumn(String name) {
        return PhysicalColumn.builder()
                .name(name)
                .dataType(BasicType.STRING_TYPE)
                .sourceType("TEXT")
                .build();
    }

    /** Creates one row that mimics the SeaTunnel row payload forwarded to the sink writer. */
    private static SeaTunnelRow insertRow(String tableId, Object... fields) {
        SeaTunnelRow row = new SeaTunnelRow(fields);
        row.setTableId(tableId);
        row.setRowKind(RowKind.INSERT);
        return row;
    }

    /** Builds the writer-context map required by the multi-table coordinator constructor. */
    private static Map<SinkIdentifier, SinkWriter.Context> buildContextMap(
            Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> writers) {
        Map<SinkIdentifier, SinkWriter.Context> contextMap = new LinkedHashMap<>();
        for (SinkIdentifier sinkIdentifier : writers.keySet()) {
            contextMap.put(sinkIdentifier, new TestSinkWriterContext());
        }
        return contextMap;
    }

    /**
     * Reads the physical sink columns after the DDL to prove the database schema really changed.
     */
    private static List<String> queryColumnNames(String jdbcUrl) throws Exception {
        List<String> columns = new ArrayList<>();
        try (Connection connection = DriverManager.getConnection(jdbcUrl);
                Statement statement = connection.createStatement();
                ResultSet resultSet = statement.executeQuery("PRAGMA table_info(`shared_users`)")) {
            while (resultSet.next()) {
                columns.add(resultSet.getString("name"));
            }
        }
        return columns;
    }

    /** Reads the final sink rows to prove the sibling writer could still insert after the DDL. */
    private static List<String> queryRows(String jdbcUrl) throws Exception {
        List<String> rows = new ArrayList<>();
        try (Connection connection = DriverManager.getConnection(jdbcUrl);
                Statement statement = connection.createStatement();
                ResultSet resultSet =
                        statement.executeQuery(
                                "SELECT `id`, `name` FROM `shared_users` ORDER BY `id`")) {
            while (resultSet.next()) {
                rows.add(resultSet.getInt("id") + ":" + resultSet.getString("name"));
            }
        }
        return rows;
    }

    /** Minimal writer context used by the multi-table coordinator constructor inside this test. */
    private static class TestSinkWriterContext implements SinkWriter.Context {
        private final RowErrorCollector rowErrorCollector;

        private TestSinkWriterContext() {
            this(null);
        }

        private TestSinkWriterContext(RowErrorCollector collector) {
            rowErrorCollector = collector;
        }

        @Override
        public Optional<RowErrorCollector> getRowErrorCollector() {
            return Optional.ofNullable(rowErrorCollector);
        }

        private RunnableWithException flushAction;

        @Override
        public void registerFlushAction(RunnableWithException action) {
            flushAction = action;
        }

        @Override
        public RunnableWithException getFlushAction() {
            return flushAction;
        }

        @Override
        public int getIndexOfSubtask() {
            return 0;
        }

        @Override
        public MetricsContext getMetricsContext() {
            return null;
        }

        @Override
        public EventListener getEventListener() {
            return new DefaultEventProcessor();
        }
    }
}
