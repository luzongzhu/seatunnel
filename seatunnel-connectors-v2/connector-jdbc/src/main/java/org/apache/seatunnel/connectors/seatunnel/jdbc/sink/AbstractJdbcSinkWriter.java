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

import org.apache.seatunnel.shade.org.apache.commons.lang3.SerializationUtils;

import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.sink.SupportMultiTableSinkWriter;
import org.apache.seatunnel.api.sink.SupportSchemaEvolutionSinkWriter;
import org.apache.seatunnel.api.table.catalog.PrimaryKey;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.schema.event.AlterTableChangeColumnEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableColumnsEvent;
import org.apache.seatunnel.api.table.schema.event.RestoreTableSchemaEvent;
import org.apache.seatunnel.api.table.schema.event.SchemaChangeEvent;
import org.apache.seatunnel.api.table.schema.handler.TableSchemaChangeEventDispatcher;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.jdbc.config.JdbcSinkConfig;
import org.apache.seatunnel.connectors.seatunnel.jdbc.exception.JdbcConnectorErrorCode;
import org.apache.seatunnel.connectors.seatunnel.jdbc.exception.JdbcConnectorException;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.JdbcOutputFormat;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.JdbcOutputFormatBuilder;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.connection.JdbcConnectionProvider;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.JdbcDialect;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.executor.JdbcBatchStatementExecutor;
import org.apache.seatunnel.connectors.seatunnel.jdbc.state.JdbcSinkState;
import org.apache.seatunnel.connectors.seatunnel.jdbc.state.XidInfo;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.sql.Connection;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

@Slf4j
public abstract class AbstractJdbcSinkWriter<ResourceT>
        implements SinkWriter<SeaTunnelRow, XidInfo, JdbcSinkState>,
                SupportMultiTableSinkWriter<ResourceT>,
                SupportSchemaEvolutionSinkWriter {

    protected JdbcDialect dialect;
    protected TablePath sinkTablePath;
    protected TableSchema tableSchema;
    protected TableSchema databaseTableSchema;
    protected transient boolean isOpen;
    protected JdbcConnectionProvider connectionProvider;
    protected JdbcSinkConfig jdbcSinkConfig;
    protected JdbcOutputFormat<SeaTunnelRow, JdbcBatchStatementExecutor<SeaTunnelRow>> outputFormat;

    /**
     * Whether every successful batch flush should commit the connection when it uses manual commit.
     * Only the non-XA writer sets this to true, and only when checkpointing is disabled, so rebuilt
     * output formats keep the same commit boundary after schema changes.
     */
    protected boolean commitOnFlush;

    protected TableSchemaChangeEventDispatcher tableSchemaChanger =
            new TableSchemaChangeEventDispatcher();

    @Override
    public void applySchemaChange(SchemaChangeEvent event) throws IOException {
        applySchemaChange(event, false);
    }

    @Override
    public void applySchemaChangeToRuntime(SchemaChangeEvent event) throws IOException {
        applySchemaChange(event, true);
    }

    private void applySchemaChange(SchemaChangeEvent event, boolean runtimeOnly)
            throws IOException {
        // 旧缓冲仍按旧列序和主键写出；切换运行时 Schema 前先完成该批次。
        if (!(event instanceof RestoreTableSchemaEvent) || isOpen) {
            prepareForSchemaChange();
        }
        this.outputFormat.closeStatements();
        TableSchema previousSchema = tableSchema;
        JdbcSinkConfig previousConfig = jdbcSinkConfig;
        JdbcOutputFormat<SeaTunnelRow, JdbcBatchStatementExecutor<SeaTunnelRow>> previousFormat =
                outputFormat;
        boolean published = false;
        try {
            // 同一 Sink 的多个副本共享初始化配置，运行时键变更必须留在当前 writer。
            this.jdbcSinkConfig = SerializationUtils.clone(jdbcSinkConfig);
            TableSchema changedSchema =
                    event.getChangeAfter() == null
                            ? tableSchemaChanger.reset(tableSchema).apply(event)
                            : event.getChangeAfter().getTableSchema();
            List<String> configuredKeys = jdbcSinkConfig.getPrimaryKeys();
            if (configuredKeys != null && !configuredKeys.isEmpty()) {
                List<String> changedKeys = new ArrayList<>(configuredKeys);
                if (event instanceof RestoreTableSchemaEvent) {
                    // 恢复可以携带已改名的完整键定义；仍存在的目标配置键不被来源主键覆盖。
                    if (jdbcSinkConfig.isPrimaryKeysFromSource()
                            && changedSchema.getPrimaryKey() != null) {
                        changedKeys =
                                new ArrayList<>(changedSchema.getPrimaryKey().getColumnNames());
                    }
                } else {
                    renameConfiguredKeys(event, changedKeys);
                }
                PrimaryKey previousKey = tableSchema.getPrimaryKey();
                PrimaryKey configuredKey =
                        PrimaryKey.of(
                                previousKey == null ? "configured_pk" : previousKey.getPrimaryKey(),
                                changedKeys,
                                previousKey == null ? null : previousKey.getEnableAutoId());
                changedSchema =
                        TableSchema.builder()
                                .columns(changedSchema.getColumns())
                                .constraintKey(changedSchema.getConstraintKeys())
                                .primaryKey(configuredKey)
                                .build();
                jdbcSinkConfig.setPrimaryKeys(changedKeys);
            }
            this.tableSchema = changedSchema;
            reOpenOutputFormat(event, runtimeOnly);
            published = true;
        } finally {
            if (!published) {
                JdbcOutputFormat<SeaTunnelRow, JdbcBatchStatementExecutor<SeaTunnelRow>>
                        failedFormat = outputFormat;
                tableSchema = previousSchema;
                jdbcSinkConfig = previousConfig;
                outputFormat = previousFormat;
                if (failedFormat != previousFormat) failedFormat.closeStatements();
            }
        }
    }

    private void renameConfiguredKeys(SchemaChangeEvent event, List<String> keys) {
        if (event instanceof AlterTableColumnsEvent) {
            for (SchemaChangeEvent columnEvent : ((AlterTableColumnsEvent) event).getEvents()) {
                renameConfiguredKeys(columnEvent, keys);
            }
        } else if (event instanceof AlterTableChangeColumnEvent) {
            AlterTableChangeColumnEvent rename = (AlterTableChangeColumnEvent) event;
            keys.replaceAll(
                    key -> key.equals(rename.getOldColumn()) ? rename.getColumn().getName() : key);
        }
    }

    /**
     * Exposes the resolved physical JDBC sink table so the multi-table coordinator can fan schema
     * changes out to every sibling writer that shares the same destination table.
     */
    @Override
    public Optional<String> getPhysicalSinkTableIdentifier() {
        return sinkTablePath == null ? Optional.empty() : Optional.of(sinkTablePath.getFullName());
    }

    protected void reOpenOutputFormat(SchemaChangeEvent event) throws IOException {
        reOpenOutputFormat(event, false);
    }

    private void reOpenOutputFormat(SchemaChangeEvent event, boolean runtimeOnly)
            throws IOException {
        if (!runtimeOnly && !(event instanceof RestoreTableSchemaEvent)) {
            JdbcConnectionProvider refreshTableSchemaConnectionProvider =
                    dialect.getJdbcConnectionProvider(jdbcSinkConfig.getJdbcConnectionConfig());
            try (Connection connection =
                    refreshTableSchemaConnectionProvider.getOrEstablishConnection()) {
                dialect.applySchemaChange(connection, sinkTablePath, event);
            } catch (Throwable e) {
                throw new JdbcConnectorException(
                        JdbcConnectorErrorCode.REFRESH_PHYSICAL_TABLESCHEMA_BY_SCHEMA_CHANGE_EVENT,
                        e);
            }
        } else {
            log.info(
                    "Restore runtime schema for table {} without applying physical DDL",
                    sinkTablePath);
        }

        this.outputFormat =
                new JdbcOutputFormatBuilder(
                                dialect,
                                connectionProvider,
                                jdbcSinkConfig,
                                tableSchema,
                                databaseTableSchema)
                        .commitOnFlush(commitOnFlush)
                        .build();
        openOutputFormatAfterSchemaChange();
    }

    /** 非XA保持原提交边界；XA仅刷新旧缓冲，事务由引擎检查点统一提交。 */
    protected void prepareForSchemaChange() throws IOException {
        prepareCommit();
    }

    /** 已初始化写入器立即刷新语句，冷恢复可由具体写入器延迟到连接初始化后打开。 */
    protected void openOutputFormatAfterSchemaChange() throws IOException {
        outputFormat.open();
    }
}
