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
import org.apache.seatunnel.api.sink.SupportMultiTableSinkWriter;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.exception.CommonError;
import org.apache.seatunnel.common.utils.TemporaryClassLoaderContext;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSinkWriter;
import org.apache.seatunnel.connectors.seatunnel.fluss.config.FlussSinkOptions;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.writer.AppendWriter;
import org.apache.fluss.client.table.writer.TableWriter;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.Decimal;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.TimestampLtz;
import org.apache.fluss.row.TimestampNtz;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;

@Slf4j
public class FlussSinkWriter extends AbstractSinkWriter<SeaTunnelRow, Void>
        implements SupportMultiTableSinkWriter<Void> {

    private Connection connection;
    private TableWriter writer;
    private Table table;
    private Admin admin;
    private final AtomicReference<Throwable> asynchronousFailure = new AtomicReference<>();
    private final Duration closeTimeout;
    private boolean closed;
    private String dbName;
    private String tableName;
    private final SeaTunnelRowType seaTunnelRowType;

    public FlussSinkWriter(
            SinkWriter.Context context, CatalogTable catalogTable, ReadonlyConfig pluginConfig) {
        seaTunnelRowType = catalogTable.getTableSchema().toPhysicalRowDataType();
        String bootstrapServers = pluginConfig.get(FlussSinkOptions.BOOTSTRAP_SERVERS);
        Configuration flussConfig = new Configuration();
        flussConfig.setString(FlussSinkOptions.BOOTSTRAP_SERVERS.key(), bootstrapServers);
        Optional<Map<String, String>> clientConfig =
                pluginConfig.getOptional(FlussSinkOptions.CLIENT_CONFIG);
        clientConfig.ifPresent(cfg -> cfg.forEach(flussConfig::setString));
        closeTimeout = flussConfig.get(ConfigOptions.CLIENT_REQUEST_TIMEOUT);
        log.info("Connect to Fluss with bootstrap.servers: {}", bootstrapServers);
        try (TemporaryClassLoaderContext ignored =
                TemporaryClassLoaderContext.of(getClass().getClassLoader())) {
            connection = ConnectionFactory.createConnection(flussConfig);
            admin = connection.getAdmin();
            log.info("Connect to Fluss success");
            dbName =
                    pluginConfig
                            .getOptional(FlussSinkOptions.DATABASE)
                            .orElseGet(() -> catalogTable.getTableId().getDatabaseName());
            tableName =
                    pluginConfig
                            .getOptional(FlussSinkOptions.TABLE)
                            .orElseGet(() -> catalogTable.getTableId().getTableName());
            TablePath tablePath = TablePath.of(dbName, tableName);
            table = connection.getTable(tablePath);
            if (table.getTableInfo().hasPrimaryKey()) {
                log.info("Table {} has primary key, use upsert writer", tableName);
                writer = table.newUpsert().createWriter();
            } else {
                log.info("Table {} has no primary key, use append writer", tableName);
                writer = table.newAppend().createWriter();
            }
        } catch (Throwable t) {
            Exception closeError = closeResources();
            if (closeError != null && closeError != t) {
                t.addSuppressed(closeError);
            }
            throw t;
        }
    }

    @Override
    public void write(SeaTunnelRow element) {
        if (closed) throw new IllegalStateException("Fluss sink writer is closed");
        checkAsyncFailure();
        RowKind rowKind = element.getRowKind();
        GenericRow genericRow = new GenericRow(element.getFields().length);
        for (int i = 0; i < element.getFields().length; i++) {
            genericRow.setField(
                    i,
                    convert(
                            seaTunnelRowType.getFieldType(i),
                            seaTunnelRowType.getFieldName(i),
                            element.getField(i)));
        }

        if (writer instanceof UpsertWriter) {
            UpsertWriter upsertWriter = (UpsertWriter) writer;
            switch (rowKind) {
                case INSERT:
                case UPDATE_AFTER:
                    observe(upsertWriter.upsert(genericRow));
                    break;
                case DELETE:
                    observe(upsertWriter.delete(genericRow));
                    break;
                case UPDATE_BEFORE:
                    return;
                default:
                    throw CommonError.unsupportedRowKind(
                            FlussSinkOptions.CONNECTOR_IDENTITY, tableName, rowKind.shortString());
            }
        } else if (writer instanceof AppendWriter) {
            AppendWriter appendWriter = (AppendWriter) writer;
            switch (rowKind) {
                case INSERT:
                case UPDATE_AFTER:
                    observe(appendWriter.append(genericRow));
                    break;
                case DELETE:
                case UPDATE_BEFORE:
                    return;
                default:
                    throw CommonError.unsupportedRowKind(
                            FlussSinkOptions.CONNECTOR_IDENTITY, tableName, rowKind.shortString());
            }
        } else {
            throw CommonError.unsupportedOperation(
                    FlussSinkOptions.CONNECTOR_IDENTITY, writer.getClass().getName());
        }
    }

    @Override
    public Optional<Void> prepareCommit(long checkpointId) throws IOException {
        checkAsyncFailure();
        writer.flush();
        checkAsyncFailure();
        return super.prepareCommit(checkpointId);
    }

    private void observe(CompletableFuture<?> result) {
        result.whenComplete(
                (value, failure) -> {
                    if (failure != null) asynchronousFailure.compareAndSet(null, failure);
                });
        checkAsyncFailure();
    }

    private void checkAsyncFailure() {
        Throwable failure = asynchronousFailure.get();
        if (failure != null)
            throw new IllegalStateException(
                    "Fluss asynchronous write failed for " + tableName, failure);
    }

    @Override
    public void close() {
        if (closed) return;
        closed = true;
        Exception closeError;
        try (TemporaryClassLoaderContext ignored =
                TemporaryClassLoaderContext.of(getClass().getClassLoader())) {
            closeError = closeResources();
        }
        Throwable writeError = asynchronousFailure.get();
        if (writeError != null) {
            if (closeError == null)
                closeError =
                        new IllegalStateException(
                                "Fluss asynchronous write failed for " + tableName, writeError);
            else if (closeError != writeError) closeError.addSuppressed(writeError);
        }
        if (closeError != null) {
            throw CommonError.closeFailed(FlussSinkOptions.CONNECTOR_IDENTITY, closeError);
        }
    }

    /**
     * Closes every initialized Fluss resource and preserves all failures in close order.
     *
     * @return the first close failure with later failures attached as suppressed exceptions
     */
    private Exception closeResources() {
        Exception firstError = null;
        log.info("Close Fluss table.");
        try {
            if (table != null) {
                table.close();
            }
        } catch (Exception e) {
            firstError = e;
        }

        try {
            if (admin != null) admin.close();
        } catch (Exception e) {
            if (firstError == null) firstError = e;
            else if (firstError != e) firstError.addSuppressed(e);
        }

        log.info("Close Fluss connection.");
        try {
            if (connection != null) {
                connection.close(closeTimeout);
            }
        } catch (Exception e) {
            if (firstError == null) {
                firstError = e;
            } else {
                firstError.addSuppressed(e);
            }
        }

        return firstError;
    }

    protected Object convert(SeaTunnelDataType dataType, String fieldName, Object val) {
        if (val == null) {
            return null;
        }
        switch (dataType.getSqlType()) {
            case BOOLEAN:
            case TINYINT:
            case SMALLINT:
            case INT:
            case BIGINT:
            case FLOAT:
            case DOUBLE:
            case BYTES:
                return val;
            case STRING:
                return BinaryString.fromString((String) val);
            case DECIMAL:
                return Decimal.fromBigDecimal(
                        (BigDecimal) val,
                        ((DecimalType) dataType).getPrecision(),
                        ((DecimalType) dataType).getScale());
            case DATE:
                return (int) ((LocalDate) val).toEpochDay();
            case TIME:
                return (int) (((LocalTime) val).toNanoOfDay() / 1_000_000);
            case TIMESTAMP:
                return TimestampNtz.fromLocalDateTime((LocalDateTime) val);
            case TIMESTAMP_TZ:
                if (val instanceof Instant) {
                    return TimestampLtz.fromInstant((Instant) val);
                } else if (val instanceof OffsetDateTime) {
                    return TimestampLtz.fromInstant(((OffsetDateTime) val).toInstant());
                }
                throw CommonError.unsupportedDataType(
                        FlussSinkOptions.CONNECTOR_IDENTITY,
                        dataType.getSqlType().name(),
                        fieldName);
            default:
                throw CommonError.unsupportedDataType(
                        FlussSinkOptions.CONNECTOR_IDENTITY,
                        dataType.getSqlType().name(),
                        fieldName);
        }
    }
}
