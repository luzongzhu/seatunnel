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

package org.apache.seatunnel.connectors.seatunnel.cdc.oracle.source.reader.fetch.scan;

import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.cdc.base.relational.JdbcSourceEventDispatcher;
import org.apache.seatunnel.connectors.cdc.base.source.split.SnapshotSplit;
import org.apache.seatunnel.connectors.seatunnel.cdc.oracle.source.offset.RedoLogOffset;

import org.junit.jupiter.api.Test;

import io.debezium.connector.oracle.OracleConnection;
import io.debezium.connector.oracle.OracleConnectorConfig;
import io.debezium.connector.oracle.OracleDatabaseSchema;
import io.debezium.connector.oracle.OracleOffsetContext;
import io.debezium.connector.oracle.OraclePartition;
import io.debezium.pipeline.EventDispatcher;
import io.debezium.pipeline.source.spi.SnapshotProgressListener;
import io.debezium.relational.Column;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Types;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class OracleSnapshotSplitReadTaskTest {

    @Test
    void testConsecutiveSplitsRestorePdbBeforeQuery() throws Exception {
        runConsecutiveSplits("PDBORCL");
    }

    @Test
    void testNonCdbSplitsDoNotSwitchContainers() throws Exception {
        runConsecutiveSplits(null);
    }

    @SuppressWarnings("unchecked")
    private void runConsecutiveSplits(String pdbName) throws Exception {
        String initialContainer = pdbName == null ? "ORCL" : pdbName;
        AtomicReference<String> currentContainer = new AtomicReference<>(initialContainer);
        AtomicInteger completedQueries = new AtomicInteger();
        AtomicInteger containerSwitches = new AtomicInteger();
        OracleConnectorConfig config = mock(OracleConnectorConfig.class);
        when(config.getPdbName()).thenReturn(pdbName);
        when(config.getSnapshotFetchSize()).thenReturn(1024);

        OracleConnection oracleConnection = mock(OracleConnection.class);
        Connection connection = mock(Connection.class);
        when(oracleConnection.connection()).thenReturn(connection);
        doReturn(new RedoLogOffset(100L))
                .when(oracleConnection)
                .queryAndMap(eq("SELECT CURRENT_SCN FROM V$DATABASE"), any());
        doAnswer(
                        invocation -> {
                            containerSwitches.incrementAndGet();
                            currentContainer.set(invocation.getArgument(0));
                            return null;
                        })
                .when(oracleConnection)
                .setSessionToPdb(anyString());
        doAnswer(
                        invocation -> {
                            containerSwitches.incrementAndGet();
                            currentContainer.set("CDB$ROOT");
                            return null;
                        })
                .when(oracleConnection)
                .resetSessionToCdb();

        when(connection.prepareStatement(anyString()))
                .thenAnswer(
                        invocation -> {
                            assertTrue(
                                    invocation
                                            .<String>getArgument(0)
                                            .startsWith(
                                                    "SELECT * FROM \"GCL_MES_DB_NEW\".\"MM_MATERIAL_ATTR\""));
                            PreparedStatement statement = mock(PreparedStatement.class);
                            ResultSet resultSet = mock(ResultSet.class);
                            ResultSetMetaData metadata = mock(ResultSetMetaData.class);
                            when(metadata.getColumnCount()).thenReturn(1);
                            when(metadata.getColumnName(1)).thenReturn("ID");
                            when(resultSet.getMetaData()).thenReturn(metadata);
                            when(resultSet.next()).thenReturn(false);
                            when(statement.executeQuery())
                                    .thenAnswer(
                                            query -> {
                                                // 根容器没有业务表，模拟现场的 ORA-00942。
                                                if (!initialContainer.equals(
                                                        currentContainer.get())) {
                                                    throw new SQLException(
                                                            "ORA-00942: table or view does not exist");
                                                }
                                                completedQueries.incrementAndGet();
                                                return resultSet;
                                            });
                            return statement;
                        });

        TableId tableId = new TableId("PDBORCL", "GCL_MES_DB_NEW", "MM_MATERIAL_ATTR");
        Table table =
                Table.editor()
                        .tableId(tableId)
                        .addColumn(
                                Column.editor()
                                        .name("ID")
                                        .position(1)
                                        .jdbcType(Types.VARCHAR)
                                        .type("VARCHAR2")
                                        .create())
                        .setPrimaryKeyNames("ID")
                        .create();
        OracleDatabaseSchema schema = mock(OracleDatabaseSchema.class);
        when(schema.tableFor(tableId)).thenReturn(table);
        JdbcSourceEventDispatcher<OraclePartition> dispatcher =
                mock(JdbcSourceEventDispatcher.class);
        when(dispatcher.getSnapshotChangeEventReceiver())
                .thenReturn(mock(EventDispatcher.SnapshotReceiver.class));
        OracleOffsetContext offset = mock(OracleOffsetContext.class);
        SnapshotProgressListener<OraclePartition> listener = mock(SnapshotProgressListener.class);
        OraclePartition partition = new OraclePartition("oracle-cdc-test");
        SeaTunnelRowType splitKeyType =
                new SeaTunnelRowType(
                        new String[] {"ID"}, new SeaTunnelDataType[] {BasicType.STRING_TYPE});

        // 同一连接连续执行三个分片，覆盖前一分片收尾后连接留在根容器的情况。
        for (int index = 0; index < 3; index++) {
            SnapshotSplit split =
                    new SnapshotSplit(
                            tableId + ":" + index,
                            tableId,
                            splitKeyType,
                            new Object[] {"000" + index},
                            new Object[] {"000" + (index + 1)});
            OracleSnapshotSplitReadTask task =
                    new OracleSnapshotSplitReadTask(
                            config, offset, listener, schema, oracleConnection, dispatcher, split);
            assertTrue(
                    assertDoesNotThrow(
                                    () ->
                                            task.execute(
                                                    new SnapshotSplitChangeEventSourceContext(),
                                                    partition,
                                                    offset))
                            .isCompletedOrSkipped());
            assertEquals(pdbName == null ? "ORCL" : "CDB$ROOT", currentContainer.get());
        }
        assertEquals(3, completedQueries.get());
        if (pdbName == null) {
            assertEquals(0, containerSwitches.get());
        }
    }
}
