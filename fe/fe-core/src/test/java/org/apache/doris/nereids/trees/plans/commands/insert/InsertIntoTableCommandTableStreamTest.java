// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package org.apache.doris.nereids.trees.plans.commands.insert;

import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.MaterializedIndex.IndexExtState;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.Replica;
import org.apache.doris.catalog.Tablet;
import org.apache.doris.catalog.stream.AbstractTableStreamUpdate;
import org.apache.doris.catalog.stream.OlapTableStream;
import org.apache.doris.catalog.stream.OlapTableStream.PartitionStreamState;
import org.apache.doris.catalog.stream.OlapTableStreamUpdate;
import org.apache.doris.catalog.stream.OlapTableStreamUpdate.PartitionUpdate;
import org.apache.doris.catalog.stream.TableStreamUpdateInfo;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.qe.QueryState.MysqlStateType;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.thrift.TUniqueId;
import org.apache.doris.transaction.TransactionState;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

public class InsertIntoTableCommandTableStreamTest extends TestWithFeService {

    private final NereidsParser parser = new NereidsParser();

    @Override
    public void runBeforeAll() throws Exception {
        FeConstants.runningUnitTest = true;
        Config.allow_replica_on_same_host = true;
        Config.enable_table_stream = true;
        Config.enable_feature_changelog = true;

        createDatabase("test_stream");
        connectContext.setDatabase("test_stream");

        String createBaseTable = "create table test_stream.tbl_stream_base (\n"
                + "  k1 int,\n"
                + "  k2 int\n"
                + ")\n"
                + "unique key(k1)\n"
                + "partition by range(k1)\n"
                + "(partition p1 values less than (\"100\"),\n"
                + " partition p2 values less than (\"200\"))\n"
                + "distributed by hash(k1) buckets 1\n"
                + "properties(\"replication_num\"=\"1\","
                + "\"enable_unique_key_merge_on_write\"=\"true\","
                + "\"changelog.enable\"=\"true\","
                + "\"changelog.need_historical_value\"=\"true\")";
        createTable(createBaseTable);

        String createTargetTable = "create table test_stream.tbl_target (\n"
                + "  k1 int,\n"
                + "  k2 int\n"
                + ")\n"
                + "duplicate key(k1)\n"
                + "distributed by hash(k1) buckets 1\n"
                + "properties(\"replication_num\"=\"1\")";
        createTable(createTargetTable);

        String createStream = "create stream if not exists test_stream.s1 on table test_stream.tbl_stream_base\n"
                + "properties('show_initial_rows' = 'true')";
        createTable(createStream);
    }

    @Test
    public void testInitPlanCollectsStreamUpdateInfosForHistoricalConsume() throws Exception {
        Database db = (Database) Env.getCurrentInternalCatalog().getDbOrMetaException("test_stream");
        OlapTableStream stream = (OlapTableStream) db.getTableOrMetaException("s1");

        String sql = "insert into test_stream.tbl_target select * from test_stream.s1";
        LogicalPlan logicalPlan = parser.parseSingle(sql);
        Assertions.assertTrue(logicalPlan instanceof InsertIntoTableCommand);

        connectContext.setStartTime();
        UUID uuid = UUID.randomUUID();
        connectContext.setQueryId(new TUniqueId(uuid.getMostSignificantBits(), uuid.getLeastSignificantBits()));

        StmtExecutor executor = new StmtExecutor(connectContext, sql);
        InsertIntoTableCommand command = (InsertIntoTableCommand) logicalPlan;
        AbstractInsertExecutor insertExecutor = command.initPlan(connectContext, executor, true);

        List<TableStreamUpdateInfo> streamUpdateInfos = insertExecutor.getStreamUpdateInfos();
        Assertions.assertNotNull(streamUpdateInfos);
        Assertions.assertEquals(1, streamUpdateInfos.size());

        TableStreamUpdateInfo info = streamUpdateInfos.get(0);
        Assertions.assertEquals(db.getId(), info.getDbId());
        Assertions.assertEquals(stream.getId(), info.getStreamId());

        Assertions.assertTrue(info.getUpdate() instanceof OlapTableStreamUpdate);
        OlapTableStreamUpdate update = (OlapTableStreamUpdate) info.getUpdate();
        // Nothing was consumed yet: a previous offset can only denote initial rows.
        Assertions.assertTrue(update.getPartitionUpdates().values().stream()
                .allMatch(change -> change.getPreviousOffset() == null || change.getPreviousOffset() < 0));

        List<AbstractInsertExecutor.InsertExecutorListener> listeners = Deencapsulation.getField(insertExecutor,
                "listeners");
        for (AbstractInsertExecutor.InsertExecutorListener listener : listeners) {
            listener.beforeComplete(insertExecutor, executor, -1);
        }

        TransactionState txnState = Env.getCurrentGlobalTransactionMgr().getTransactionState(db.getId(),
                insertExecutor.getTxnId());
        Assertions.assertNotNull(txnState);
        Assertions.assertNotNull(txnState.getStreamUpdateInfos());
        Assertions.assertEquals(1, txnState.getStreamUpdateInfos().size());

        TableStreamUpdateInfo txnInfo = txnState.getStreamUpdateInfos().get(0);
        Assertions.assertEquals(info.getDbId(), txnInfo.getDbId());
        Assertions.assertEquals(info.getStreamId(), txnInfo.getStreamId());
        Assertions.assertTrue(txnInfo.getUpdate() instanceof OlapTableStreamUpdate);

        AbstractTableStreamUpdate txnUpdate = txnInfo.getUpdate();
        Assertions.assertEquals(update.getPartitionUpdates(),
                ((OlapTableStreamUpdate) txnUpdate).getPartitionUpdates());
    }

    @Test
    public void testEmptyInsertStartsTransactionForStreamOffsetUpdate() throws Exception {
        String sql = "insert into test_stream.tbl_target "
                + "select * from test_stream.s1 where false";
        InsertIntoTableCommand command = (InsertIntoTableCommand) parser.parseSingle(sql);

        resetQueryContext();
        AbstractInsertExecutor insertExecutor = command.initPlan(
                connectContext, new StmtExecutor(connectContext, sql), true);
        try {
            Assertions.assertTrue(insertExecutor.isEmptyInsert());
            Assertions.assertFalse(insertExecutor.getStreamUpdateInfos().isEmpty());
            Assertions.assertNotEquals(AbstractInsertExecutor.INVALID_TXN_ID, insertExecutor.getTxnId());
        } finally {
            insertExecutor.onFail(new RuntimeException("test cleanup"));
            resetQueryContext();
        }
    }

    @Test
    public void testOrdinaryEmptyInsertStillSkipsTransaction() throws Exception {
        String sql = "insert into test_stream.tbl_target "
                + "select * from test_stream.tbl_stream_base where false";
        InsertIntoTableCommand command = (InsertIntoTableCommand) parser.parseSingle(sql);

        resetQueryContext();
        AbstractInsertExecutor insertExecutor = command.initPlan(
                connectContext, new StmtExecutor(connectContext, sql), true);

        Assertions.assertTrue(insertExecutor.isEmptyInsert());
        Assertions.assertTrue(insertExecutor.getStreamUpdateInfos().isEmpty());
        Assertions.assertFalse(insertExecutor.requiresTransaction());
        Assertions.assertEquals(AbstractInsertExecutor.INVALID_TXN_ID, insertExecutor.getTxnId());
    }

    @Test
    public void testEmptyInsertCommitsStreamOffsetUpdate() throws Exception {
        Database db = (Database) Env.getCurrentInternalCatalog().getDbOrMetaException("test_stream");
        OlapTable baseTable = (OlapTable) db.getTableOrMetaException("tbl_stream_base");
        createTable("create stream if not exists test_stream.s_empty_insert_commit "
                + "on table test_stream.tbl_stream_base properties('show_initial_rows' = 'false')");
        OlapTableStream stream = (OlapTableStream) db.getTableOrMetaException("s_empty_insert_commit");
        Map<Long, Long> originalTso = new HashMap<>();
        Map<Long, Long> expectedTso = new HashMap<>();

        for (Partition partition : baseTable.getPartitions()) {
            originalTso.put(partition.getId(), partition.getTso());
            long nextTso = partition.getTso() + 1000;
            expectedTso.put(partition.getId(), nextTso);
            partition.setVisibleVersionAndTime(
                    partition.getVisibleVersion(), partition.getVisibleVersionTime(), nextTso);
        }

        String sql = "insert into test_stream.tbl_target "
                + "select * from test_stream.s_empty_insert_commit where false";
        InsertIntoTableCommand command = (InsertIntoTableCommand) parser.parseSingle(sql);
        resetQueryContext();
        connectContext.getState().reset();
        connectContext.resetReturnRows();
        try {
            command.run(connectContext, new StmtExecutor(connectContext, sql));

            Assertions.assertEquals(MysqlStateType.OK, connectContext.getState().getStateType());
            Assertions.assertEquals(0L, connectContext.getReturnRows());
            for (Map.Entry<Long, Long> entry : expectedTso.entrySet()) {
                Assertions.assertEquals(entry.getValue(), stream.getPartitionState(entry.getKey()).getOffset());
            }
        } finally {
            for (Partition partition : baseTable.getPartitions()) {
                partition.setVisibleVersionAndTime(partition.getVisibleVersion(),
                        partition.getVisibleVersionTime(), originalTso.get(partition.getId()));
            }
            resetQueryContext();
        }
    }

    @Test
    public void testUnprotectedUpdateAdvancesPartitionOffsetAndConsumptionTime() throws Exception {
        // (B1) When no historicalPartitionOffset is present, unprotectedUpdateStreamUpdate should
        // advance partitionOffset to the committed `next` TSO, record partitionConsumptionTime,
        // and leave hasHistoricalData() false.
        Database db = (Database) Env.getCurrentInternalCatalog().getDbOrMetaException("test_stream");
        OlapTable baseTable = (OlapTable) db.getTableOrMetaException("tbl_stream_base");
        // Create a fresh stream without showing initial rows so historicalPartitionOffset is empty.
        createTable("create stream if not exists test_stream.s_no_init on table test_stream.tbl_stream_base\n"
                + "properties('show_initial_rows' = 'false')");
        OlapTableStream stream = (OlapTableStream) db.getTableOrMetaException("s_no_init");

        Map<Long, PartitionUpdate> updates = new HashMap<>();
        long advance = 4242;
        for (Partition partition : baseTable.getPartitions()) {
            PartitionStreamState state = stream.getPartitionState(partition.getId());
            Assertions.assertNotNull(state.getOffset());
            Assertions.assertFalse(stream.hasHistoricalData(partition.getId()));
            // Construct a strictly larger TSO so we can detect the advance.
            updates.put(partition.getId(),
                    new PartitionUpdate(state.getOffset(), state.atOffset(state.getOffset() + advance)));
            advance++;
        }

        long ts = 12345L;
        baseTable.writeLock();
        try {
            stream.unprotectedUpdateStreamUpdate(new OlapTableStreamUpdate(updates), ts);
        } finally {
            baseTable.writeUnlock();
        }

        updates.forEach((pid, update) -> {
            Assertions.assertEquals(update.getNextState().getOffset(), stream.getPartitionState(pid).getOffset());
            Assertions.assertFalse(stream.hasHistoricalData(pid));
            Assertions.assertEquals(ts, stream.getPartitionState(pid).getConsumptionTime());
        });
    }

    @Test
    public void testUnprotectedUpdateMovesHistoryToOffset() throws Exception {
        Database db = (Database) Env.getCurrentInternalCatalog().getDbOrMetaException("test_stream");
        OlapTable baseTable = (OlapTable) db.getTableOrMetaException("tbl_stream_base");
        createTable("create stream if not exists test_stream.s_history on table test_stream.tbl_stream_base\n"
                + "properties('show_initial_rows' = 'false')");
        OlapTableStream stream = (OlapTableStream) db.getTableOrMetaException("s_history");
        Map<Long, PartitionStreamState> states = Deencapsulation.getField(stream, "partitionStates");

        Map<Long, PartitionUpdate> updates = new HashMap<>();
        for (Partition partition : baseTable.getPartitions()) {
            PartitionStreamState history = PartitionStreamState.initial().atHistoricalTso(8000L + partition.getId());
            states.put(partition.getId(), history);
            Assertions.assertTrue(stream.hasHistoricalData(partition.getId()));
            updates.put(partition.getId(), new PartitionUpdate(-history.getHistoricalTso(),
                    history.atOffset(history.getHistoricalTso())));
        }

        long ts = 67890L;
        baseTable.writeLock();
        try {
            stream.unprotectedCheckStreamUpdate(new OlapTableStreamUpdate(updates));
            stream.unprotectedUpdateStreamUpdate(new OlapTableStreamUpdate(updates), ts);
        } finally {
            baseTable.writeUnlock();
        }

        for (Long pid : updates.keySet()) {
            Assertions.assertFalse(stream.hasHistoricalData(pid));
            Assertions.assertEquals(8000L + pid, stream.getPartitionState(pid).getOffset());
            Assertions.assertEquals(ts, stream.getPartitionState(pid).getConsumptionTime());
        }
    }

    @Test
    public void testInsertProducedStreamUpdateNextMatchesHistoryAndVisibleTime() throws Exception {
        // (C) End-to-end FE-side contract: the OlapTableStreamUpdate produced by the insert
        // path's planner must carry, for each selected partition,
        //   next == partition.getTso() (the dedicated commit-tso field), also when the initial
        //        rows are not consumed yet, because they are read at the current version.
        Database db = (Database) Env.getCurrentInternalCatalog().getDbOrMetaException("test_stream");
        OlapTable baseTable = (OlapTable) db.getTableOrMetaException("tbl_stream_base");
        // s1 was created with show_initial_rows=true. At creation time partitions had
        // visibleVersion=1 (init), so there are no initial rows. Manually seed
        // it for one partition to also cover the history branch.
        OlapTableStream stream = (OlapTableStream) db.getTableOrMetaException("s1");
        Map<Long, PartitionStreamState> states = Deencapsulation.getField(stream, "partitionStates");

        // Bump partition versions so partition.getTso() differs from any initial seed and
        // is a meaningful upper bound for non-history partitions. Pass tso explicitly to
        // simulate a transactional commit advancing the dedicated commit-tso field;
        // without it, partition.tso stays at the -1 sentinel.
        for (Partition partition : baseTable.getPartitions()) {
            long newVer = 5000L + partition.getId() % 1000;
            partition.setVisibleVersionAndTime(newVer, newVer, newVer);
            partition.setNextVersion(newVer + 1);
            for (MaterializedIndex index : partition.getMaterializedIndices(IndexExtState.VISIBLE, true)) {
                for (Tablet tablet : index.getTablets()) {
                    for (Replica replica : tablet.getReplicas()) {
                        replica.updateVersion(newVer);
                    }
                }
            }
        }

        // Pick the first partition to fall on the history path.
        Partition historyPartition = baseTable.getPartitions().iterator().next();
        long historyPid = historyPartition.getId();
        long historyTso = 6789L;
        states.put(historyPid, PartitionStreamState.initial().atHistoricalTso(historyTso));

        String sql = "insert into test_stream.tbl_target select * from test_stream.s1";
        LogicalPlan logicalPlan = parser.parseSingle(sql);
        Assertions.assertTrue(logicalPlan instanceof InsertIntoTableCommand);

        connectContext.setStartTime();
        UUID uuid = UUID.randomUUID();
        connectContext.setQueryId(new TUniqueId(uuid.getMostSignificantBits(), uuid.getLeastSignificantBits()));

        StmtExecutor executor = new StmtExecutor(connectContext, sql);
        InsertIntoTableCommand command = (InsertIntoTableCommand) logicalPlan;
        AbstractInsertExecutor insertExecutor = command.initPlan(connectContext, executor, true);

        List<TableStreamUpdateInfo> streamUpdateInfos = insertExecutor.getStreamUpdateInfos();
        Assertions.assertEquals(1, streamUpdateInfos.size());
        OlapTableStreamUpdate update = (OlapTableStreamUpdate) streamUpdateInfos.get(0).getUpdate();
        Map<Long, PartitionUpdate> producedUpdates = update.getPartitionUpdates();
        Assertions.assertFalse(producedUpdates.isEmpty());

        for (Map.Entry<Long, PartitionUpdate> entry : producedUpdates.entrySet()) {
            long pid = entry.getKey();
            long actualNext = entry.getValue().getNextState().getOffset();
            Assertions.assertEquals(baseTable.getPartition(pid).getTso(), actualNext,
                    "next must equal partition.tso (commit tso)");
            if (pid == historyPid) {
                Assertions.assertEquals(-historyTso, entry.getValue().getPreviousOffset());
            }
        }
    }

    @Test
    public void testInsertValuesConsumesNoStream() throws Exception {
        // INSERT INTO ... VALUES is planned without an analyzed plan.
        String sql = "insert into test_stream.tbl_target values (1, 2)";
        resetQueryContext();
        InsertIntoTableCommand command = (InsertIntoTableCommand) parser.parseSingle(sql);
        AbstractInsertExecutor insertExecutor =
                command.initPlan(connectContext, new StmtExecutor(connectContext, sql), true);
        Assertions.assertTrue(insertExecutor.getStreamUpdateInfos().isEmpty());
    }

    private void resetQueryContext() {
        connectContext.setStartTime();
        UUID uuid = UUID.randomUUID();
        connectContext.setQueryId(new TUniqueId(uuid.getMostSignificantBits(), uuid.getLeastSignificantBits()));
    }
}
