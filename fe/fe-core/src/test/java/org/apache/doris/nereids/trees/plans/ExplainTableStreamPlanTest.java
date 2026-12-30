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

package org.apache.doris.nereids.trees.plans;

import org.apache.doris.analysis.CaseExpr;
import org.apache.doris.analysis.DescriptorTable;
import org.apache.doris.analysis.Expr;
import org.apache.doris.analysis.SlotDescriptor;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.MaterializedIndex.IndexExtState;
import org.apache.doris.catalog.OlapChangelogTableWrapper;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.Replica;
import org.apache.doris.catalog.Tablet;
import org.apache.doris.catalog.stream.BaseTableStream;
import org.apache.doris.catalog.stream.OlapTableStream;
import org.apache.doris.catalog.stream.OlapTableStreamUpdate;
import org.apache.doris.catalog.stream.OlapTableStreamUpdate.PartitionUpdate;
import org.apache.doris.catalog.stream.OlapTableStreamWrapper;
import org.apache.doris.changelog.ChangelogUtils;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeConstants;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.glue.translator.PhysicalPlanTranslator;
import org.apache.doris.nereids.glue.translator.PlanTranslatorContext;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.trees.plans.commands.ExplainCommand;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEProducer;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapTableStreamScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.physical.PhysicalPlan;
import org.apache.doris.nereids.util.MemoTestUtils;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.planner.OlapScanNode;
import org.apache.doris.planner.PlanFragment;
import org.apache.doris.planner.PlanNode;
import org.apache.doris.planner.normalize.QueryCacheNormalizer;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.VariableMgr;
import org.apache.doris.thrift.TChangelogScanType;
import org.apache.doris.thrift.TPaloScanRange;
import org.apache.doris.thrift.TScanRangeLocations;
import org.apache.doris.tso.TSOTimestamp;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * UTs for table stream query plan, including
 * virtual column alias injection and partition id/version.
 */
public class ExplainTableStreamPlanTest extends TestWithFeService {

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
                + "  k2 int not null\n"
                + ")\n"
                + "unique key(k1)\n"
                + "partition by range(k1)\n"
                + "(partition p1 values less than (\"100\"),\n"
                + " partition p2 values less than (\"200\"))\n"
                + "distributed by hash(k1) buckets 1\n"
                + "properties(\"replication_num\"=\"1\","
                + "\"enable_unique_key_merge_on_write\"=\"true\","
                + "\"changelog.enable\"=\"true\","
                // Offset/plan tests below deliberately use historical timestamps.
                + "\"changelog.ttl_seconds\"=\"9223372036854775807\","
                + "\"changelog.need_historical_value\"=\"true\")";
        createTable(createBaseTable);

        Database db = (Database) Env.getCurrentInternalCatalog().getDbOrMetaException("test_stream");
        OlapTable baseTable = (OlapTable) db.getTableOrMetaException("tbl_stream_base");
        // Bump base table partition + replica versions to a value larger than the initial version
        // before creating s1 so that s1 populates historicalPartitionOffset (history path).
        bumpPartitionsAndReplicas(baseTable, 1001L);

        String createStream = "create stream if not exists test_stream.s1 on table test_stream.tbl_stream_base\n"
                + "properties('show_initial_rows' = 'true')";
        createTable(createStream);

        // Create another stream s2 without showing initial rows, then bump versions again so
        // s2 has incremental data (no historicalPartitionOffset).
        String createIncrementalStream =
                "create stream if not exists test_stream.s2 on table test_stream.tbl_stream_base\n"
                        + "properties('show_initial_rows' = 'false')";
        createTable(createIncrementalStream);
        bumpPartitionsAndReplicas(baseTable, 2002L);
        createTable("create table test_stream.tbl_dup_stream_ttl (k1 int, k2 int) "
                + "duplicate key(k1) distributed by hash(k1) buckets 1 properties("
                + "\"replication_num\"=\"1\",\"changelog.enable\"=\"true\","
                + "\"changelog.ttl_seconds\"=\"10\")");
    }

    private static void bumpPartitionsAndReplicas(OlapTable table, long newVersion) {
        for (Partition partition : table.getPartitions()) {
            // Use the same timestamp value as both visibleVersionTime and tso to simulate a
            // transactional commit advancing partition.tso (the dedicated commit-tso field).
            // Without populating tso explicitly, non-transactional setters leave it as -1
            // which would make the stream consider the partition fully consumed.
            long ts = System.currentTimeMillis();
            partition.setVisibleVersionAndTime(newVersion, ts, ts);
            partition.setNextVersion(newVersion + 1);
            for (MaterializedIndex index : partition.getMaterializedIndices(IndexExtState.VISIBLE, true)) {
                for (Tablet tablet : index.getTablets()) {
                    for (Replica replica : tablet.getReplicas()) {
                        replica.updateVersion(newVersion);
                    }
                }
            }
        }
    }

    @Test
    public void testVirtualColumnAliasInjection1() throws Exception {
        String sql = "select __DORIS_STREAM_SEQUENCE_COL__, __DORIS_STREAM_CHANGE_TYPE_COL__ from test_stream.s1";

        Plan rewritePlan = analyze(connectContext, sql)
                .rewrite()
                .getCascadesContext()
                .getRewritePlan();

        LogicalProject<?> project = findFirstLogicalProject(rewritePlan);
        Assertions.assertNotNull(project);
        List<NamedExpression> projects = project.getProjects();
        Assertions.assertEquals(2, projects.size());

        Alias seqAlias = (Alias) projects.get(0);
        Assertions.assertEquals(Column.STREAM_SEQ_COL, seqAlias.getName());
        Assertions.assertTrue(seqAlias.nullable());
        Assertions.assertTrue(seqAlias.child().child(0) instanceof BigIntLiteral);
        Assertions.assertEquals(Long.valueOf(-1L), ((BigIntLiteral) seqAlias.child().child(0)).getValue());

        Alias changeTypeAlias = (Alias) projects.get(1);
        Assertions.assertEquals(Column.STREAM_CHANGE_TYPE_COL, changeTypeAlias.getName());
        Assertions.assertTrue(changeTypeAlias.child() instanceof VarcharLiteral);
        Assertions.assertEquals("APPEND", ((VarcharLiteral) changeTypeAlias.child()).getValue());
    }

    @Test
    public void testVirtualColumnAliasInjection2() throws Exception {
        // show hidden columns
        String sql = "select * from test_stream.s1";
        ConnectContext ctx = createDefaultCtx();
        connectContext.getSessionVariable().feDebug = true;
        ctx.getSessionVariable().showHiddenColumns = true;
        Plan rewritePlan = analyze(ctx, sql)
                .rewrite()
                .getCascadesContext()
                .getRewritePlan();

        LogicalProject<?> project = findFirstLogicalProject(rewritePlan);
        Assertions.assertNotNull(project);
        List<NamedExpression> projects = project.getProjects();
        Assertions.assertEquals(4, projects.size());

        Assertions.assertEquals("k1", projects.get(0).getName());
        Assertions.assertEquals("k2", projects.get(1).getName());
        Alias seqAlias = (Alias) projects.get(2);
        Assertions.assertEquals(Column.STREAM_SEQ_COL, seqAlias.getName());
        Assertions.assertTrue(seqAlias.nullable());
        Assertions.assertTrue(seqAlias.child().child(0) instanceof BigIntLiteral);
        Assertions.assertEquals(Long.valueOf(-1L), ((BigIntLiteral) seqAlias.child().child(0)).getValue());

        Alias changeTypeAlias = (Alias) projects.get(3);
        Assertions.assertEquals(Column.STREAM_CHANGE_TYPE_COL, changeTypeAlias.getName());
        Assertions.assertTrue(changeTypeAlias.child() instanceof VarcharLiteral);
        Assertions.assertEquals("APPEND", ((VarcharLiteral) changeTypeAlias.child()).getValue());
    }

    @Test
    public void testVirtualColumnAliasFilterInjection() throws Exception {
        // test filter
        PlanChecker.from(connectContext)
                .checkPlannerResult("select * from test_stream.s1 where __DORIS_STREAM_SEQUENCE_COL__ = 1");

        PlanChecker.from(connectContext)
                .checkPlannerResult("select * from test_stream.s1 where __DORIS_STREAM_CHANGE_TYPE_COL__ = \"APPEND\"");
    }

    @Test
    public void testVirtualColumnAliasAggregateInjection() throws Exception {
        // test group by
        PlanChecker.from(connectContext)
                .checkPlannerResult("select __DORIS_STREAM_SEQUENCE_COL__, count(*) from test_stream.s1 "
                        + "group by __DORIS_STREAM_SEQUENCE_COL__");
        PlanChecker.from(connectContext)
                .checkPlannerResult("select  __DORIS_STREAM_CHANGE_TYPE_COL__, count(*) from test_stream.s1 "
                        + "group by __DORIS_STREAM_CHANGE_TYPE_COL__");
    }

    @Test
    public void testPartitionSpecify() throws Exception {
        String sql = "explain select * from test_stream.s1 partition p1";
        PlanFragment fragment = getFragment(sql);
        PlanNode root = fragment.getPlanRoot();

        List<OlapScanNode> scanNodes = new ArrayList<>();
        collectOlapScanNodes(root, scanNodes);
        Assertions.assertFalse(scanNodes.isEmpty());
        OlapScanNode scanNode = scanNodes.get(0);
        Database db = (Database) Env.getCurrentInternalCatalog().getDbOrMetaException("test_stream");
        OlapTable baseTable = (OlapTable) db.getTableOrMetaException("tbl_stream_base");
        Assertions.assertEquals(baseTable.getPartition("p1").getId(),
                new ArrayList<>(scanNode.getSelectedPartitionIds()).get(0));
    }

    @Test
    public void testPartitionOffsetAndScanRangeVersion() throws Exception {
        String sql = "explain select * from test_stream.s1";
        PlanFragment fragment = getFragment(sql);
        PlanNode root = fragment.getPlanRoot();

        List<OlapScanNode> scanNodes = new ArrayList<>();
        collectOlapScanNodes(root, scanNodes);
        Assertions.assertFalse(scanNodes.isEmpty());
        OlapScanNode scanNode = scanNodes.get(0);

        Database db = (Database) Env.getCurrentInternalCatalog().getDbOrMetaException("test_stream");
        OlapTable baseTable = (OlapTable) db.getTableOrMetaException("tbl_stream_base");
        OlapTableStream stream =
                (OlapTableStream) db.getTableOrMetaException("s1");

        List<Long> expectedPartitionIds = new ArrayList<>(baseTable.getPartitionIds());
        List<Long> selectedPartitionIds = new ArrayList<>(scanNode.getSelectedPartitionIds());
        Assertions.assertEquals(expectedPartitionIds.size(), selectedPartitionIds.size());
        Assertions.assertTrue(selectedPartitionIds.containsAll(expectedPartitionIds));

        Map<Long, PartitionUpdate> updates = ((OlapTableStreamWrapper) scanNode.getOlapTable())
                .getStreamUpdate(scanNode.getSelectedPartitionIds()).getPartitionUpdates();
        for (Long pid : expectedPartitionIds) {
            Long historicalTso = stream.getPartitionState(pid).getHistoricalTso();
            Assertions.assertEquals(-historicalTso, updates.get(pid).getPreviousOffset());
            Assertions.assertEquals(baseTable.getPartition(pid).getTso(), updates.get(pid).getNextState().getOffset());
        }

        Map<Long, Long> tabletIdToPartitionId = new java.util.HashMap<>();
        for (Partition partition : baseTable.getPartitions()) {
            MaterializedIndex baseIndex = partition.getIndex(baseTable.getBaseIndexId());
            for (Tablet tablet : baseIndex.getTablets()) {
                tabletIdToPartitionId.put(tablet.getId(), partition.getId());
            }
        }

        List<TScanRangeLocations> locations = scanNode.getScanRangeLocations(Long.MAX_VALUE);
        Assertions.assertFalse(locations.isEmpty());
        for (TScanRangeLocations loc : locations) {
            long tabletId = loc.getScanRange().getPaloScanRange().getTabletId();
            long partitionId = tabletIdToPartitionId.get(tabletId);
            String expectedVersion = String.valueOf(baseTable.getPartition(partitionId).getVisibleVersion());
            String version = loc.getScanRange().getPaloScanRange().getVersion();
            Assertions.assertEquals(expectedVersion, version);
        }
    }

    @Test
    public void testIncrementalScanChangeTypeProjectionIsCaseExpr() throws Exception {
        ConnectContext ctx = createDefaultCtx();
        ctx.setDatabase("test_stream");
        ctx.getSessionVariable().showHiddenColumns = true;

        StatementScopeIdGenerator.clear();
        PlanFragment fragment = getFragment(ctx, "explain select * from test_stream.s2");
        PlanNode root = fragment.getPlanRoot();

        List<OlapScanNode> scanNodes = new ArrayList<>();
        collectOlapScanNodes(root, scanNodes);
        Assertions.assertFalse(scanNodes.isEmpty());

        boolean foundIncrementalCaseExpr = false;
        for (OlapScanNode scanNode : scanNodes) {
            List<Expr> projectList = scanNode.getProjectList();
            if (projectList == null || projectList.size() < 4) {
                continue;
            }
            Expr changeTypeExpr = projectList.get(3);
            if (changeTypeExpr instanceof CaseExpr) {
                foundIncrementalCaseExpr = true;
                break;
            }
        }
        Assertions.assertTrue(foundIncrementalCaseExpr,
                "incremental stream scan should keep change type projection as CaseExpr");
    }

    @Test
    public void testIncrementalScanRangeUsesPartitionOffsetAsStartTSO() throws Exception {
        // s2 was created with show_initial_rows=false, so partitionOffset is seeded to the
        // visibleVersionTime captured at creation time. After we bumped versions in
        // runBeforeAll, the current partition.visibleVersionTime is strictly greater. The
        // scan range should advertise a STREAM read source bounded by [partitionOffset,
        // partition.visibleVersionTime).
        Database db = (Database) Env.getCurrentInternalCatalog().getDbOrMetaException("test_stream");
        OlapTable baseTable = (OlapTable) db.getTableOrMetaException("tbl_stream_base");
        OlapTableStream stream = (OlapTableStream) db.getTableOrMetaException("s2");

        ConnectContext ctx = createDefaultCtx();
        ctx.setDatabase("test_stream");
        ctx.getSessionVariable().showHiddenColumns = true;
        StatementScopeIdGenerator.clear();
        PlanFragment fragment = getFragment(ctx, "explain select * from test_stream.s2");

        List<OlapScanNode> scanNodes = new ArrayList<>();
        collectOlapScanNodes(fragment.getPlanRoot(), scanNodes);
        Assertions.assertFalse(scanNodes.isEmpty());

        TChangelogScanType expectedScanType = BaseTableStream.StreamScanType.toThrift(stream.getStreamScanType());
        Map<Long, Long> tabletIdToPartitionId = buildTabletIdToPartitionId(baseTable);

        boolean assertedAtLeastOne = false;
        for (OlapScanNode scanNode : scanNodes) {
            if (!scanNode.isIncrementalScan()) {
                continue;
            }
            List<TScanRangeLocations> locations = scanNode.getScanRangeLocations(Long.MAX_VALUE);
            Assertions.assertFalse(locations.isEmpty());
            for (TScanRangeLocations loc : locations) {
                TPaloScanRange range = loc.getScanRange().getPaloScanRange();
                long tabletId = range.getTabletId();
                long pid = tabletIdToPartitionId.get(tabletId);
                // BE reads [startTso, endTso), so the recorded offset is shifted to its next TSO.
                long expectedStart = TSOTimestamp.nextTso(stream.getPartitionState(pid).getOffset());
                Assertions.assertEquals(expectedScanType, range.getChangelogScanType(),
                        "changelog scan type should match stream consume type");
                Assertions.assertEquals(expectedStart, range.getStartTso(),
                        "startTSO should equal stream partitionOffset (last committed changelog TSO) + 1");
                assertedAtLeastOne = true;
            }
        }
        Assertions.assertTrue(assertedAtLeastOne,
                "expected at least one incremental scan range to assert changelog TSO bounds against");
    }

    @Test
    public void testFilterKeepsTabletsOfTheScannedIndex() throws Exception {
        Database db = (Database) Env.getCurrentInternalCatalog().getDbOrMetaException("test_stream");
        OlapTable baseTable = (OlapTable) db.getTableOrMetaException("tbl_stream_base");
        // s1 reads the base index, s2 reads the changelog index.
        assertScansTabletsOfIndex(baseTable, "select * from test_stream.s1 where k2 = 1",
                baseTable.getBaseIndexId());
        assertScansTabletsOfIndex(baseTable, "select * from test_stream.s2 where k2 = 1",
                baseTable.getChangelogIndexMeta().getIndexId());
        assertScansTabletsOfIndex(baseTable, "select * from test_stream.s2 where k1 < 200 and "
                + "__DORIS_STREAM_CHANGE_TYPE_COL__ = 'APPEND'", baseTable.getChangelogIndexMeta().getIndexId());
    }

    private void assertScansTabletsOfIndex(OlapTable table, String sql, long indexId) throws Exception {
        List<Long> expectedTabletIds = new ArrayList<>();
        for (Partition partition : table.getPartitions()) {
            expectedTabletIds.addAll(partition.getIndex(indexId).getTabletIdsInOrder());
        }
        OlapScanNode scanNode = getOnlyOlapScanNode("explain " + sql);
        List<Long> tabletIds = new ArrayList<>();
        for (TScanRangeLocations location : scanNode.getScanRangeLocations(Long.MAX_VALUE)) {
            tabletIds.add(location.getScanRange().getPaloScanRange().getTabletId());
        }
        expectedTabletIds.sort(null);
        tabletIds.sort(null);
        Assertions.assertEquals(expectedTabletIds, tabletIds);
        // The backend returns the requested columns at their positions only when pre-aggregation is on.
        Assertions.assertTrue(scanNode.isPreAggregation());
    }

    @Test
    public void testIncrementalScanReadsChangelogColumnsAfterAddColumn() throws Exception {
        createTable("create table test_stream.tbl_stream_add_column (k1 int, v1 int) unique key(k1) "
                + "distributed by hash(k1) buckets 1 properties(\"replication_num\"=\"1\","
                + "\"enable_unique_key_merge_on_write\"=\"true\",\"changelog.enable\"=\"true\","
                + "\"changelog.need_historical_value\"=\"true\")");
        createTable("create stream test_stream.s_add_column on table test_stream.tbl_stream_add_column\n"
                + "properties('show_initial_rows' = 'false')");
        alterTableSync("alter table test_stream.tbl_stream_add_column add column v2 varchar(32) default 'x'");
        Database db = (Database) Env.getCurrentInternalCatalog().getDbOrMetaException("test_stream");
        OlapTable table = (OlapTable) db.getTableOrMetaException("tbl_stream_add_column");
        bumpPartitionsAndReplicas(table, 3003L);

        OlapScanNode scanNode = getOnlyOlapScanNode("explain select k1, v1, v2 from test_stream.s_add_column");
        List<Column> changelogSchema = table.getChangelogIndexMeta().getSchema();
        for (SlotDescriptor slot : scanNode.getTupleDesc().getSlots()) {
            Column expected = changelogSchema.stream()
                    .filter(column -> column.getName().equals(slot.getColumn().getName())).findFirst().get();
            Assertions.assertEquals(expected.getUniqueId(), slot.getColumn().getUniqueId(), expected.getName());
        }
        // The new column has different unique ids in the two schemas, so the check above can fail.
        Column newColumn = changelogSchema.stream()
                .filter(column -> column.getName().equals("v2")).findFirst().get();
        Assertions.assertNotEquals(table.getColumn("v2").getUniqueId(), newColumn.getUniqueId());
    }

    @Test
    public void testChangelogTableFunctionPlan() throws Exception {
        Database db = (Database) Env.getCurrentInternalCatalog().getDbOrMetaException("test_stream");
        OlapTable baseTable = (OlapTable) db.getTableOrMetaException("tbl_stream_base");
        OlapScanNode scanNode = getOnlyOlapScanNode(
                "explain select * from changelog(\"table\" = \"tbl_stream_base\")");
        Assertions.assertEquals(baseTable.getChangelogIndexMeta().getIndexId(), scanNode.getSelectedIndexId());
    }

    private OlapScanNode getOnlyOlapScanNode(String sql) throws Exception {
        StatementScopeIdGenerator.clear();
        List<OlapScanNode> scanNodes = new ArrayList<>();
        collectOlapScanNodes(getFragment(sql).getPlanRoot(), scanNodes);
        Assertions.assertEquals(1, scanNodes.size());
        return scanNodes.get(0);
    }

    @Test
    public void testIncrementalScanStartTsoAdvancesAfterOffsetCommit() throws Exception {
        // Closed-loop validation: after the offset is advanced via unprotectedUpdateStreamUpdate,
        // a subsequent explain plan must use the new offset as the startTSO.
        Database db = (Database) Env.getCurrentInternalCatalog().getDbOrMetaException("test_stream");
        OlapTable baseTable = (OlapTable) db.getTableOrMetaException("tbl_stream_base");
        OlapTableStream stream = (OlapTableStream) db.getTableOrMetaException("s2");

        ConnectContext ctx = createDefaultCtx();
        ctx.setDatabase("test_stream");
        ctx.getSessionVariable().showHiddenColumns = true;

        // 1st explain: capture current scan node's stream update (prev/next per partition).
        StatementScopeIdGenerator.clear();
        PlanFragment fragment1 = getFragment(ctx, "explain select * from test_stream.s2");
        List<OlapScanNode> scanNodes1 = new ArrayList<>();
        collectOlapScanNodes(fragment1.getPlanRoot(), scanNodes1);
        OlapScanNode incrementalScan1 = null;
        for (OlapScanNode scanNode : scanNodes1) {
            if (scanNode.isIncrementalScan()) {
                incrementalScan1 = scanNode;
                break;
            }
        }
        Assertions.assertNotNull(incrementalScan1);
        OlapTableStreamUpdate update = ((OlapChangelogTableWrapper) incrementalScan1.getOlapTable()).getParent().get()
                .getStreamUpdate(incrementalScan1.getSelectedPartitionIds());
        Map<Long, Long> nextOffsets = new java.util.HashMap<>();
        update.getPartitionUpdates().forEach((id, partitionUpdate) ->
                nextOffsets.put(id, partitionUpdate.getNextState().getOffset()));
        Assertions.assertFalse(nextOffsets.isEmpty());

        // Commit the offsets.
        baseTable.writeLock();
        try {
            stream.unprotectedUpdateStreamUpdate(update, System.currentTimeMillis());
        } finally {
            baseTable.writeUnlock();
        }
        for (Map.Entry<Long, Long> entry : nextOffsets.entrySet()) {
            Assertions.assertEquals(entry.getValue(), stream.getPartitionState(entry.getKey()).getOffset(),
                    "partitionOffset should be advanced to committed next TSO");
        }

        // Simulate another BE-side commit by bumping partition versions further.
        bumpPartitionsAndReplicas(baseTable, 3003L);

        // 2nd explain: new startTSO should equal the previous explain's endTSO.
        StatementScopeIdGenerator.clear();
        PlanFragment fragment2 = getFragment(ctx, "explain select * from test_stream.s2");
        List<OlapScanNode> scanNodes2 = new ArrayList<>();
        collectOlapScanNodes(fragment2.getPlanRoot(), scanNodes2);

        Map<Long, Long> tabletIdToPartitionId = buildTabletIdToPartitionId(baseTable);
        boolean assertedAtLeastOne = false;
        for (OlapScanNode scanNode : scanNodes2) {
            if (!scanNode.isIncrementalScan()) {
                continue;
            }
            List<TScanRangeLocations> locations = scanNode.getScanRangeLocations(Long.MAX_VALUE);
            for (TScanRangeLocations loc : locations) {
                TPaloScanRange range = loc.getScanRange().getPaloScanRange();
                long pid = tabletIdToPartitionId.get(range.getTabletId());
                // BE reads [startTso, endTso), so the stream wrapper shifts the recorded offset by +1.
                Assertions.assertEquals(TSOTimestamp.nextTso(nextOffsets.get(pid)), range.getStartTso(),
                        "after offset commit, new startTSO must equal the previously committed next TSO + 1");
                assertedAtLeastOne = true;
            }
        }
        Assertions.assertTrue(assertedAtLeastOne);
    }

    @Test
    public void testStreamRejectsScanParams() {
        for (String streamName : new String[] {"s1", "s2"}) {
            AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                    () -> analyze(connectContext, "select * from test_stream." + streamName
                            + "@incr('incrementType'='DETAIL')"));
            Assertions.assertTrue(error.getMessage().contains("Invalid param type for olap table stream : incr"),
                    error.getMessage());
        }
    }

    @Test
    public void testStreamScanWithSelectedPartitionIdsMarksPartitionPruned() {
        Plan analyzedPlan = analyze(connectContext, "select * from test_stream.s2 where k1 < 100")
                .getCascadesContext()
                .getRewritePlan();

        LogicalOlapTableStreamScan streamScan = findFirstLogicalStreamScan(analyzedPlan);
        Assertions.assertNotNull(streamScan);
        Assertions.assertFalse(streamScan.isPartitionPruned());

        LogicalOlapTableStreamScan prunedScan =
                streamScan.withSelectedPartitionIds(streamScan.getSelectedPartitionIds(), false);

        Assertions.assertTrue(prunedScan.isPartitionPruned());
        Assertions.assertFalse(prunedScan.hasPartitionPredicate());
    }

    @Test
    public void testIncrementalStreamScanForcesValueColumnsNullable() throws Exception {
        // s2 is an incremental (INCREMENTAL read mode) stream over a unique-key table
        // (k1 key, k2 value). computeOutput must force non-key value columns to nullable so the
        // scan output stays consistent with the changelog after/before value columns, while key
        // columns keep their original nullability (forceNullable is skipped for keys).
        Database db = (Database) Env.getCurrentInternalCatalog().getDbOrMetaException("test_stream");
        OlapTable base = (OlapTable) db.getTableOrMetaException("tbl_stream_base");
        boolean baseK1Nullable = base.getBaseSchema(false).stream()
                .filter(c -> c.getName().equals("k1"))
                .findFirst()
                .get()
                .isAllowNull();
        boolean baseK2Nullable = base.getBaseSchema(false).stream()
                .filter(c -> c.getName().equals("k2"))
                .findFirst()
                .get()
                .isAllowNull();
        Assertions.assertFalse(baseK2Nullable,
                "value column k2 must be NOT NULL in the catalog baseline so widening to nullable is provable");

        Plan analyzedPlan = analyze(connectContext, "select * from test_stream.s2")
                .getCascadesContext()
                .getRewritePlan();

        LogicalOlapTableStreamScan streamScan = findFirstLogicalStreamScan(analyzedPlan);
        Assertions.assertNotNull(streamScan);

        Slot k1 = findSlot(streamScan, "k1");
        Slot k2 = findSlot(streamScan, "k2");
        Assertions.assertNotNull(k1, "key column k1 must be present in stream scan output");
        Assertions.assertNotNull(k2, "value column k2 must be present in stream scan output");
        Assertions.assertEquals(baseK1Nullable, k1.nullable(),
                "key column k1 must keep its original nullability (not force-nullable)");
        Assertions.assertTrue(k2.nullable(), "non-key value column k2 must be forced nullable");
    }

    @Test
    public void testIncrTimestampRangePropagatesToScanRangeTso() throws Exception {
        // An @incr('startTimestamp'=..., 'endTimestamp'=...) query on the MOW base table goes
        // through makeUniformedTimestampRangeMap in BindRelation, which seeds a per-partition
        // (start, end) offset on the OlapChangelogTableWrapper. OlapScanNode.getScanRangeLocations then
        // stamps those offsets onto every scan range as startTso/endTso. Verify the whole chain by
        // asserting every incremental scan range carries the composed start/end TSO for its partition.
        String startTs = "2026-05-25 20:51:28";
        String endTs = "2026-05-25 21:51:28";
        // @incr is left-closed right-open [start, end): BE uses GE/LT on the composed bounds directly.
        long expectedStartTso = TSOTimestamp.composePhysicalTimestamp(OlapScanNode.parseChangeTimestamp(startTs));
        long expectedEndTso = TSOTimestamp.composePhysicalTimestamp(OlapScanNode.parseChangeTimestamp(endTs));

        ConnectContext ctx = createDefaultCtx();
        ctx.setDatabase("test_stream");
        ctx.getSessionVariable().showHiddenColumns = true;
        StatementScopeIdGenerator.clear();
        String sql = "explain select * from test_stream.tbl_stream_base"
                + "@incr('startTimestamp' = '" + startTs + "', 'endTimestamp' = '" + endTs + "')";
        PlanFragment fragment = getFragment(ctx, sql);

        List<OlapScanNode> scanNodes = new ArrayList<>();
        collectOlapScanNodes(fragment.getPlanRoot(), scanNodes);
        Assertions.assertFalse(scanNodes.isEmpty());

        boolean assertedAtLeastOne = false;
        for (OlapScanNode scanNode : scanNodes) {
            if (!(scanNode.getOlapTable() instanceof OlapChangelogTableWrapper)) {
                continue;
            }
            List<TScanRangeLocations> locations = scanNode.getScanRangeLocations(Long.MAX_VALUE);
            Assertions.assertFalse(locations.isEmpty());
            for (TScanRangeLocations loc : locations) {
                TPaloScanRange range = loc.getScanRange().getPaloScanRange();
                Assertions.assertEquals(expectedStartTso, range.getStartTso(),
                        "startTSO should equal the composed @incr startTimestamp for every partition");
                Assertions.assertEquals(expectedEndTso, range.getEndTso(),
                        "endTSO should equal the composed @incr endTimestamp for every partition");
                assertedAtLeastOne = true;
            }
        }
        Assertions.assertTrue(assertedAtLeastOne,
                "expected at least one incremental scan range to assert TSO bounds against");
    }

    @Test
    public void testChangelogTtlCutoffPropagatesToScanRanges() throws Exception {
        ConnectContext ctx = createDefaultCtx();
        ctx.setDatabase("test_stream");
        String sql = "explain select * from test_stream.tbl_dup_stream_ttl"
                + "@incr('incrementType' = 'DETAIL')";
        long referenceTso = TSOTimestamp.composePhysicalTimestamp(System.currentTimeMillis() + 60_000);
        long expectedStartTso = TSOTimestamp.nextTso(TSOTimestamp.calculateCutoff(referenceTso, 10));

        StatementContext statementContext = MemoTestUtils.createStatementContext(ctx, sql);
        statementContext.getOrRegisterChangelogReferenceTso(() -> referenceTso);
        NereidsPlanner planner = new NereidsPlanner(statementContext);
        LogicalPlan logicalPlan = (LogicalPlan) ((Explainable) (((ExplainCommand) parser.parseSingle(sql))
                .getLogicalPlan())).getExplainPlan(ctx);
        PhysicalPlan plan = planner.planWithLock(logicalPlan, PhysicalProperties.ANY);
        PlanFragment fragment = new PhysicalPlanTranslator(new PlanTranslatorContext(planner.getCascadesContext()))
                .translatePlan(plan);

        List<OlapScanNode> scanNodes = new ArrayList<>();
        collectOlapScanNodes(fragment.getPlanRoot(), scanNodes);
        List<TPaloScanRange> ranges = scanNodes.stream()
                .filter(scan -> scan.getOlapTable() instanceof OlapChangelogTableWrapper)
                .flatMap(scan -> scan.getScanRangeLocations(Long.MAX_VALUE).stream())
                .map(location -> location.getScanRange().getPaloScanRange())
                .collect(java.util.stream.Collectors.toList());
        Assertions.assertFalse(ranges.isEmpty());
        ranges.forEach(range -> Assertions.assertEquals(expectedStartTso, range.getStartTso()));
    }

    @Test
    public void testChangelogTtlRejectsExpiredMinDeltaOffset() throws Exception {
        ConnectContext ctx = createDefaultCtx();
        ctx.setDatabase("test_stream");
        String sql = "explain select * from test_stream.tbl_dup_stream_ttl@incr("
                + "'startTimestamp' = '1971-01-01 00:00:00', 'incrementType' = 'MIN_DELTA')";
        StatementContext statementContext = MemoTestUtils.createStatementContext(ctx, sql);
        statementContext.getOrRegisterChangelogReferenceTso(
                () -> TSOTimestamp.composePhysicalTimestamp(System.currentTimeMillis()));
        NereidsPlanner planner = new NereidsPlanner(statementContext);
        LogicalPlan logicalPlan = (LogicalPlan) ((Explainable) (((ExplainCommand) parser.parseSingle(sql))
                .getLogicalPlan())).getExplainPlan(ctx);

        org.apache.doris.nereids.exceptions.AnalysisException exception = Assertions.assertThrows(
                org.apache.doris.nereids.exceptions.AnalysisException.class,
                () -> planner.planWithLock(logicalPlan, PhysicalProperties.ANY));
        Assertions.assertTrue(exception.getMessage().contains(ChangelogUtils.CHANGELOG_OFFSET_EXPIRED));
    }

    @Test
    public void testChangelogTtlDisablesQueryCache() throws Exception {
        ConnectContext ctx = createDefaultCtx();
        ctx.setDatabase("test_stream");
        PlanFragment fragment = getFragment(ctx, "explain select count(*) "
                + "from test_stream.tbl_dup_stream_ttl@incr('incrementType' = 'DETAIL')");

        Assertions.assertFalse(new QueryCacheNormalizer(fragment, new DescriptorTable())
                .normalize(ctx).isPresent());
    }

    @Test
    public void testRecordPlanForMvPreRewriteNormalizesStreamScanInsideCte() throws Exception {
        ConnectContext ctx = createDefaultCtx();
        ctx.setDatabase("test_stream");
        ctx.getSessionVariable().showHiddenColumns = true;
        ctx.getSessionVariable().enableMaterializedViewRewrite = true;

        String sql = "explain with cte as ("
                + "select k1, __DORIS_STREAM_CHANGE_TYPE_COL__ as change_type from test_stream.s2"
                + ") "
                + "select t1.k1 "
                + "from (select k1, change_type from cte where change_type in ('APPEND', 'UPDATE_AFTER')) t1 "
                + "join (select k1, change_type from cte where change_type in ('DELETE', 'UPDATE_BEFORE')) t2 "
                + "on t1.k1 = t2.k1";

        StatementScopeIdGenerator.clear();
        StatementContext statementContext = MemoTestUtils.createStatementContext(ctx, sql);
        statementContext.setForceRecordTmpPlan(true);
        NereidsPlanner planner = new NereidsPlanner(statementContext);
        LogicalPlan logicalPlan = (LogicalPlan) ((Explainable) (((ExplainCommand) parser.parseSingle(sql))
                .getLogicalPlan())).getExplainPlan(ctx);
        planner.planWithLock(logicalPlan, PhysicalProperties.ANY);

        List<Plan> tmpPlans = planner.getCascadesContext().getStatementContext().getTmpPlanForMvRewrite();
        Assertions.assertFalse(tmpPlans.isEmpty());
        for (Plan tmpPlan : tmpPlans) {
            Assertions.assertFalse(containsRawStreamScan(tmpPlan),
                    "tmp plan for mv pre rewrite should have normalized stream scans inside cte children");
        }
    }

    @Test
    public void testStreamScanInsideMaterializedCteIsNormalized() {
        connectContext.getSessionVariable().inlineCTEReferencedThreshold = 0;
        try {
            Plan plan = analyze(connectContext, "with cte as"
                            + " (select k1, k2, __DORIS_STREAM_CHANGE_TYPE_COL__ as change_type"
                            + " from test_stream.s2) select a.k1, b.change_type from cte a join cte b"
                            + " on a.k1 = b.k1 where a.change_type = 'APPEND'")
                    .rewrite()
                    .getPlan();
            Assertions.assertTrue(plan.anyMatch(LogicalCTEProducer.class::isInstance), plan.treeString());
            Assertions.assertTrue(plan.anyMatch(LogicalOlapTableStreamScan.class::isInstance), plan.treeString());
            Assertions.assertFalse(containsRawStreamScan(plan), plan.treeString());
        } finally {
            connectContext.getSessionVariable().inlineCTEReferencedThreshold =
                    VariableMgr.newSessionVariable().inlineCTEReferencedThreshold;
        }
    }

    @Test
    public void testStreamBuildSideKeepsRuntimeFilter() throws Exception {
        // Without statistics a runtime filter built from a whole table is pruned, but the changes of a
        // stream are a part of the table.
        Assertions.assertEquals(0, countRuntimeFilters("tbl_dup_stream_ttl"));
        Assertions.assertNotEquals(0, countRuntimeFilters("s2"));
        Assertions.assertNotEquals(0, countRuntimeFilters("tbl_stream_base@incr('incrementType'='MIN_DELTA')"));
    }

    private static PlanChecker analyze(ConnectContext ctx, String sql) {
        PlanChecker checker = PlanChecker.from(ctx).parse(sql);
        checker.getCascadesContext().getStatementContext().getOrRegisterChangelogReferenceTso(
                () -> TSOTimestamp.composePhysicalTimestamp(System.currentTimeMillis()));
        return checker.analyze();
    }

    private int countRuntimeFilters(String buildSide) throws Exception {
        String sql = "explain select p.k2 from test_stream.tbl_stream_base p join [broadcast] test_stream."
                + buildSide + " b on p.k2 = b.k2";
        StatementScopeIdGenerator.clear();
        NereidsPlanner planner = new NereidsPlanner(MemoTestUtils.createStatementContext(connectContext, sql));
        plan(planner, connectContext, sql);
        return planner.getCascadesContext().getRuntimeFilterContext()
                .getNereidsRuntimeFilter().size();
    }

    private static Slot findSlot(LogicalOlapTableStreamScan scan, String name) {
        for (Slot slot : scan.getOutput()) {
            if (slot.getName().equals(name)) {
                return slot;
            }
        }
        return null;
    }

    private LogicalOlapTableStreamScan findFirstLogicalStreamScan(Plan plan) {
        if (plan instanceof LogicalOlapTableStreamScan) {
            return (LogicalOlapTableStreamScan) plan;
        }
        for (Plan child : plan.children()) {
            LogicalOlapTableStreamScan found = findFirstLogicalStreamScan(child);
            if (found != null) {
                return found;
            }
        }
        return null;
    }

    private boolean containsRawStreamScan(Plan plan) {
        if (plan instanceof LogicalOlapTableStreamScan && !((LogicalOlapTableStreamScan) plan).isNormalized()) {
            return true;
        }
        for (Plan child : plan.children()) {
            if (containsRawStreamScan(child)) {
                return true;
            }
        }
        return false;
    }

    private Map<Long, Long> buildTabletIdToPartitionId(OlapTable baseTable) {
        Map<Long, Long> tabletIdToPartitionId = new java.util.HashMap<>();
        for (Partition partition : baseTable.getPartitions()) {
            for (MaterializedIndex index : partition.getMaterializedIndices(IndexExtState.VISIBLE, true)) {
                for (Tablet tablet : index.getTablets()) {
                    tabletIdToPartitionId.put(tablet.getId(), partition.getId());
                }
            }
        }
        return tabletIdToPartitionId;
    }

    private void collectOlapScanNodes(PlanNode node, List<OlapScanNode> result) {
        if (node instanceof OlapScanNode) {
            result.add((OlapScanNode) node);
        }
        for (PlanNode child : node.getChildren()) {
            collectOlapScanNodes(child, result);
        }
    }

    private LogicalProject<?> findFirstLogicalProject(Plan plan) {
        if (plan instanceof LogicalProject) {
            return (LogicalProject<?>) plan;
        }
        for (Plan child : plan.children()) {
            LogicalProject<?> found = findFirstLogicalProject(child);
            if (found != null) {
                return found;
            }
        }
        return null;
    }

    private PlanFragment getFragment(String sql) throws Exception {
        return getFragment(connectContext, sql);
    }

    private PlanFragment getFragment(ConnectContext ctx, String sql) throws Exception {
        StatementScopeIdGenerator.clear();
        NereidsPlanner planner = new NereidsPlanner(MemoTestUtils.createStatementContext(ctx, sql));
        PhysicalPlan plan = plan(planner, ctx, sql);
        return new PhysicalPlanTranslator(new PlanTranslatorContext(planner.getCascadesContext()))
                .translatePlan(plan);
    }

    private PhysicalPlan plan(NereidsPlanner planner, ConnectContext ctx, String sql) throws Exception {
        LogicalPlan logicalPlan = (LogicalPlan) ((Explainable) (((ExplainCommand) parser.parseSingle(sql))
                .getLogicalPlan())).getExplainPlan(ctx);
        return (PhysicalPlan) planner.planWithLock(logicalPlan, PhysicalProperties.ANY);
    }
}
