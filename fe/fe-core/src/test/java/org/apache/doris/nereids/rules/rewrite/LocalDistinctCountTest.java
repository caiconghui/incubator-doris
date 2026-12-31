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

package org.apache.doris.nereids.rules.rewrite;

import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.ExceptionChecker;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.planner.AggregationNode;
import org.apache.doris.planner.OlapScanNode;
import org.apache.doris.planner.PlanFragment;
import org.apache.doris.planner.PlanNode;
import org.apache.doris.thrift.TExplainLevel;
import org.apache.doris.thrift.TUniqueId;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

public class LocalDistinctCountTest extends TestWithFeService {
    private static final String CLUSTERED = "multi_distinct_count_clustered";
    private static final String SEGMENTED = "multi_distinct_count_segmented";
    private static final String DISJOINT = "multi_distinct_count_distribute_key";

    @Override
    protected void runBeforeAll() throws Exception {
        createDatabase("test");
        connectContext.setDatabase("test");
        createTable("create table test.uv_events (uv_id bigint not null, pv_id bigint not null,"
                + " pv_1_id bigint not null, order_id varchar(32) null, item_id bigint not null, dt date not null,"
                + " type varchar(16) not null, c1 varchar(16) not null, c2 varchar(16) not null, amount int)\n"
                + "duplicate key(uv_id, pv_id, pv_1_id)\n"
                + "partition by range(dt) (partition p1 values less than ('2026-01-02'),"
                + " partition p2 values less than ('2026-01-03'))\n"
                + "distributed by hash(uv_id) buckets 4\n"
                + "properties('replication_num' = '1', 'functional_dependencies' ="
                + " 'pv_1_id->pv_id, PV_ID->uv_id, order_id->uv_id, c2->c1')");
        createTable("create table test.uv_by_type (type varchar(16) not null, dt date not null, uv_id bigint not null,"
                + " pv_id bigint, item_id bigint)\n"
                + "duplicate key(type, dt, uv_id)\n"
                + "distributed by hash(uv_id) buckets 4\n"
                + "properties('replication_num' = '1', 'functional_dependencies' = 'pv_id->uv_id')");
        createTable("create table test.plain (uv_id bigint not null, dt date not null)\n"
                + "duplicate key(uv_id) distributed by hash(uv_id) buckets 4 properties('replication_num' = '1')");
        connectContext.getSessionVariable().setDisableNereidsRules("PRUNE_EMPTY_PARTITION");
    }

    @BeforeEach
    void resetSession() {
        connectContext.setQueryId(new TUniqueId(1, 1));
        connectContext.getSessionVariable().enableLocalDistinctCount = true;
        connectContext.getSessionVariable().enableSpill = false;
        connectContext.getSessionVariable().aggPhase = 0;
    }

    private NereidsPlanner plan(String sql) {
        return PlanChecker.from(connectContext).plan(sql);
    }

    private <T extends PlanNode> List<T> collect(NereidsPlanner planner, Class<T> clazz) {
        // The tree of a fragment contains the trees below its exchanges.
        List<T> nodes = new ArrayList<>();
        for (PlanFragment fragment : planner.getFragments()) {
            fragment.getPlanRoot().collect(clazz, nodes);
        }
        return nodes.stream().distinct().collect(Collectors.toList());
    }

    private void assertUses(String sql, int orderedKeyPrefix, String... functions) {
        NereidsPlanner planner = plan(sql);
        String explain = String.join("\n", planner.getFragments().stream()
                .map(fragment -> fragment.getExplainString(TExplainLevel.VERBOSE)).toArray(String[]::new));
        for (String function : functions) {
            Assertions.assertTrue(explain.contains(function), sql + "\n" + explain);
        }
        for (String function : new String[] {CLUSTERED, SEGMENTED, DISJOINT}) {
            if (!Arrays.asList(functions).contains(function)) {
                Assertions.assertFalse(explain.contains(function), sql + "\n" + explain);
            }
        }
        List<OlapScanNode> scans = collect(planner, OlapScanNode.class);
        Assertions.assertEquals(1, scans.size());
        Assertions.assertEquals(orderedKeyPrefix, scans.get(0).getOrderedKeyPrefix());
        if (functions.length > 0) {
            // The local aggregate must not pass rows through.
            Assertions.assertEquals(2, collect(planner, AggregationNode.class).size());
            Assertions.assertFalse(explain.contains("STREAMING"), explain);
        }
        if (orderedKeyPrefix > 0) {
            Assertions.assertFalse(scans.get(0).isSerialOperator());
        }
    }

    @Test
    void testNestedIdsAreClustered() {
        assertUses("select dt, c1, c2, count(distinct pv_1_id), count(distinct pv_id), count(distinct uv_id), sum(amount)"
                + " from uv_events where type = 'app' group by dt, c1, c2", 3, CLUSTERED);
        assertUses("select dt, count(distinct uv_id) from uv_events group by dt", 1, CLUSTERED);
        assertUses("select dt as d, count(distinct pv) from (select dt, pv_id as pv from uv_events where amount > 3) t"
                + " group by dt", 2, CLUSTERED);
    }

    @Test
    void testUnorderedIdUsesSegments() {
        assertUses("select dt, count(distinct order_id) from uv_events group by dt", 1, SEGMENTED);
        assertUses("select dt, c1, count(distinct order_id), count(distinct pv_id) from uv_events where type = 'app'"
                + " group by dt, c1", 2, SEGMENTED, CLUSTERED);
    }

    @Test
    void testPartitionColumnMustBeFixed() {
        // The same user is in the tablets of two days.
        assertUses("select c1, count(distinct uv_id) from uv_events group by c1", 0);
        assertUses("select c1, count(distinct uv_id) from uv_events where dt = '2026-01-01' group by c1", 1, CLUSTERED);
        assertUses("select date_trunc(dt, 'month'), count(distinct uv_id) from uv_events group by 1", 0);
    }

    @Test
    void testUnrelatedIdIsNotRewritten() {
        // An item belongs to many users.
        assertUses("select dt, count(distinct item_id) from uv_events group by dt", 0);
        assertUses("select dt, uv_id, count(distinct item_id) from uv_events group by dt, uv_id", 0, DISJOINT);
    }

    @Test
    void testConstantColumnsBeforeTheId() {
        assertUses("select c, count(distinct uv_id) from (select type c, uv_id from uv_by_type where dt = '2026-01-01') t"
                + " group by c", 3, CLUSTERED);
        // Without the filter, the rows of a user are spread over the dates.
        assertUses("select type, count(distinct uv_id) from uv_by_type group by type", 0, DISJOINT);
        assertUses("select type, dt, count(distinct pv_id) from uv_by_type group by type, dt", 3, SEGMENTED);
    }

    @Test
    void testDependentGroupKeysAreNotHashed() {
        // c2 determines c1
        String sql = "select c1, count(distinct uv_id), c2, dt from uv_events group by dt, c1, c2";
        assertUses(sql, 1, CLUSTERED);
        for (AggregationNode node : collect(plan(sql), AggregationNode.class)) {
            Assertions.assertEquals(2, node.getAggInfo().getGroupingExprs().size());
        }
        assertGroupKeys("select c1, dt, count(*) from uv_events group by dt, c1", 2);
        assertGroupKeys("select c1, c2, pv_1_id, uv_id, sum(amount) from uv_events group by c1, c2, pv_1_id, uv_id", 2);
        // order_id is nullable, so the users without an order are different groups.
        assertGroupKeys("select order_id, uv_id, sum(amount) from uv_events group by order_id, uv_id", 2);
        assertGroupKeys("select a.c1, a.c2, b.c2, count(*) from uv_events a join uv_events b on a.uv_id = b.pv_id"
                + " group by a.c1, a.c2, b.c2", 2);
    }

    private void assertGroupKeys(String sql, int size) {
        for (AggregationNode node : collect(plan(sql), AggregationNode.class)) {
            Assertions.assertEquals(size, node.getAggInfo().getGroupingExprs().size(), sql);
        }
    }

    @Test
    void testUnsupportedCases() {
        // no dependencies declared
        assertUses("select dt, count(distinct uv_id) from plain group by dt", 0);
        assertUses("select dt, count(distinct uv_id, pv_id) from uv_events group by dt", 0);
        assertUses("select dt, count(distinct uv_id), sum(distinct amount) from uv_events group by dt", 0);
        connectContext.getSessionVariable().enableSpill = true;
        assertUses("select dt, count(distinct uv_id) from uv_events group by dt", 0);
        connectContext.getSessionVariable().enableSpill = false;
        connectContext.getSessionVariable().aggPhase = 1;
        assertUses("select dt, count(distinct uv_id) from uv_events group by dt", 0);
        connectContext.getSessionVariable().aggPhase = 0;
        connectContext.getSessionVariable().enableLocalDistinctCount = false;
        assertUses("select dt, count(distinct uv_id) from uv_events group by dt", 0);
    }

    @Test
    void testTableProperty() throws Exception {
        OlapTable table = (OlapTable) Env.getCurrentInternalCatalog().getDbOrDdlException("test")
                .getTableOrDdlException("uv_events");
        Assertions.assertEquals("pv_1_id->pv_id,pv_id->uv_id,order_id->uv_id,c2->c1",
                table.getFunctionalDependencies().toString());
        List<String> ddl = new ArrayList<>();
        Env.getDdlStmt(table, ddl, null, null, false, true, -1L);
        Assertions.assertTrue(ddl.get(0).contains(
                "\"functional_dependencies\" = \"pv_1_id->pv_id,pv_id->uv_id,order_id->uv_id,c2->c1\""), ddl.get(0));
        ExceptionChecker.expectThrowsWithMsg(DdlException.class, "is used in the table property",
                () -> table.checkNotInDeclaredProperties("order_id"));
        table.checkNotInDeclaredProperties("item_id");
        String create = "create table test.bad (a int, b int) distributed by hash(a) buckets 1"
                + " properties('replication_num' = '1', 'functional_dependencies' = '%s')";
        ExceptionChecker.expectThrowsWithMsg(DdlException.class, "Unknown column 'x'",
                () -> createTable(String.format(create, "a->x")));
        ExceptionChecker.expectThrowsWithMsg(DdlException.class, "Invalid functional dependency",
                () -> createTable(String.format(create, "a,b")));
        ExceptionChecker.expectThrowsWithMsg(DdlException.class, "can not depend on itself",
                () -> createTable(String.format(create, "a->A")));
    }
}
