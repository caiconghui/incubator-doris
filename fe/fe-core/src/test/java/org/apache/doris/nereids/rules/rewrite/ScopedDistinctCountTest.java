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
import org.apache.doris.common.Pair;
import org.apache.doris.nereids.rules.exploration.mv.rollup.DistinctScopesRollupHandler;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.agg.Count;
import org.apache.doris.nereids.trees.expressions.functions.agg.Sum0;
import org.apache.doris.nereids.trees.expressions.functions.scalar.IsFirstInScope;
import org.apache.doris.nereids.trees.expressions.functions.scalar.NarrowScopes;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.planner.PlanFragment;
import org.apache.doris.thrift.TExplainLevel;
import org.apache.doris.thrift.TUniqueId;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public class ScopedDistinctCountTest extends TestWithFeService {
    private static final String COLUMNS = "(dt date not null, type varchar(16) not null, c1 varchar(16) not null,"
            + " c2 varchar(16) not null, os varchar(16), uv_id bigint not null, pv_id bigint not null,"
            + " order_id bigint, uv_scopes varchar(1000) not null, pv_scopes varchar(1000) not null,"
            + " nullable_scopes varchar(1000), amount int)\n"
            + "duplicate key(dt, type)\n"
            + "partition by range(dt) (partition p1 values less than ('2026-01-02'),"
            + " partition p2 values less than ('2026-01-03'))\n"
            + "distributed by hash(uv_id) buckets 4\n"
            + "properties('replication_num' = '1', 'functional_dependencies' = 'c2->c1', 'distinct_scopes' = '";
    private static final String SCOPES = "uv_id->uv_scopes, PV_ID->pv_scopes; partition by dt;"
            + " dimensions type, c1, c2, OS";

    @Override
    protected void runBeforeAll() throws Exception {
        createDatabase("test");
        connectContext.setDatabase("test");
        createTable("create table test.events " + COLUMNS + SCOPES + "')");
        createTable("create table test.merged (k int, s varchar(1000) not null, v int sum) aggregate key(k, s)"
                + " distributed by hash(k) buckets 1 properties('replication_num' = '1')");
        connectContext.getSessionVariable().setDisableNereidsRules("PRUNE_EMPTY_PARTITION");
    }

    @BeforeEach
    void resetSession() {
        connectContext.setQueryId(new TUniqueId(1, 1));
        connectContext.getSessionVariable().enableScopedDistinctCount = true;
    }

    private String explain(String sql) {
        return PlanChecker.from(connectContext).plan(sql).getFragments().stream()
                .map((PlanFragment fragment) -> fragment.getExplainString(TExplainLevel.VERBOSE))
                .collect(Collectors.joining("\n"));
    }

    private void assertRewritten(String sql, String... functions) {
        String explain = explain(sql);
        for (String function : functions) {
            Assertions.assertTrue(explain.contains(function), function + "\n" + sql + "\n" + explain);
        }
    }

    private void assertNotRewritten(String sql) {
        String explain = explain(sql);
        Assertions.assertFalse(explain.contains("is_first_in_scope"), sql + "\n" + explain);
    }

    @Test
    void testGroupByAndConstantFilters() {
        assertRewritten("select dt, c1, count(distinct uv_id), count(distinct pv_id), sum(amount) from events"
                        + " where type = 'app' group by dt, c1",
                "is_first_in_scope(uv_scopes", ", 4, 3)", "is_first_in_scope(pv_scopes");
        assertRewritten("select dt, count(distinct uv_id) from events group by dt", ", 4, 0)");
        assertRewritten("select os, count(distinct uv_id) from events where dt = '2026-01-01' group by os", ", 4, 8)");
        assertRewritten("select count(distinct uv_id) from events where dt = '2026-01-01' and os = 'ios'", ", 4, 8)");
        // a filter may do anything with the columns that are fixed in a group, also by a functional dependency
        assertRewritten("select dt, c2, count(distinct uv_id) from events where dt > '2026-01-01' and c2 in ('a', 'b')"
                + " and concat(c1, c2) != 'x' group by dt, c2", "is_first_in_scope");
        assertRewritten("select d, count(distinct u) from (select dt d, uv_id u, os o from events) t where o = 'ios'"
                + " group by d", ", 4, 8)");
    }

    @Test
    void testEarlierRowCanBeOutsideTheFilter() {
        assertNotRewritten("select dt, count(distinct uv_id) from events where amount = 3 group by dt");
        assertNotRewritten("select dt, count(distinct uv_id) from events where os in ('ios', 'android') group by dt");
        assertNotRewritten("select dt, c2, count(distinct uv_id) from events where os != 'ios' group by dt, c2");
        assertNotRewritten("select dt, count(distinct uv_id) from events where random() > 0.5 group by dt");
        assertNotRewritten("select dt, count(distinct uv_id) from events tablesample(10 percent) group by dt");
    }

    @Test
    void testEvaluatedInScan() {
        // the aggregate gets the result as a column of the scan
        String result = "is_first_in_scope(uv_scopes, 4, 2)[#";
        assertRewritten("select dt, c1, count(distinct uv_id), sum(amount) from events group by dt, c1", result);
        assertRewritten("select dt, c1, count(distinct uv_id) from events where type = 'a' group by dt, c1",
                "is_first_in_scope(uv_scopes, 4, 3)[#");
        assertRewritten("select dt d, x, count(distinct u) from (select dt, c1 x, uv_id u from events) t group by dt, x",
                result);
        // the scan of an aggregate key table has to merge the rows first
        Assertions.assertFalse(explain("select k, sum(is_first_in_scope(s, 4, 3)) from merged group by k")
                .contains("is_first_in_scope(s, 4, 3)[#"));
        // the argument is not a column of the scan
        Assertions.assertFalse(explain("select dt, sum(is_first_in_scope(concat(uv_scopes, ''), 4, 3)) from events"
                + " group by dt").contains(", 4, 3)[#"));
    }

    @Test
    void testGroupsThatScopesDoNotDescribe() {
        // the scopes know nothing about other days
        assertNotRewritten("select c1, count(distinct uv_id) from events group by c1");
        assertNotRewritten("select date_trunc(dt, 'month'), count(distinct uv_id) from events group by 1");
        assertNotRewritten("select dt, amount, count(distinct uv_id) from events group by dt, amount");
        assertNotRewritten("select dt, upper(os), count(distinct uv_id) from events group by dt, upper(os)");
        assertNotRewritten("select dt, os, count(distinct uv_id) from events group by rollup(dt, os)");
        assertNotRewritten("select dt, count(distinct uv_id), count(distinct order_id) from events group by dt");
        assertNotRewritten("select dt, count(distinct uv_id, pv_id) from events group by dt");
        assertNotRewritten("select e.dt, count(distinct e.uv_id) from events e join events o on e.pv_id = o.pv_id"
                + " group by e.dt");
    }

    @Test
    void testSwitch() {
        connectContext.getSessionVariable().enableScopedDistinctCount = false;
        assertNotRewritten("select dt, count(distinct uv_id) from events group by dt");
    }

    @Test
    void testProperty() throws Exception {
        OlapTable table = (OlapTable) Env.getCurrentInternalCatalog().getDbOrDdlException("test")
                .getTableOrDdlException("events");
        String normalized = "uv_id->uv_scopes, pv_id->pv_scopes; partition by dt; dimensions type, c1, c2, os";
        Assertions.assertEquals(normalized, table.getDistinctScopeColumns().toString());
        List<String> ddl = new ArrayList<>();
        Env.getDdlStmt(table, ddl, null, null, false, true, -1L);
        Assertions.assertTrue(ddl.get(0).contains("\"distinct_scopes\" = \"" + normalized + "\""));

        String[][] invalid = {
                {"uv_id->uv_scopes", "Invalid distinct scopes"},
                {"uv_id->uv_scopes; partition by dt; dims os", "Invalid distinct scopes"},
                {"uv_id; partition by dt; dimensions os", "Invalid distinct scopes"},
                {"uv_id->no_such; partition by dt; dimensions os", "Unknown column 'no_such'"},
                {"uv_id->uv_scopes; partition by dt; dimensions os, OS", "Duplicate dimension"},
                {"uv_id->nullable_scopes; partition by dt; dimensions os", "must be NOT NULL"},
                {"order_id->uv_scopes; partition by dt; dimensions os", "must be NOT NULL"},
                {"uv_id->pv_id; partition by dt; dimensions os", "must be a string"},
        };
        for (String[] property : invalid) {
            ExceptionChecker.expectThrowsWithMsg(DdlException.class, property[1],
                    () -> createTable("create table test.bad " + COLUMNS + property[0] + "')"));
        }
        ExceptionChecker.expectThrowsWithMsg(Exception.class, "is used in the table property distinct_scopes",
                () -> alterTableSync("alter table test.events rename column uv_scopes u"));
        ExceptionChecker.expectThrowsWithMsg(Exception.class, "is used in the table property distinct_scopes",
                () -> alterTableSync("alter table test.events drop column pv_scopes"));

        createTable("create table test.changed " + COLUMNS + SCOPES + "')");
        assertRewritten("select dt, count(distinct uv_id) from changed group by dt", "is_first_in_scope");
        alterTableSync("alter table test.changed set ('distinct_scopes' = '')");
        assertNotRewritten("select dt, count(distinct uv_id) from changed group by dt");
        alterTableSync("alter table test.changed set ('distinct_scopes' = '" + SCOPES + "')");
        assertRewritten("select dt, count(distinct uv_id) from changed group by dt", "is_first_in_scope");
    }

    @Test
    void testRollup() {
        SlotReference scopes = new SlotReference("scopes", VarcharType.SYSTEM_DEFAULT, false);
        SlotReference viewScopes = new SlotReference("s", VarcharType.SYSTEM_DEFAULT, false);
        SlotReference viewCount = new SlotReference("c", BigIntType.INSTANCE, false);
        Sum0 query = new Sum0(new IsFirstInScope(scopes, new IntegerLiteral(20), new BigIntLiteral(5)));

        Assertions.assertEquals("sum0(if((is_first_in_scope(s, 20, 5) = 1), c, 0))",
                rollup(query, narrow(scopes, 20, 7), viewScopes, viewCount));
        Assertions.assertEquals("sum0(if((is_first_in_scope(s, 20, 5) = 1), c, 0))",
                rollup(query, scopes, viewScopes, viewCount));
        // the view does not have dimension 2
        Assertions.assertNull(rollup(query, narrow(scopes, 20, 3), viewScopes, viewCount));
        Assertions.assertNull(rollup(query, narrow(scopes, 21, 7), viewScopes, viewCount));
        Assertions.assertNull(rollup(query, narrow(viewScopes, 20, 7), viewScopes, viewCount));
        Assertions.assertNull(rollup(query, narrow(scopes, 20, 7), viewScopes, null));
    }

    private Expression narrow(Expression scopes, int dimensions, long columns) {
        return new NarrowScopes(scopes, new IntegerLiteral(dimensions), new BigIntLiteral(columns));
    }

    private String rollup(Sum0 query, Expression view, Expression viewSlot, Expression viewCount) {
        Map<Expression, Expression> mapping = viewCount == null ? ImmutableMap.of(view, viewSlot)
                : ImmutableMap.of(view, viewSlot, new Count(), viewCount);
        Pair<Expression, Expression> pair = Pair.of(view, viewSlot);
        if (!DistinctScopesRollupHandler.INSTANCE.canRollup(query, query, pair, mapping)) {
            return null;
        }
        Expression result = DistinctScopesRollupHandler.INSTANCE.doRollup(query, query, pair, mapping);
        return result == null ? null : result.toSql();
    }
}
