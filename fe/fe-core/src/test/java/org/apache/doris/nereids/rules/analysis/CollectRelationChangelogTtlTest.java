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

package org.apache.doris.nereids.rules.analysis;

import org.apache.doris.common.Config;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;


class CollectRelationChangelogTtlTest extends TestWithFeService {
    private boolean originalEnableFeatureChangelog;
    private boolean originalEnableTableStream;

    @Override
    protected void runBeforeAll() throws Exception {
        originalEnableFeatureChangelog = Config.enable_feature_changelog;
        originalEnableTableStream = Config.enable_table_stream;
        Config.enable_feature_changelog = true;
        Config.enable_table_stream = true;
        createDatabase("collect_row_ttl");
        connectContext.setDatabase("collect_row_ttl");
        createTable("create table changelog_base (k int) distributed by hash(k) buckets 1 "
                + "properties('replication_num'='1', 'changelog.enable'='true')");
        createTable("create table plain_base (k int) distributed by hash(k) buckets 1 "
                + "properties('replication_num'='1')");
        createTable("create stream changelog_stream on table changelog_base");
    }

    @Override
    protected void runAfterAll() {
        Config.enable_feature_changelog = originalEnableFeatureChangelog;
        Config.enable_table_stream = originalEnableTableStream;
    }

    @Test
    void testCollectorUsesPlannerStatementForDirectChangelogAndStreams() {
        Assertions.assertTrue(collect("select * from changelog_base@incr('incrementType'='DETAIL')")
                .isChangelogReferenceTsoRequired());
        Assertions.assertTrue(collect("select * from changelog_stream")
                .isChangelogReferenceTsoRequired());
        Assertions.assertFalse(collect("select * from changelog_base")
                .isChangelogReferenceTsoRequired());
    }

    private StatementContext collect(String sql) {
        LogicalPlan plan = new NereidsParser().parseSingle(sql);
        StatementContext plannerStatement = new StatementContext(connectContext, new OriginStatement(sql, 0));
        StatementContext previousStatement = connectContext.getStatementContext();
        StatementContext connectionStatement = new StatementContext(connectContext, new OriginStatement(sql, 0));
        // The string StmtExecutor entry point can retain a different statement from the parser's context.
        connectContext.setStatementContext(connectionStatement);
        try {
            CascadesContext context = CascadesContext.initContext(plannerStatement, plan, PhysicalProperties.ANY);
            context.newTableCollector(true).collect();
            Assertions.assertFalse(plannerStatement.getOneLevelTables().isEmpty());
            Assertions.assertEquals(plannerStatement.isChangelogReferenceTsoRequired(),
                    plannerStatement.getSqlCacheContext().orElseThrow().hasUnsupportedTables());
            Assertions.assertFalse(connectionStatement.isChangelogReferenceTsoRequired());
            Assertions.assertTrue(connectionStatement.getOneLevelTables().isEmpty());
            return plannerStatement;
        } finally {
            connectContext.setStatementContext(previousStatement);
        }
    }
}
