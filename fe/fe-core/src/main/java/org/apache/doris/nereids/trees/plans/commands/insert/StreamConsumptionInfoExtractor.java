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

import org.apache.doris.catalog.stream.OlapTableStreamUpdate;
import org.apache.doris.catalog.stream.OlapTableStreamWrapper;
import org.apache.doris.catalog.stream.TableStreamUpdateInfo;
import org.apache.doris.common.Pair;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.SubqueryExpr;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapTableStreamScan;

import com.google.common.collect.Maps;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;

/**
 * Extract table stream consumption info from the analyzed plan. The optimized plan is not enough: a
 * statement consumes its streams even if the optimizer proves that some or all scans return nothing.
 */
public class StreamConsumptionInfoExtractor {

    /**
     * Extract table stream consumption info from a plan.
     *
     * @param analyzedPlan the plan to extract table stream consumption info from
     * @return one merged update per consumed stream
     */
    public static List<TableStreamUpdateInfo> extract(@Nullable Plan analyzedPlan) {
        if (analyzedPlan == null) {
            // FastInsertIntoValuesPlanner records no analyzed plan: INSERT INTO ... VALUES reads no table.
            return new ArrayList<>();
        }
        // key -> (dbId, streamId)
        Map<Pair<Long, Long>, OlapTableStreamUpdate> distinctUpdates = Maps.newHashMap();
        collect(analyzedPlan, distinctUpdates);
        List<TableStreamUpdateInfo> infos = new ArrayList<>(distinctUpdates.size());
        distinctUpdates.forEach((key, value) -> infos.add(new TableStreamUpdateInfo(key.first, key.second, value)));
        return infos;
    }

    private static void collect(Plan root, Map<Pair<Long, Long>, OlapTableStreamUpdate> distinctUpdates) {
        root.foreach(node -> {
            Plan plan = (Plan) node;
            if (plan instanceof LogicalOlapTableStreamScan) {
                LogicalOlapTableStreamScan scan = (LogicalOlapTableStreamScan) plan;
                OlapTableStreamWrapper wrapper = (OlapTableStreamWrapper) scan.getTable();
                OlapTableStreamUpdate update = wrapper.getStreamUpdate(scan.getSelectedPartitionIds());
                if (!update.getPartitionUpdates().isEmpty()) {
                    distinctUpdates.computeIfAbsent(Pair.of(wrapper.getStreamDbId(), wrapper.getStreamId()),
                            key -> new OlapTableStreamUpdate()).merge(update);
                }
            }
            for (Expression expression : plan.getExpressions()) {
                expression.<SubqueryExpr>collect(SubqueryExpr.class::isInstance)
                        .forEach(subquery -> collect(subquery.getQueryPlan(), distinctUpdates));
            }
        });
    }
}
