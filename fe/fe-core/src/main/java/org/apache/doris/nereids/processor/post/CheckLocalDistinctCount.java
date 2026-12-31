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

package org.apache.doris.nereids.processor.post;

import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.rules.rewrite.LocalDistinctCount;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.functions.agg.MultiDistinctCount;
import org.apache.doris.nereids.trees.expressions.functions.agg.MultiDistinctCountDistributeKey;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalHashAggregate;
import org.apache.doris.nereids.util.ExpressionUtils;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * {@link LocalDistinctCount} chooses its functions on the logical plan. Later rules may change the input of the
 * aggregate, for example to a scan of a materialized view that is distributed differently. Check the final plan, and
 * go back to multi_distinct_count, which needs no property of the input, where the condition no longer holds.
 */
public class CheckLocalDistinctCount extends PlanPostProcessor {
    @Override
    public Plan processRoot(Plan plan, CascadesContext context) {
        Map<Expression, Expression> replaced = new HashMap<>();
        plan.foreach(node -> {
            if (node instanceof PhysicalHashAggregate
                    && ((PhysicalHashAggregate<?>) node).getAggregateParam().aggMode.consumeAggregateBuffer) {
                return;
            }
            if (node instanceof PhysicalHashAggregate) {
                collectUnsatisfied((PhysicalHashAggregate<? extends Plan>) node, replaced);
            }
        });
        return replaced.isEmpty() ? plan : plan.rewriteUp(node -> {
            if (!(node instanceof PhysicalHashAggregate)) {
                return node;
            }
            PhysicalHashAggregate<? extends Plan> aggregate = (PhysicalHashAggregate<? extends Plan>) node;
            List<NamedExpression> output = ExpressionUtils.replaceNamedExpressions(
                    aggregate.getOutputExpressions(), replaced);
            return output.equals(aggregate.getOutputExpressions()) ? aggregate : aggregate.withAggOutput(output);
        });
    }

    private void collectUnsatisfied(PhysicalHashAggregate<? extends Plan> aggregate,
            Map<Expression, Expression> replaced) {
        for (NamedExpression output : aggregate.getOutputExpressions()) {
            output.foreach(expression -> {
                if (expression instanceof MultiDistinctCountDistributeKey) {
                    MultiDistinctCountDistributeKey function = (MultiDistinctCountDistributeKey) expression;
                    if (!LocalDistinctCount.isSatisfied(function, aggregate.child(),
                            aggregate.getGroupByExpressions())) {
                        replaced.put(function, new MultiDistinctCount(function.child(0)));
                    }
                }
            });
        }
    }
}
