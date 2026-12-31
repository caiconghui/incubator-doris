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

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.DistinctScopeColumns;
import org.apache.doris.common.Pair;
import org.apache.doris.nereids.rules.Rule;
import org.apache.doris.nereids.rules.RuleType;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregateFunction;
import org.apache.doris.nereids.trees.expressions.functions.agg.Count;
import org.apache.doris.nereids.trees.expressions.functions.agg.Sum0;
import org.apache.doris.nereids.trees.expressions.functions.scalar.If;
import org.apache.doris.nereids.trees.expressions.functions.scalar.IsFirstInScope;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.algebra.OlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.qe.ConnectContext;

import com.google.common.collect.ImmutableList;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Replaces count(distinct x) by a sum if the table has the scopes of x, see {@link DistinctScopeColumns}.
 *
 * <p>The scopes of a row are the maximal sets of dimensions on which it equals an earlier row of the same x and day.
 * Let C be the group by columns and the columns that a filter makes constant. If every filter depends only on C, then
 * an earlier row with the same x is in the same group and passes the filters if and only if it equals the row on C.
 * So the row repeats x in its group exactly if one of its scopes contains C:
 * <pre>
 * select dt, city, count(distinct uv_id) from t where os = 'ios' group by dt, city
 * select dt, city, sum0(is_first_in_scope(uv_scopes, 20, {city, os})) from t where os = 'ios' group by dt, city
 * </pre>
 * The sum needs neither the ids nor a hash table for them, and it can be answered by a materialized view that has far
 * fewer rows than the table, see DistinctScopesRollupHandler.
 *
 * <p>A filter such as os in ('ios', 'android') without os in group by is not supported: the earlier row can be one with
 * the other os, which the scopes do not tell. LocalDistinctCount handles such a query.
 */
public class ScopedDistinctCount extends OneRewriteRuleFactory {

    @Override
    public Rule build() {
        return logicalAggregate()
                .when(agg -> agg.distinctFuncNum() > 0)
                .then(agg -> rewrite(agg).orElse(null))
                .toRule(RuleType.SCOPED_DISTINCT_COUNT);
    }

    /** Replace every count(distinct x) of the aggregate, or return empty if this is not possible for one of them. */
    private static Optional<Plan> rewrite(LogicalAggregate<? extends Plan> aggregate) {
        if (aggregate.getSourceRepeat().isPresent()) {
            return Optional.empty();
        }
        Optional<Scopes> scopes = AggregateScanInput.of(aggregate.child())
                .flatMap(input -> Scopes.of(input, aggregate.getGroupByExpressions()));
        if (!scopes.isPresent()) {
            return Optional.empty();
        }
        Plan child = aggregate.child();
        Map<AggregateFunction, Expression> replaced = new HashMap<>();
        for (AggregateFunction function : aggregate.getAggregateFunctions()) {
            if (!function.isDistinct()) {
                continue;
            }
            Optional<Pair<Plan, Expression>> isFirst = function instanceof Count && function.arity() == 1
                    ? scopes.get().isFirst(child, function.child(0)) : Optional.empty();
            if (!isFirst.isPresent()) {
                return Optional.empty();
            }
            child = isFirst.get().first;
            replaced.put(function, new Sum0(isFirst.get().second));
        }
        List<NamedExpression> output = ExpressionUtils.rewriteDownShortCircuit(aggregate.getOutputExpressions(),
                expression -> replaced.getOrDefault(expression, expression));
        return Optional.of(aggregate.withAggOutput(output).withChildren(ImmutableList.of(child)));
    }

    /** The scopes of a table together with the dimensions that a query compares. */
    private static class Scopes {
        private final AggregateScanInput input;
        private final DistinctScopeColumns columns;
        private final long comparedDimensions;

        private Scopes(AggregateScanInput input, DistinctScopeColumns columns, long comparedDimensions) {
            this.input = input;
            this.columns = columns;
            this.comparedDimensions = comparedDimensions;
        }

        /** Empty if rows that are equal on the compared expressions can be in different groups, or be filtered. */
        static Optional<Scopes> of(AggregateScanInput input, List<Expression> groupByExpressions) {
            ConnectContext context = ConnectContext.get();
            if (context == null || !context.getSessionVariable().enableScopedDistinctCount
                    || !readsAllRows(input.getScan())) {
                return Optional.empty();
            }
            DistinctScopeColumns columns = input.getScan().getTable().getDistinctScopeColumns();
            Set<String> compared = AggregateScanInput.newNameSet();
            compared.addAll(input.getConstantColumns());
            for (Expression expression : groupByExpressions) {
                Optional<Column> column = input.getColumn(expression);
                if (!column.isPresent()) {
                    return Optional.empty();
                }
                compared.add(column.get().getName());
            }
            Set<String> fixed = input.getFixedColumns(compared, input.getNotNullColumns());
            if (!fixed.containsAll(columns.getPartitionColumns())) {
                return Optional.empty();
            }
            for (Expression conjunct : input.getConjuncts()) {
                if (conjunct.containsNondeterministic() || !conjunct.getInputSlots().stream().allMatch(
                        slot -> input.getColumn(slot).map(column -> fixed.contains(column.getName())).orElse(false))) {
                    return Optional.empty();
                }
            }
            compared.removeAll(columns.getPartitionColumns());
            long dimensions = 0;
            for (int i = 0; i < columns.getDimensions().size(); i++) {
                if (compared.remove(columns.getDimensions().get(i))) {
                    dimensions |= 1L << i;
                }
            }
            return compared.isEmpty() ? Optional.of(new Scopes(input, columns, dimensions)) : Optional.empty();
        }

        /** Whether only the filters above the scan remove rows. The scopes refer to rows that must not be missing. */
        private static boolean readsAllRows(OlapScan scan) {
            // The scan of the final plan is not checked again. It is one that this rule accepted.
            return scan instanceof LogicalOlapScan
                    && !scan.getTable().getDistinctScopeColumns().isEmpty()
                    && scan.getSelectedIndexId() == scan.getTable().getBaseIndexId()
                    && ((LogicalOlapScan) scan).getManuallySpecifiedTabletIds().isEmpty()
                    && ((LogicalOlapScan) scan).getManuallySpecifiedPartitions().isEmpty()
                    && !((LogicalOlapScan) scan).getTableSample().isPresent();
        }

        /** is_first_in_scope for the argument of a count(distinct), and the plan that also has the scopes. */
        Optional<Pair<Plan, Expression>> isFirst(Plan child, Expression argument) {
            return input.getColumn(argument).flatMap(column -> columns.getScopes(column.getName())).map(scopes -> {
                Pair<Plan, Slot> exposed = AggregateScanInput.exposeColumn(child, scopes);
                return Pair.of(exposed.first, new IsFirstInScope(exposed.second,
                        new IntegerLiteral(columns.getDimensions().size()), new BigIntLiteral(comparedDimensions)));
            });
        }
    }
}
