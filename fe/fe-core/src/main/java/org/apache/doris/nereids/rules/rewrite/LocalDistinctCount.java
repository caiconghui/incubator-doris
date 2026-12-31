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
import org.apache.doris.catalog.DistributionInfo;
import org.apache.doris.catalog.HashDistributionInfo;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.common.Pair;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregateFunction;
import org.apache.doris.nereids.trees.expressions.functions.agg.Count;
import org.apache.doris.nereids.trees.expressions.functions.agg.MultiDistinctCountClustered;
import org.apache.doris.nereids.trees.expressions.functions.agg.MultiDistinctCountDistributeKey;
import org.apache.doris.nereids.trees.expressions.functions.agg.MultiDistinctCountSegmented;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.algebra.OlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;

import com.google.common.collect.ImmutableList;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Decides whether an aggregate directly above an olap scan can finish count(distinct x) in its local phase, so that
 * only counts are sent to the global phase.
 *
 * <p>Let F be the columns whose value is fixed once the group and x are fixed: the group by columns, x, the columns
 * that a filter makes constant, and everything that depends on them by the table property "functional_dependencies".
 *
 * <ul>
 * <li>If F contains the partition columns and the distribution columns, then all rows of a group with the same x are
 * in one tablet, and a tablet is read by one instance. The local counts can be added.
 * <li>If x is also the n-th sort key column and F contains the n - 1 columns before it, then the rows of a group with
 * the same x are next to each other when the tablet is read in key order. Remembering the last x is enough to count.
 * <li>Otherwise, if F contains the first n sort key columns, then the rows of a group with the same x are all between
 * two changes of the n-th key column, the segment. Remembering the values of x of the current segment is enough.
 * </ul>
 *
 * <p>Example, the table is partitioned by dt, distributed by uv_id and sorted by (uv_id, pv_id), and pv_id->uv_id,
 * order_id->uv_id:
 * <pre>
 * select dt, city, count(distinct uv_id), count(distinct pv_id), count(distinct order_id) from t group by dt, city
 * </pre>
 * uv_id and pv_id are ordered. order_id is not, but all rows of an order are in the segment of its user.
 *
 * <p>Tables without the property keep their plans.
 */
public class LocalDistinctCount {
    private final OlapTable table;
    private final AggregateScanInput input;
    private final Set<String> groupFixedColumns = AggregateScanInput.newNameSet();
    private final boolean singlePartition;

    private LocalDistinctCount(AggregateScanInput input, List<Expression> groupByExpressions) {
        this.input = input;
        this.table = input.getScan().getTable();
        this.singlePartition = input.getScan().getSelectedPartitionIds().size() <= 1;
        groupFixedColumns.addAll(input.getConstantColumns());
        for (Expression expression : groupByExpressions) {
            input.getColumn(expression).ifPresent(column -> groupFixedColumns.add(column.getName()));
        }
    }

    /** Replace every count(distinct x) of the aggregate, or return empty if one of them can not be done locally. */
    public static Optional<LogicalAggregate<? extends Plan>> rewrite(LogicalAggregate<? extends Plan> aggregate) {
        if (aggregate.distinctFuncNum() == 0 || aggregate.getSourceRepeat().isPresent() || aggregate.hasSkewHint()) {
            return Optional.empty();
        }
        ConnectContext context = ConnectContext.get();
        // The function supports two phases only.
        if (context == null || context.getSessionVariable().aggPhase == 1) {
            return Optional.empty();
        }
        Optional<LocalDistinctCount> input = analyze(aggregate.child(), aggregate.getGroupByExpressions());
        if (!input.isPresent()) {
            return Optional.empty();
        }
        Plan child = aggregate.child();
        Map<AggregateFunction, MultiDistinctCountDistributeKey> replaced = new HashMap<>();
        for (AggregateFunction function : aggregate.getAggregateFunctions()) {
            if (!function.isDistinct()) {
                continue;
            }
            if (!(function instanceof Count) || function.arity() != 1 || !input.get().isDisjoint(function.child(0))) {
                return Optional.empty();
            }
            Expression argument = function.child(0);
            Optional<Column> segment = input.get().getSegment(argument);
            if (input.get().getClusteredKeyIndex(argument).isPresent()) {
                replaced.put(function, new MultiDistinctCountClustered(argument));
                continue;
            }
            if (segment.isPresent()) {
                Pair<Plan, Slot> exposed = AggregateScanInput.exposeColumn(child, segment.get().getName());
                child = exposed.first;
                replaced.put(function, new MultiDistinctCountSegmented(argument, exposed.second));
            } else {
                replaced.put(function, new MultiDistinctCountDistributeKey(argument));
            }
        }
        List<NamedExpression> output = ExpressionUtils.rewriteDownShortCircuit(aggregate.getOutputExpressions(),
                expression -> replaced.containsKey(expression) ? replaced.get(expression) : expression);
        return Optional.of(aggregate.withAggOutput(output).withChildren(ImmutableList.of(child)));
    }

    /** Whether the function still gives the correct result above this input. */
    public static boolean isSatisfied(MultiDistinctCountDistributeKey function, Plan input,
            List<Expression> groupByExpressions) {
        Optional<LocalDistinctCount> analyzed = analyze(input, groupByExpressions);
        if (!analyzed.isPresent()) {
            return false;
        }
        return analyzed.get().isDisjoint(function.child(0))
                && (!needsOrder(function) || analyzed.get().getOrderedKeyIndex(function).isPresent());
    }

    private static boolean needsOrder(Object expression) {
        return expression instanceof MultiDistinctCountClustered || expression instanceof MultiDistinctCountSegmented;
    }

    /** The index of the last sort key column that must be in order for the function. */
    private Optional<Integer> getOrderedKeyIndex(MultiDistinctCountDistributeKey function) {
        if (function instanceof MultiDistinctCountClustered) {
            return getClusteredKeyIndex(function.child(0));
        }
        Optional<Column> segment = getColumn(((MultiDistinctCountSegmented) function).getSegment());
        return getSegment(function.child(0)).filter(column -> segment.map(column::equals).orElse(false))
                .map(table.getBaseSchemaKeyColumns()::indexOf);
    }

    /** The number of leading sort key columns that the scan must keep in order for these functions, 0 for none. */
    public static int getOrderedKeyPrefix(Iterable<? extends Expression> aggregateOutputs, Plan input,
            List<Expression> groupByExpressions) {
        int prefix = 0;
        for (Expression output : aggregateOutputs) {
            for (MultiDistinctCountDistributeKey function
                    : output.<MultiDistinctCountDistributeKey>collectToList(LocalDistinctCount::needsOrder)) {
                int keyIndex = analyze(input, groupByExpressions)
                        .flatMap(analyzed -> analyzed.getOrderedKeyIndex(function))
                        .orElseThrow(() -> new IllegalStateException("The input of " + function + " is not ordered"));
                prefix = Math.max(prefix, keyIndex + 1);
            }
        }
        return prefix;
    }

    /** Both logical and physical plans are accepted: the rule uses the first, the check of the final plan the other. */
    private static Optional<LocalDistinctCount> analyze(Plan aggregateInput, List<Expression> groupByExpressions) {
        ConnectContext context = ConnectContext.get();
        if (context == null || !isEnabled(context.getSessionVariable())) {
            return Optional.empty();
        }
        return AggregateScanInput.of(aggregateInput)
                .filter(input -> isSupported(input.getScan()))
                .map(input -> new LocalDistinctCount(input, groupByExpressions));
    }

    private static boolean isEnabled(SessionVariable sessionVariable) {
        return sessionVariable.enableLocalDistinctCount
                // Spilling writes a part of the groups and starts them again, which would count a value twice.
                && !sessionVariable.enableSpill
                // The storage layer ignores the requested order.
                && !sessionVariable.skipStorageEngineMerge();
    }

    private static boolean isSupported(OlapScan scan) {
        OlapTable table = scan.getTable();
        // A tablet is read by one thread, which is slower for a table with few tablets. So only the tables whose
        // owner declared dependencies are changed.
        return !table.getFunctionalDependencies().isEmpty()
                && table.getKeysType() == KeysType.DUP_KEYS
                && scan.getSelectedIndexId() == table.getBaseIndexId()
                && table.getDefaultDistributionInfo().getType() == DistributionInfo.DistributionInfoType.HASH;
    }

    private Optional<Column> getColumn(Expression argument) {
        return input.getColumn(argument);
    }

    private Set<String> getFixedColumns(Column argument) {
        List<String> columns = new ArrayList<>(groupFixedColumns);
        columns.add(argument.getName());
        // count(distinct x) skips the rows where x is null
        Set<String> notNullColumns = AggregateScanInput.newNameSet();
        notNullColumns.addAll(input.getNotNullColumns());
        notNullColumns.add(argument.getName());
        return input.getFixedColumns(columns, notNullColumns);
    }

    private boolean isDisjoint(Expression argument) {
        return getColumn(argument).map(column -> isDisjoint(getFixedColumns(column))).orElse(false);
    }

    private boolean isDisjoint(Set<String> fixedColumns) {
        List<Column> required = new ArrayList<>(
                ((HashDistributionInfo) table.getDefaultDistributionInfo()).getDistributionColumns());
        if (!singlePartition) {
            required.addAll(table.getPartitionInfo().getPartitionColumns());
        }
        return required.stream().allMatch(column -> fixedColumns.contains(column.getName()));
    }

    private Optional<Integer> getClusteredKeyIndex(Expression argument) {
        return getColumn(argument).flatMap(column -> {
            int keyIndex = table.getBaseSchemaKeyColumns().indexOf(column);
            return keyIndex >= 0 && getFixedKeyPrefix(column) >= keyIndex ? Optional.of(keyIndex) : Optional.empty();
        });
    }

    /** The last column of the longest usable key prefix. The function skips nulls in all its arguments. */
    private Optional<Column> getSegment(Expression argument) {
        // A segment that is the same in the whole group would be useless.
        Set<String> fixedByGroup = input.getFixedColumns(groupFixedColumns, input.getNotNullColumns());
        return getColumn(argument).flatMap(column -> {
            for (int i = getFixedKeyPrefix(column) - 1; i >= 0; i--) {
                Column key = table.getBaseSchemaKeyColumns().get(i);
                if (!key.isAllowNull() && !fixedByGroup.contains(key.getName())) {
                    return Optional.of(key);
                }
            }
            return Optional.empty();
        });
    }

    /** The number of leading sort key columns whose value is fixed once the group and the argument are fixed. */
    private int getFixedKeyPrefix(Column argument) {
        Set<String> fixedColumns = getFixedColumns(argument);
        List<Column> keys = table.getBaseSchemaKeyColumns();
        int prefix = 0;
        while (prefix < keys.size() && fixedColumns.contains(keys.get(prefix).getName())) {
            prefix++;
        }
        return prefix;
    }
}
