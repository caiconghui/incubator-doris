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

import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.functions.scalar.IsFirstInScope;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.physical.AbstractPhysicalPlan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalFilter;
import org.apache.doris.nereids.trees.plans.physical.PhysicalHashAggregate;
import org.apache.doris.nereids.trees.plans.physical.PhysicalOlapScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalProject;
import org.apache.doris.nereids.util.ExpressionUtils;

import com.google.common.collect.ImmutableList;

import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Let the scan compute is_first_in_scope as a virtual column. The backend then evaluates it once for every word of the
 * dictionary of the scopes, and does not build a string for every row.
 *
 * <p>This is done after the plan is chosen, because a materialized view is matched by the function itself.
 */
public class EvaluateScopesInScan extends PlanPostProcessor {
    @Override
    public Plan visitPhysicalHashAggregate(PhysicalHashAggregate<? extends Plan> aggregate, CascadesContext context) {
        aggregate = (PhysicalHashAggregate<? extends Plan>) super.visit(aggregate, context);
        if (aggregate.getAggregateParam().aggMode.consumeAggregateBuffer) {
            return aggregate;
        }
        Map<Expression, NamedExpression> virtualColumns = new LinkedHashMap<>();
        for (NamedExpression output : aggregate.getOutputExpressions()) {
            output.foreach(expression -> {
                if (expression instanceof IsFirstInScope && ((IsFirstInScope) expression).child(0) instanceof Slot) {
                    virtualColumns.computeIfAbsent((Expression) expression, Alias::new);
                }
            });
        }
        if (virtualColumns.isEmpty()) {
            return aggregate;
        }
        Map<Expression, Expression> slots = new LinkedHashMap<>();
        virtualColumns.forEach((expression, column) -> slots.put(expression, column.toSlot()));
        List<NamedExpression> output = ExpressionUtils.replaceNamedExpressions(
                aggregate.getOutputExpressions(), slots);
        Set<Slot> requiredSlots = new HashSet<>();
        output.forEach(expression -> requiredSlots.addAll(expression.getInputSlots()));
        aggregate.getGroupByExpressions().forEach(expression -> requiredSlots.addAll(expression.getInputSlots()));

        Optional<Plan> child = addVirtualColumns(aggregate.child(), virtualColumns, requiredSlots);
        if (!child.isPresent()) {
            return aggregate;
        }
        Plan input = child.get();
        if (!(input instanceof PhysicalProject)) {
            // The scan must not output the scopes.
            List<NamedExpression> projects = input.getOutput().stream()
                    .filter(requiredSlots::contains).collect(ImmutableList.toImmutableList());
            input = new PhysicalProject<>(projects, null, input)
                    .copyStatsAndGroupIdFrom((AbstractPhysicalPlan) aggregate.child());
        }
        return ((AbstractPhysicalPlan) aggregate.withAggOutput(output).withChildren(ImmutableList.of(input)))
                .copyStatsAndGroupIdFrom(aggregate);
    }

    /** Empty if the plan is something else than a project and a filter above a scan that can have virtual columns. */
    private Optional<Plan> addVirtualColumns(Plan plan, Map<Expression, NamedExpression> virtualColumns,
            Set<Slot> requiredSlots) {
        if (plan instanceof PhysicalProject && !(plan.child(0) instanceof PhysicalProject)) {
            PhysicalProject<? extends Plan> project = (PhysicalProject<? extends Plan>) plan;
            if (!project.getMultiLayerProjects().isEmpty()) {
                return Optional.empty();
            }
            ImmutableList.Builder<NamedExpression> projects = ImmutableList.builder();
            project.getProjects().stream().filter(expression -> requiredSlots.contains(expression.toSlot()))
                    .forEach(projects::add);
            virtualColumns.values().forEach(column -> projects.add(column.toSlot()));
            return addVirtualColumns(project.child(), virtualColumns, requiredSlots)
                    .map(child -> project.withProjectionsAndChild(projects.build(), child).resetLogicalProperties()
                            .copyStatsAndGroupIdFrom(project));
        }
        if (plan instanceof PhysicalFilter) {
            PhysicalFilter<? extends Plan> filter = (PhysicalFilter<? extends Plan>) plan;
            return filter.child() instanceof PhysicalOlapScan
                    ? addVirtualColumns(filter.child(), virtualColumns, requiredSlots)
                            .map(child -> filter.withChildren(ImmutableList.of(child)).resetLogicalProperties()
                                    .copyStatsAndGroupIdFrom(filter))
                    : Optional.empty();
        }
        // not a subclass, such as the scan of a lazy materialization
        if (plan.getClass() != PhysicalOlapScan.class) {
            return Optional.empty();
        }
        PhysicalOlapScan scan = (PhysicalOlapScan) plan;
        OlapTable table = scan.getTable();
        boolean rowsAreNotMerged = table.getKeysType() == KeysType.DUP_KEYS
                || table.getTableProperty().getEnableUniqueKeyMergeOnWrite();
        if (!rowsAreNotMerged || !virtualColumns.keySet().stream()
                .allMatch(expression -> scan.getOutputSet().contains((Slot) expression.child(0)))) {
            return Optional.empty();
        }
        return Optional.of(scan.appendVirtualColumns(ImmutableList.copyOf(virtualColumns.values())));
    }
}
