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
import org.apache.doris.catalog.FunctionalDependencies;
import org.apache.doris.common.Pair;
import org.apache.doris.nereids.properties.DataTrait;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.algebra.Filter;
import org.apache.doris.nereids.trees.plans.algebra.OlapScan;
import org.apache.doris.nereids.trees.plans.algebra.Project;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;

import com.google.common.collect.ImmutableList;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;

/**
 * The input of an aggregate that consists of projects and filters above an olap scan, in terms of the columns of the
 * table. Both logical and physical plans are accepted.
 */
class AggregateScanInput {
    private final OlapScan scan;
    private final List<Expression> conjuncts;
    /** slots that are plain columns of the table */
    private final Map<ExprId, Column> slotToColumn;
    private final Set<String> constantColumns;
    private final Set<String> notNullColumns;

    private AggregateScanInput(OlapScan scan, List<Expression> conjuncts, Map<ExprId, Column> slotToColumn,
            Set<String> constantColumns) {
        this.scan = scan;
        this.conjuncts = conjuncts;
        this.slotToColumn = slotToColumn;
        this.constantColumns = constantColumns;
        this.notNullColumns = newNameSet();
        for (Column column : scan.getTable().getBaseSchema()) {
            if (!column.isAllowNull()) {
                notNullColumns.add(column.getName());
            }
        }
        notNullColumns.addAll(constantColumns);
    }

    static Set<String> newNameSet() {
        return new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
    }

    static Optional<AggregateScanInput> of(Plan aggregateInput) {
        List<Plan> path = new ArrayList<>();
        Plan current = aggregateInput;
        while (current instanceof Project || current instanceof Filter) {
            path.add(current);
            current = current.child(0);
        }
        if (!(current instanceof OlapScan)) {
            return Optional.empty();
        }
        path.add(current);

        Map<ExprId, Column> slotToColumn = new HashMap<>();
        for (Slot slot : current.getOutput()) {
            getOriginalColumn(slot).ifPresent(column -> slotToColumn.put(slot.getExprId(), column));
        }
        List<Expression> conjuncts = new ArrayList<>();
        Set<String> constantColumns = newNameSet();
        for (int i = path.size() - 1; i >= 0; i--) {
            Plan plan = path.get(i);
            if (plan instanceof Filter) {
                conjuncts.addAll(((Filter) plan).getConjuncts());
            }
            if (plan instanceof Project) {
                for (NamedExpression project : ((Project) plan).getProjects()) {
                    if (project instanceof Alias && project.child(0) instanceof Slot) {
                        Column column = slotToColumn.get(((Slot) project.child(0)).getExprId());
                        if (column != null) {
                            slotToColumn.put(project.getExprId(), column);
                        }
                    }
                }
            }
            DataTrait trait = plan.getLogicalProperties().getTrait();
            for (Slot slot : plan.getOutput()) {
                if (slotToColumn.containsKey(slot.getExprId()) && trait.isUniformAndNotNull(slot)) {
                    constantColumns.add(slotToColumn.get(slot.getExprId()).getName());
                }
            }
        }
        return Optional.of(new AggregateScanInput((OlapScan) current, conjuncts, slotToColumn, constantColumns));
    }

    OlapScan getScan() {
        return scan;
    }

    /** The conjuncts of all filters. */
    List<Expression> getConjuncts() {
        return conjuncts;
    }

    /** Columns that have the same value in all rows. */
    Set<String> getConstantColumns() {
        return constantColumns;
    }

    Set<String> getNotNullColumns() {
        return notNullColumns;
    }

    /** The column of the table, if the expression is nothing else. */
    Optional<Column> getColumn(Expression expression) {
        return expression instanceof Slot
                ? Optional.ofNullable(slotToColumn.get(((Slot) expression).getExprId()))
                : Optional.empty();
    }

    /** The columns whose value is fixed once the values of the given columns are fixed. */
    Set<String> getFixedColumns(Collection<String> columns, Set<String> notNullColumns) {
        FunctionalDependencies dependencies = scan.getTable().getFunctionalDependencies();
        return dependencies.closure(columns, notNullColumns::contains);
    }

    private static Optional<Column> getOriginalColumn(Slot slot) {
        return slot instanceof SlotReference && !((SlotReference) slot).hasSubColPath()
                ? ((SlotReference) slot).getOriginalColumn() : Optional.empty();
    }

    /** Make a column of the scan an output of the plan. */
    static Pair<Plan, Slot> exposeColumn(Plan plan, String columnName) {
        if (plan instanceof OlapScan) {
            for (Slot slot : plan.getOutput()) {
                if (getOriginalColumn(slot).map(column -> column.getName().equalsIgnoreCase(columnName))
                        .orElse(false)) {
                    return Pair.of(plan, slot);
                }
            }
            throw new IllegalStateException("Column " + columnName + " is not an output of " + plan);
        }
        Pair<Plan, Slot> exposed = exposeColumn(plan.child(0), columnName);
        Plan newPlan = plan;
        if (plan instanceof LogicalProject && !plan.getOutputSet().contains(exposed.second)) {
            newPlan = ((LogicalProject<?>) plan).withProjects(ImmutableList.<NamedExpression>builder()
                    .addAll(((LogicalProject<?>) plan).getProjects()).add(exposed.second).build());
        }
        return Pair.of(newPlan.withChildren(ImmutableList.of(exposed.first)), exposed.second);
    }
}
