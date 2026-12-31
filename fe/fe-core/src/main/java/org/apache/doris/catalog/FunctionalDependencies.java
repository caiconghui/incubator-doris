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

package org.apache.doris.catalog;

import org.apache.doris.common.AnalysisException;

import com.google.common.base.Splitter;
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Maps;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Predicate;
import java.util.stream.Collectors;

/**
 * Functional dependencies between the columns of a table, declared by the user in the table property
 * "functional_dependencies", such as "pv_id->uv_id,city->province".
 *
 * <p>"a->b" promises that all rows with the same non-null value of a have the same value of b. Doris does not check
 * the promise when data is loaded. The optimizer relies on it, so a wrong promise gives wrong query results.
 */
public class FunctionalDependencies {
    public static final FunctionalDependencies EMPTY = new FunctionalDependencies(ImmutableList.of());

    private static final String ARROW = "->";

    private final List<Dependency> dependencies;

    private FunctionalDependencies(List<Dependency> dependencies) {
        this.dependencies = ImmutableList.copyOf(dependencies);
    }

    /** One dependency: determinant -> dependent. */
    public static class Dependency {
        public final String determinant;
        public final String dependent;

        private Dependency(String determinant, String dependent) {
            this.determinant = determinant;
            this.dependent = dependent;
        }

        @Override
        public String toString() {
            return determinant + ARROW + dependent;
        }
    }

    /** Parse the property value. An empty value means that there are no dependencies. */
    public static FunctionalDependencies parse(String value) throws AnalysisException {
        if (Strings.isNullOrEmpty(value) || value.trim().isEmpty()) {
            return EMPTY;
        }
        ImmutableList.Builder<Dependency> dependencies = ImmutableList.builder();
        for (String item : Splitter.on(',').trimResults().split(value)) {
            List<String> columns = Splitter.on(ARROW).trimResults().splitToList(item);
            if (columns.size() != 2 || columns.get(0).isEmpty() || columns.get(1).isEmpty()) {
                throw new AnalysisException("Invalid functional dependency '" + item
                        + "', expect 'column->column' items separated by commas");
            }
            if (columns.get(0).equalsIgnoreCase(columns.get(1))) {
                throw new AnalysisException("Invalid functional dependency '" + item
                        + "', a column can not depend on itself");
            }
            dependencies.add(new Dependency(columns.get(0), columns.get(1)));
        }
        return new FunctionalDependencies(dependencies.build());
    }

    /** Check that every column exists, and use the name from the schema for it. */
    public FunctionalDependencies resolve(Collection<Column> schema) throws AnalysisException {
        Map<String, Column> nameToColumn = Maps.newTreeMap(String.CASE_INSENSITIVE_ORDER);
        schema.forEach(column -> nameToColumn.put(column.getName(), column));
        ImmutableList.Builder<Dependency> resolved = ImmutableList.builder();
        for (Dependency dependency : dependencies) {
            for (String name : ImmutableList.of(dependency.determinant, dependency.dependent)) {
                if (!nameToColumn.containsKey(name)) {
                    throw new AnalysisException("Unknown column '" + name + "' in functional dependency '"
                            + dependency + "'");
                }
            }
            resolved.add(new Dependency(nameToColumn.get(dependency.determinant).getName(),
                    nameToColumn.get(dependency.dependent).getName()));
        }
        return new FunctionalDependencies(resolved.build());
    }

    public List<Dependency> getDependencies() {
        return dependencies;
    }

    public boolean isEmpty() {
        return dependencies.isEmpty();
    }

    public boolean contains(String columnName) {
        return dependencies.stream().anyMatch(dependency -> dependency.determinant.equalsIgnoreCase(columnName)
                || dependency.dependent.equalsIgnoreCase(columnName));
    }

    /**
     * All columns whose value is fixed once the values of the given columns are fixed.
     *
     * @param columns columns with a fixed value
     * @param isNotNull whether a column has no null in the rows to consider; a null determines nothing
     */
    public Set<String> closure(Collection<String> columns, Predicate<String> isNotNull) {
        Set<String> fixed = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        fixed.addAll(columns);
        boolean changed = true;
        while (changed) {
            changed = false;
            for (Dependency dependency : dependencies) {
                if (fixed.contains(dependency.determinant) && isNotNull.test(dependency.determinant)) {
                    changed |= fixed.add(dependency.dependent);
                }
            }
        }
        return fixed;
    }

    @Override
    public String toString() {
        return dependencies.stream().map(Dependency::toString).collect(Collectors.joining(","));
    }
}
