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
import org.apache.doris.nereids.trees.expressions.functions.window.DistinctScopes;

import com.google.common.base.Joiner;
import com.google.common.base.Splitter;
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Maps;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Tells which columns hold the result of distinct_scopes, declared by the user in the table property
 * "distinct_scopes", such as "uv_id->uv_scopes, pv_id->pv_scopes; partition by dt; dimensions city, os".
 *
 * <p>The example promises that for all rows of the table uv_scopes is
 * {@code distinct_scopes(city, os) over (partition by dt, uv_id order by ...)}. Doris does not check the promise. The
 * optimizer relies on it to replace count(distinct uv_id) by a sum, so a wrong promise gives wrong query results. A
 * day must be loaded as a whole, and rows of it must not be deleted afterwards.
 */
public class DistinctScopeColumns {
    public static final DistinctScopeColumns EMPTY =
            new DistinctScopeColumns(ImmutableMap.of(), ImmutableList.of(), ImmutableList.of());

    private static final String FORMAT
            = "'column->scopes column, ...; partition by column, ...; dimensions column, ...'";
    private static final String PARTITION_BY = "partition by ";
    private static final String DIMENSIONS = "dimensions ";

    /** the column to count -> the column with its scopes */
    private final Map<String, String> scopes;
    private final List<String> partitionColumns;
    private final List<String> dimensions;

    private DistinctScopeColumns(Map<String, String> scopes, List<String> partitionColumns, List<String> dimensions) {
        this.scopes = ImmutableMap.copyOf(scopes);
        this.partitionColumns = ImmutableList.copyOf(partitionColumns);
        this.dimensions = ImmutableList.copyOf(dimensions);
    }

    /** Parse the property value. An empty value means that there are no scopes. */
    public static DistinctScopeColumns parse(String value) throws AnalysisException {
        if (Strings.isNullOrEmpty(value) || value.trim().isEmpty()) {
            return EMPTY;
        }
        List<String> parts = Splitter.on(';').trimResults().splitToList(value);
        if (parts.size() != 3 || !startsWith(parts.get(1), PARTITION_BY) || !startsWith(parts.get(2), DIMENSIONS)) {
            throw new AnalysisException("Invalid distinct scopes '" + value + "', expect " + FORMAT);
        }
        Map<String, String> scopes = Maps.newLinkedHashMap();
        for (String item : Splitter.on(',').trimResults().split(parts.get(0))) {
            List<String> columns = Splitter.on("->").trimResults().splitToList(item);
            if (columns.size() != 2 || scopes.put(columns.get(0), columns.get(1)) != null) {
                throw new AnalysisException("Invalid distinct scopes '" + item + "', expect " + FORMAT);
            }
        }
        List<String> dimensions = splitColumns(parts.get(2).substring(DIMENSIONS.length()));
        if (dimensions.size() > DistinctScopes.MAX_DIMENSIONS) {
            throw new AnalysisException("Distinct scopes have at most " + DistinctScopes.MAX_DIMENSIONS
                    + " dimensions");
        }
        return new DistinctScopeColumns(scopes, splitColumns(parts.get(1).substring(PARTITION_BY.length())),
                dimensions);
    }

    private static boolean startsWith(String value, String prefix) {
        return value.regionMatches(true, 0, prefix, 0, prefix.length());
    }

    private static List<String> splitColumns(String value) {
        return Splitter.on(',').trimResults().splitToList(value);
    }

    /** Check the columns, and use their names from the schema. */
    public DistinctScopeColumns resolve(Collection<Column> schema) throws AnalysisException {
        Map<String, Column> nameToColumn = Maps.newTreeMap(String.CASE_INSENSITIVE_ORDER);
        schema.forEach(column -> nameToColumn.put(column.getName(), column));
        Map<String, String> resolvedScopes = Maps.newLinkedHashMap();
        for (Map.Entry<String, String> entry : scopes.entrySet()) {
            Column counted = getColumn(entry.getKey(), nameToColumn);
            Column scope = getColumn(entry.getValue(), nameToColumn);
            if (counted.isAllowNull() || scope.isAllowNull()) {
                throw new AnalysisException("The columns " + counted.getName() + " and " + scope.getName()
                        + " of the distinct scopes must be NOT NULL");
            }
            if (!scope.getType().isStringType()) {
                throw new AnalysisException("The column " + scope.getName()
                        + " of the distinct scopes must be a string");
            }
            resolvedScopes.put(counted.getName(), scope.getName());
        }
        List<String> resolvedDimensions = resolve(dimensions, nameToColumn);
        if (resolvedDimensions.stream().distinct().count() != resolvedDimensions.size()) {
            throw new AnalysisException("Duplicate dimension in the distinct scopes");
        }
        return new DistinctScopeColumns(resolvedScopes, resolve(partitionColumns, nameToColumn), resolvedDimensions);
    }

    private static List<String> resolve(List<String> names, Map<String, Column> nameToColumn)
            throws AnalysisException {
        ImmutableList.Builder<String> resolved = ImmutableList.builder();
        for (String name : names) {
            resolved.add(getColumn(name, nameToColumn).getName());
        }
        return resolved.build();
    }

    private static Column getColumn(String name, Map<String, Column> nameToColumn) throws AnalysisException {
        Column column = nameToColumn.get(name);
        if (column == null) {
            throw new AnalysisException("Unknown column '" + name + "' in the distinct scopes");
        }
        return column;
    }

    public boolean isEmpty() {
        return scopes.isEmpty();
    }

    public Optional<String> getScopes(String countedColumn) {
        return Optional.ofNullable(scopes.get(countedColumn));
    }

    public List<String> getPartitionColumns() {
        return partitionColumns;
    }

    public List<String> getDimensions() {
        return dimensions;
    }

    /** Whether the property uses the column. */
    public boolean contains(String columnName) {
        return Stream.of(scopes.keySet(), scopes.values(), partitionColumns, dimensions)
                .flatMap(Collection::stream).anyMatch(columnName::equalsIgnoreCase);
    }

    @Override
    public String toString() {
        if (isEmpty()) {
            return "";
        }
        return scopes.entrySet().stream().map(entry -> entry.getKey() + "->" + entry.getValue())
                .collect(Collectors.joining(", "))
                + "; " + PARTITION_BY + Joiner.on(", ").join(partitionColumns)
                + "; " + DIMENSIONS + Joiner.on(", ").join(dimensions);
    }
}
