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

package org.apache.doris.nereids.trees.expressions.functions.window;

import org.apache.doris.catalog.FunctionSignature;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.functions.AlwaysNotNullable;
import org.apache.doris.nereids.trees.expressions.functions.CustomSignature;
import org.apache.doris.nereids.trees.expressions.visitor.ExpressionVisitor;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.util.ExpressionUtils;

import com.google.common.base.Preconditions;

import java.util.List;
import java.util.stream.Collectors;

/**
 * Window function: distinct_scopes(d1, ..., dn) over (partition by day, x order by ...).
 *
 * <p>Computes for every row the maximal sets of dimensions on which it equals an earlier row of the partition. With
 * them, {@code is_first_in_scope} finds the rows that count(distinct x) has to count for any dimensions of a query.
 */
public class DistinctScopes extends WindowFunction implements AlwaysNotNullable, CustomSignature {
    public static final int DIMENSIONS_PER_CHAR = 6;
    public static final int MAX_DIMENSIONS = 60;

    /** constructor with 1 or more arguments. */
    public DistinctScopes(Expression arg, Expression... varArgs) {
        super("distinct_scopes", ExpressionUtils.mergeArguments(arg, varArgs));
    }

    /** constructor for withChildren and reuse signature */
    private DistinctScopes(WindowFunctionParams functionParams) {
        super(functionParams);
    }

    @Override
    public void checkLegalityBeforeTypeCoercion() {
        if (arity() > MAX_DIMENSIONS) {
            throw new AnalysisException("distinct_scopes supports at most " + MAX_DIMENSIONS + " dimensions");
        }
        for (Expression child : children()) {
            if (child.getDataType().isComplexType() || child.getDataType().isObjectType()
                    || child.getDataType().isJsonType() || child.getDataType().isVariantType()
                    || child.getDataType().isFloatLikeType()) {
                throw new AnalysisException("distinct_scopes does not support the type of " + child.toSql());
            }
        }
    }

    @Override
    public FunctionSignature customSignature() {
        List<DataType> types = children().stream().map(Expression::getDataType).collect(Collectors.toList());
        return FunctionSignature.of(StringType.INSTANCE, false, types);
    }

    @Override
    public DistinctScopes withChildren(List<Expression> children) {
        Preconditions.checkArgument(!children.isEmpty());
        return new DistinctScopes(getFunctionParams(children));
    }

    @Override
    public <R, C> R accept(ExpressionVisitor<R, C> visitor, C context) {
        return visitor.visitDistinctScopes(this, context);
    }
}
