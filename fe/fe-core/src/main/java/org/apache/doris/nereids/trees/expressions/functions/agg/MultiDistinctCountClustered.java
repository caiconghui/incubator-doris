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

package org.apache.doris.nereids.trees.expressions.functions.agg;

import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.visitor.ExpressionVisitor;

import com.google.common.base.Preconditions;

import java.util.List;

/**
 * Like {@link MultiDistinctCountDistributeKey}, and in addition the rows of a group with the same value of x arrive
 * next to each other. The local aggregate keeps the last value instead of a hash set of all values.
 */
public class MultiDistinctCountClustered extends MultiDistinctCountDistributeKey {
    public MultiDistinctCountClustered(Expression arg) {
        super("multi_distinct_count_clustered", arg);
    }

    /** constructor for withChildren and reuse signature */
    protected MultiDistinctCountClustered(AggregateFunctionParams functionParams) {
        super(functionParams);
    }

    @Override
    public MultiDistinctCountClustered withDistinctAndChildren(boolean distinct, List<Expression> children) {
        Preconditions.checkArgument(children.size() == 1);
        return new MultiDistinctCountClustered(getFunctionParams(false, children));
    }

    @Override
    public <R, C> R accept(ExpressionVisitor<R, C> visitor, C context) {
        return visitor.visitMultiDistinctCountClustered(this, context);
    }
}
