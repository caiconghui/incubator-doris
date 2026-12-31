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
import com.google.common.collect.ImmutableList;

import java.util.List;

/**
 * count(distinct x) when, within a group, a value of x is never in two instances of the local aggregate. The local
 * aggregate returns the number of its distinct values, and the global aggregate adds the numbers.
 *
 * <p>It is only correct in the plan shape that LocalDistinctCount checks, so it is not a function that users can call.
 */
public class MultiDistinctCountDistributeKey extends MultiDistinctCount {
    public MultiDistinctCountDistributeKey(Expression arg) {
        this("multi_distinct_count_distribute_key", arg);
    }

    protected MultiDistinctCountDistributeKey(String name, Expression... args) {
        super(name, ImmutableList.copyOf(args));
    }

    /** constructor for withChildren and reuse signature */
    protected MultiDistinctCountDistributeKey(AggregateFunctionParams functionParams) {
        super(functionParams);
    }

    @Override
    public MultiDistinctCountDistributeKey withDistinctAndChildren(boolean distinct, List<Expression> children) {
        Preconditions.checkArgument(children.size() == 1);
        return new MultiDistinctCountDistributeKey(getFunctionParams(false, children));
    }

    /** One phase would shuffle the rows and lose the data distribution that the function relies on. */
    @Override
    public boolean supportAggregatePhase(AggregatePhase aggregatePhase) {
        return aggregatePhase == AggregatePhase.TWO;
    }

    @Override
    public <R, C> R accept(ExpressionVisitor<R, C> visitor, C context) {
        return visitor.visitMultiDistinctCountDistributeKey(this, context);
    }
}
