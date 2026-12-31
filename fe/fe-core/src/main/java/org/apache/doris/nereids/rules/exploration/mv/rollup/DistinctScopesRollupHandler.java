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

package org.apache.doris.nereids.rules.exploration.mv.rollup;

import org.apache.doris.common.Pair;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.functions.Function;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregateFunction;
import org.apache.doris.nereids.trees.expressions.functions.agg.Count;
import org.apache.doris.nereids.trees.expressions.functions.agg.Sum0;
import org.apache.doris.nereids.trees.expressions.functions.scalar.If;
import org.apache.doris.nereids.trees.expressions.functions.scalar.IsFirstInScope;
import org.apache.doris.nereids.trees.expressions.functions.scalar.NarrowScopes;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLikeLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TinyIntLiteral;

import java.util.Map;
import java.util.Optional;

/**
 * Rolls up the sum that ScopedDistinctCount makes of count(distinct x).
 *
 * <p>A materialized view that is grouped by the dimensions D and by the scopes narrowed to D has one row for all rows
 * that are equal for every query on dimensions of D:
 * <pre>
 * select dt, city, os, narrow_scopes(uv_scopes, 20, D) s, count(*) c from t group by dt, city, os, s
 * sum0(is_first_in_scope(uv_scopes, 20, {city})) -> sum0(if(is_first_in_scope(s, 20, {city}) = 1, c, 0))
 * </pre>
 */
public class DistinctScopesRollupHandler extends AggFunctionRollUpHandler {
    public static final DistinctScopesRollupHandler INSTANCE = new DistinctScopesRollupHandler();

    @Override
    public boolean canRollup(AggregateFunction queryAggregateFunction,
            Expression queryAggregateFunctionShuttled,
            Pair<Expression, Expression> mvExprToMvScanExprQueryBasedPair,
            Map<Expression, Expression> mvExprToMvScanExprQueryBasedMap) {
        return queryAggregateFunctionShuttled instanceof Sum0
                && !((Sum0) queryAggregateFunctionShuttled).isDistinct()
                && queryAggregateFunctionShuttled.child(0) instanceof IsFirstInScope
                && hasScopes(mvExprToMvScanExprQueryBasedPair.key(),
                        (IsFirstInScope) queryAggregateFunctionShuttled.child(0));
    }

    /** Whether the expression has what is needed of the scopes in the query. */
    private static boolean hasScopes(Expression viewExpression, IsFirstInScope query) {
        if (viewExpression.equals(query.child(0))) {
            return true;
        }
        return viewExpression instanceof NarrowScopes
                && viewExpression.child(0).equals(query.child(0))
                && getInteger(viewExpression.child(1)).isPresent()
                && getInteger(viewExpression.child(1)).equals(getInteger(query.child(1)))
                && getInteger(viewExpression.child(2)).isPresent()
                && getInteger(query.child(2)).isPresent()
                && (getInteger(query.child(2)).get() & ~getInteger(viewExpression.child(2)).get()) == 0;
    }

    private static Optional<Long> getInteger(Expression expression) {
        return expression instanceof IntegerLikeLiteral
                ? Optional.of(((IntegerLikeLiteral) expression).getLongValue()) : Optional.empty();
    }

    @Override
    public Function doRollup(AggregateFunction queryAggregateFunction,
            Expression queryAggregateFunctionShuttled,
            Pair<Expression, Expression> mvExprToMvScanExprQueryBasedPair,
            Map<Expression, Expression> mvExprToMvScanExprQueryBasedMap) {
        for (Map.Entry<Expression, Expression> entry : mvExprToMvScanExprQueryBasedMap.entrySet()) {
            if (entry.getKey() instanceof Count && ((Count) entry.getKey()).isCountStar()) {
                IsFirstInScope query = (IsFirstInScope) queryAggregateFunctionShuttled.child(0);
                Expression isFirst = new IsFirstInScope(mvExprToMvScanExprQueryBasedPair.value(),
                        query.child(1), query.child(2));
                return new Sum0(new If(new EqualTo(isFirst, new TinyIntLiteral((byte) 1)), entry.getValue(),
                        new BigIntLiteral(0)));
            }
        }
        return null;
    }
}
