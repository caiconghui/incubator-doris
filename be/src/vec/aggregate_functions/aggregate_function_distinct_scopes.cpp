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

#include "vec/aggregate_functions/aggregate_function_distinct_scopes.h"

#include "vec/aggregate_functions/aggregate_function_simple_factory.h"

namespace doris::vectorized {
#include "common/compile_check_begin.h"

AggregateFunctionPtr create_aggregate_function_distinct_scopes(const std::string& name,
                                                               const DataTypes& argument_types,
                                                               const DataTypePtr& result_type,
                                                               const bool result_is_nullable,
                                                               const AggregateFunctionAttr& attr) {
    if (argument_types.empty() || argument_types.size() > DistinctScopes::MAX_DIMENSIONS) {
        throw doris::Exception(Status::InvalidArgument("{} needs 1 to {} arguments, but got {}",
                                                       name, DistinctScopes::MAX_DIMENSIONS,
                                                       argument_types.size()));
    }
    return std::make_shared<WindowFunctionDistinctScopes>(argument_types);
}

void register_aggregate_function_distinct_scopes(AggregateFunctionSimpleFactory& factory) {
    // A null is a value like others, so the function gets the nullable columns.
    factory.register_function_both("distinct_scopes", create_aggregate_function_distinct_scopes);
}

} // namespace doris::vectorized
