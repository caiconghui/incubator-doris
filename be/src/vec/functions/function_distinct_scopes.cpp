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

#include <memory>
#include <string>
#include <vector>

#include "common/status.h"
#include "vec/columns/column_string.h"
#include "vec/columns/column_vector.h"
#include "vec/common/assert_cast.h"
#include "vec/common/distinct_scopes.h"
#include "vec/core/block.h"
#include "vec/data_types/data_type_number.h"
#include "vec/data_types/data_type_string.h"
#include "vec/functions/function.h"
#include "vec/functions/simple_function_factory.h"

namespace doris::vectorized {
#include "common/compile_check_begin.h"

/// is_first_in_scope(scopes, dimensions, columns): 1 if count(distinct) of a query that groups by and fixes these
/// columns has to count the row, see DistinctScopes.
struct IsFirstInScope {
    static constexpr auto name = "is_first_in_scope";
    using ColumnType = ColumnInt8;
    static DataTypePtr return_type() { return std::make_shared<DataTypeInt8>(); }

    static void execute(const ColumnString& scopes, int width, uint64_t columns, ColumnType& to) {
        const size_t rows = scopes.size();
        const auto& offsets = scopes.get_offsets();
        const char* chars = reinterpret_cast<const char*>(scopes.get_chars().data());
        const DistinctScopesMatcher matcher(width, columns);
        auto& result = to.get_data();
        result.resize(rows);
        for (size_t i = 0; i != rows; ++i) {
            result[i] = matcher.is_first(chars + offsets[i - 1], offsets[i] - offsets[i - 1]);
        }
    }
};

/// narrow_scopes(scopes, dimensions, columns): the scopes of a table that has only these columns. More rows get the
/// same scopes, so a table that is aggregated by them has fewer rows.
struct NarrowScopes {
    static constexpr auto name = "narrow_scopes";
    using ColumnType = ColumnString;
    static DataTypePtr return_type() { return std::make_shared<DataTypeString>(); }

    static void execute(const ColumnString& scopes, int width, uint64_t columns, ColumnType& to) {
        std::vector<uint64_t> narrowed;
        std::string result;
        for (size_t i = 0; i != scopes.size(); ++i) {
            StringRef value = scopes.get_data_at(i);
            narrowed.clear();
            for (size_t pos = 0; pos < value.size; pos += width) {
                DistinctScopes::add(narrowed,
                                    DistinctScopes::decode(value.data + pos, width) & columns);
            }
            std::ranges::sort(narrowed);
            result.resize(narrowed.size() * width);
            for (size_t j = 0; j != narrowed.size(); ++j) {
                DistinctScopes::encode(narrowed[j], width, &result[j * width]);
            }
            to.insert_data(result.data(), result.size());
        }
    }
};

template <typename Impl>
class FunctionDistinctScopes : public IFunction {
public:
    static constexpr auto name = Impl::name;

    static FunctionPtr create() { return std::make_shared<FunctionDistinctScopes>(); }

    String get_name() const override { return name; }

    size_t get_number_of_arguments() const override { return 3; }

    DataTypePtr get_return_type_impl(const DataTypes& arguments) const override {
        return Impl::return_type();
    }

    ColumnNumbers get_arguments_that_are_always_constant() const override { return {1, 2}; }

    Status execute_impl(FunctionContext* context, Block& block, const ColumnNumbers& arguments,
                        uint32_t result, size_t input_rows_count) const override {
        const auto& scopes =
                assert_cast<const ColumnString&>(*block.get_by_position(arguments[0]).column);
        const int64_t dimensions = block.get_by_position(arguments[1]).column->get_int(0);
        const int64_t columns = block.get_by_position(arguments[2]).column->get_int(0);
        if (dimensions < 1 || dimensions > DistinctScopes::MAX_DIMENSIONS) {
            return Status::InvalidArgument(
                    "The second argument of {} must be 1 to {}, but it is {}", name,
                    DistinctScopes::MAX_DIMENSIONS, dimensions);
        }
        if (!DistinctScopes::contains(DistinctScopes::all(static_cast<int>(dimensions)),
                                      static_cast<uint64_t>(columns))) {
            return Status::InvalidArgument("The third argument of {} has columns beyond {}: {}",
                                           name, dimensions, columns);
        }
        const int width = DistinctScopes::width(static_cast<int>(dimensions));
        size_t valid_size = 0;
        for (size_t i = 0; i != input_rows_count; ++i) {
            const size_t size = scopes.get_data_at(i).size;
            if (size != valid_size) {
                if (size % width != 0) {
                    return Status::InvalidArgument(
                            "The scopes '{}' of {} do not have {} dimensions",
                            scopes.get_data_at(i).to_string(), name, dimensions);
                }
                valid_size = size;
            }
        }
        auto to = Impl::ColumnType::create();
        Impl::execute(scopes, width, static_cast<uint64_t>(columns), *to);
        block.replace_by_position(result, std::move(to));
        return Status::OK();
    }
};

void register_function_distinct_scopes(SimpleFunctionFactory& factory) {
    factory.register_function<FunctionDistinctScopes<IsFirstInScope>>();
    factory.register_function<FunctionDistinctScopes<NarrowScopes>>();
}

} // namespace doris::vectorized
