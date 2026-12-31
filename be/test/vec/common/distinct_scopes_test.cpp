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

#include "vec/common/distinct_scopes.h"

#include <gtest/gtest.h>

#include <map>
#include <memory>
#include <random>
#include <set>
#include <string>
#include <vector>

#include "vec/aggregate_functions/aggregate_function.h"
#include "vec/aggregate_functions/aggregate_function_simple_factory.h"
#include "vec/columns/column_const.h"
#include "vec/columns/column_nullable.h"
#include "vec/columns/column_string.h"
#include "vec/columns/column_vector.h"
#include "vec/common/arena.h"
#include "vec/common/memcpy_small.h"
#include "vec/core/block.h"
#include "vec/data_types/data_type_nullable.h"
#include "vec/data_types/data_type_number.h"
#include "vec/data_types/data_type_string.h"
#include "vec/functions/simple_function_factory.h"

namespace doris::vectorized {

void register_aggregate_function_distinct_scopes(AggregateFunctionSimpleFactory& factory);
void register_function_distinct_scopes(SimpleFunctionFactory& factory);

namespace {

/// "\\N" is null.
using Row = std::vector<std::string>;

/// The result of distinct_scopes for the rows of one value, passed one by one like the analytic operator does.
class ScopesOfRows {
public:
    explicit ScopesOfRows(size_t dimensions) : _dimensions(dimensions) {
        AggregateFunctionSimpleFactory factory;
        register_aggregate_function_distinct_scopes(factory);
        DataTypes types(dimensions, make_nullable(std::make_shared<DataTypeString>()));
        _function = factory.get("distinct_scopes", types, nullptr, false, -1);
        _memory.resize(_function->size_of_data() + _function->align_of_data());
        auto align = _function->align_of_data();
        _place = reinterpret_cast<char*>((reinterpret_cast<uintptr_t>(_memory.data()) + align - 1) /
                                         align * align);
        _function->create(_place);
    }
    ~ScopesOfRows() { _function->destroy(_place); }

    std::vector<std::string> get(const std::vector<Row>& rows) {
        MutableColumns columns;
        std::vector<const IColumn*> pointers;
        for (size_t i = 0; i != _dimensions; ++i) {
            columns.push_back(
                    ColumnNullable::create(ColumnString::create(), ColumnUInt8::create()));
            for (const auto& row : rows) {
                if (row[i] == "\\N") {
                    columns.back()->insert_default();
                } else {
                    columns.back()->insert_data(row[i].data(), row[i].size());
                }
            }
            pointers.push_back(columns.back().get());
        }
        _function->reset(_place);
        auto result = ColumnString::create();
        for (int64_t i = 0; i != static_cast<int64_t>(rows.size()); ++i) {
            _function->add_range_single_place(0, rows.size(), i, i + 1, _place, pointers.data(),
                                              _arena, nullptr, nullptr);
            _function->insert_result_into(_place, *result);
        }
        std::vector<std::string> scopes;
        for (size_t i = 0; i != rows.size(); ++i) {
            scopes.push_back(result->get_data_at(i).to_string());
        }
        return scopes;
    }

private:
    const size_t _dimensions;
    AggregateFunctionPtr _function;
    std::vector<char> _memory;
    AggregateDataPtr _place;
    Arena _arena;
};

Status call(const std::string& name, const std::vector<std::string>& scopes, int32_t dimensions,
            int64_t columns, ColumnPtr* result) {
    SimpleFunctionFactory factory;
    register_function_distinct_scopes(factory);
    auto column = ColumnString::create();
    for (const auto& value : scopes) {
        column->insert_data(value.data(), value.size());
    }
    DataTypePtr type;
    if (name == "is_first_in_scope") {
        type = std::make_shared<DataTypeInt8>();
    } else {
        type = std::make_shared<DataTypeString>();
    }
    const auto rows = scopes.size();
    const ColumnsWithTypeAndName arguments {
            {std::move(column), std::make_shared<DataTypeString>(), "scopes"},
            {ColumnConst::create(ColumnInt32::create(1, dimensions), rows),
             std::make_shared<DataTypeInt32>(), "dimensions"},
            {ColumnConst::create(ColumnInt64::create(1, columns), rows),
             std::make_shared<DataTypeInt64>(), "columns"}};
    auto function = factory.get_function(name, arguments, type, {});
    Block block(arguments);
    block.insert({nullptr, type, "result"});
    RETURN_IF_ERROR(function->execute(nullptr, block, {0, 1, 2}, 3, rows));
    *result = block.get_by_position(3).column;
    return Status::OK();
}

} // namespace

TEST(DistinctScopesTest, Example) {
    ScopesOfRows scopes(2);
    // The third row repeats the first dimension of row 1 and the second one of row 2, but never both.
    EXPECT_EQ((std::vector<std::string> {"", "0", "12", "3", "3"}),
              scopes.get({{"a", "x"}, {"b", "y"}, {"a", "y"}, {"a", "x"}, {"b", "y"}}));
    // The next partition starts from nothing. Null is a value like any other.
    EXPECT_EQ((std::vector<std::string> {"", "2", "3", "0"}),
              scopes.get({{"\\N", "x"}, {"", "x"}, {"\\N", "x"}, {"c", "\\N"}}));
}

/// Checks every kind of width against count(distinct) by brute force.
TEST(DistinctScopesTest, SumEqualsCountDistinct) {
    std::mt19937_64 random(20260101);
    for (int dimensions : {1, 5, 6, 7, 12, 13, 21, 24, 30, 48, 49, 60}) {
        const uint64_t all = DistinctScopes::all(dimensions);
        ScopesOfRows builder(dimensions);
        std::vector<Row> rows;
        std::vector<int> users;
        std::vector<std::string> scopes;
        for (int user = 0; user != 12; ++user) {
            // More than 16 values use the hash table of the codes.
            const int values = user % 3 == 0 ? 40 : 2;
            std::vector<Row> rows_of_user;
            for (size_t n = random() % 60; n != 0; --n) {
                Row row = rows_of_user.empty() || random() % 4 == 0
                                  ? Row(dimensions, "initial")
                                  : rows_of_user[random() % rows_of_user.size()];
                for (int changes = 0; changes != 2; ++changes) {
                    const uint64_t value = random() % values;
                    row[random() % dimensions] = value == 0 ? "\\N" : std::to_string(value);
                }
                rows_of_user.push_back(row);
                users.push_back(user);
            }
            for (auto& value : builder.get(rows_of_user)) {
                scopes.push_back(value);
            }
            rows.insert(rows.end(), rows_of_user.begin(), rows_of_user.end());
        }

        for (int query = 0; query != 60; ++query) {
            uint64_t columns = random() & random() & all;
            if (query % 3 == 0) {
                columns &= random() & random();
            }
            const uint64_t kept = (columns | random()) & all;
            // Half of the queries fix some of the columns to the values of a row.
            const uint64_t fixed = query % 2 == 0 ? columns & random() : 0;
            const Row& fixed_row = rows[random() % rows.size()];

            std::map<Row, std::set<int>> expected;
            std::map<Row, size_t> actual;
            std::map<Row, size_t> actual_narrowed;
            ColumnPtr is_first;
            ColumnPtr narrowed;
            ColumnPtr is_first_narrowed;
            ASSERT_TRUE(call("is_first_in_scope", scopes, dimensions, columns, &is_first).ok());
            ASSERT_TRUE(call("narrow_scopes", scopes, dimensions, kept, &narrowed).ok());
            std::vector<std::string> narrowed_values;
            for (size_t i = 0; i != rows.size(); ++i) {
                narrowed_values.push_back(narrowed->get_data_at(i).to_string());
            }
            ASSERT_TRUE(call("is_first_in_scope", narrowed_values, dimensions, columns,
                             &is_first_narrowed)
                                .ok());
            for (size_t i = 0; i != rows.size(); ++i) {
                Row group;
                bool selected = true;
                for (int d = 0; d != dimensions; ++d) {
                    if ((columns >> d) & 1) {
                        group.push_back(rows[i][d]);
                        selected &= ((fixed >> d) & 1) == 0 || rows[i][d] == fixed_row[d];
                    }
                }
                if (selected) {
                    expected[group].insert(users[i]);
                    actual[group] += is_first->get_int(i);
                    actual_narrowed[group] += is_first_narrowed->get_int(i);
                }
            }
            for (const auto& [group, distinct] : expected) {
                ASSERT_EQ(distinct.size(), actual[group]) << dimensions << " " << columns;
                ASSERT_EQ(distinct.size(), actual_narrowed[group]) << dimensions << " " << columns;
            }
        }
    }
}

TEST(DistinctScopesTest, NarrowKeepsMaximalSets) {
    ColumnPtr narrowed;
    // {0,1} and {1,2} of 7 dimensions
    ASSERT_TRUE(call("narrow_scopes", {"", "3060", "30`0"}, 7, 0b110, &narrowed).ok());
    EXPECT_EQ("", narrowed->get_data_at(0).to_string());
    EXPECT_EQ("60", narrowed->get_data_at(1).to_string());
    EXPECT_EQ("20", narrowed->get_data_at(2).to_string());
}

TEST(DistinctScopesTest, InvalidArguments) {
    ColumnPtr result;
    EXPECT_FALSE(call("is_first_in_scope", {"00", "000"}, 7, 1, &result).ok());
    EXPECT_FALSE(call("is_first_in_scope", {""}, 0, 0, &result).ok());
    EXPECT_FALSE(call("is_first_in_scope", {""}, 61, 0, &result).ok());
    EXPECT_FALSE(call("is_first_in_scope", {""}, 3, 8, &result).ok());
    EXPECT_FALSE(call("narrow_scopes", {""}, 3, -1, &result).ok());
}

TEST(MemcpyShortTest, CopiesExactly) {
    std::string source = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJ";
    for (size_t n = 0; n <= 33; ++n) {
        std::string target(40, '-');
        memcpy_short(target.data() + 1, source.data(), n);
        EXPECT_EQ("-" + source.substr(0, n) + std::string(39 - n, '-'), target);
    }
}

} // namespace doris::vectorized
