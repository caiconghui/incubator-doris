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

#include <gtest/gtest.h>

#include <memory>
#include <random>
#include <set>
#include <string>
#include <tuple>
#include <vector>

#include "common/exception.h"
#include "vec/aggregate_functions/aggregate_function.h"
#include "vec/aggregate_functions/aggregate_function_simple_factory.h"
#include "vec/columns/column_nullable.h"
#include "vec/columns/column_string.h"
#include "vec/columns/column_vector.h"
#include "vec/common/arena.h"
#include "vec/data_types/data_type_nullable.h"
#include "vec/data_types/data_type_number.h"
#include "vec/data_types/data_type_string.h"

namespace doris::vectorized {

void register_aggregate_function_uniq_clustered(AggregateFunctionSimpleFactory& factory);

namespace {

constexpr size_t GROUPS = 3;

struct States {
    States(AggregateFunctionPtr function_) : function(std::move(function_)) {
        memory.resize(function->size_of_data() * GROUPS + function->align_of_data());
        auto address = reinterpret_cast<uintptr_t>(memory.data());
        auto align = function->align_of_data();
        auto* base = reinterpret_cast<char*>((address + align - 1) / align * align);
        for (size_t i = 0; i != GROUPS; ++i) {
            places.push_back(base + function->size_of_data() * i);
            function->create(places.back());
        }
    }

    ~States() {
        for (auto* place : places) {
            function->destroy(place);
        }
    }

    std::vector<int64_t> result() const {
        auto column = ColumnInt64::create();
        for (auto* place : places) {
            function->insert_result_into(place, *column);
        }
        return {column->get_data().begin(), column->get_data().end()};
    }

    AggregateFunctionPtr function;
    std::vector<char> memory;
    std::vector<AggregateDataPtr> places;
};

AggregateFunctionPtr get_function(const std::string& name, const DataTypes& types) {
    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_uniq_clustered(factory);
    return factory.get(name, types, nullptr, false, -1);
}

/// Feed the rows in batches, send the counts through the serialized form to a second set of states, and return the
/// final result per group.
std::vector<int64_t> run(const AggregateFunctionPtr& function, std::vector<const IColumn*> columns,
                         const std::vector<size_t>& groups, size_t batch_size) {
    Arena arena;
    States local(function);
    for (size_t begin = 0; begin < groups.size(); begin += batch_size) {
        size_t rows = std::min(batch_size, groups.size() - begin);
        std::vector<ColumnPtr> batch;
        std::vector<const IColumn*> raw;
        for (const auto* column : columns) {
            batch.push_back(column->cut(begin, rows));
            raw.push_back(batch.back().get());
        }
        std::vector<AggregateDataPtr> places;
        for (size_t i = 0; i != rows; ++i) {
            places.push_back(local.places[groups[begin + i]]);
        }
        function->add_batch(rows, places.data(), 0, raw.data(), arena, false);
    }

    MutableColumnPtr serialized = function->create_serialize_column();
    function->serialize_to_column(local.places, 0, serialized, GROUPS);
    States final_states(function);
    std::vector<char> buffer(function->size_of_data() * GROUPS);
    function->deserialize_and_merge_vec(final_states.places.data(), 0, buffer.data(),
                                        serialized.get(), arena, GROUPS);
    EXPECT_EQ(local.result(), final_states.result());
    // Counts of two instances add up.
    function->deserialize_and_merge_vec(final_states.places.data(), 0, buffer.data(),
                                        serialized.get(), arena, GROUPS);
    auto doubled = local.result();
    for (auto& count : doubled) {
        count *= 2;
    }
    EXPECT_EQ(doubled, final_states.result());
    return local.result();
}

} // namespace

TEST(AggUniqClusteredTest, counts_changes_per_group) {
    std::mt19937 random(1);
    auto numbers = ColumnInt64::create();
    auto strings = ColumnString::create();
    std::vector<size_t> groups;
    std::vector<std::set<int64_t>> expected(GROUPS);
    // The value 0 comes first, so it must not be mistaken for the empty state.
    for (int64_t value = 0; value != 2000; ++value) {
        for (size_t repeat = random() % 5; repeat != 0; --repeat) {
            size_t group = random() % GROUPS;
            numbers->insert_value(value);
            std::string text = "value_" + std::to_string(value);
            strings->insert_data(text.data(), text.size());
            groups.push_back(group);
            expected[group].insert(value);
        }
    }
    std::vector<int64_t> counts;
    for (const auto& values : expected) {
        counts.push_back(values.size());
    }
    auto number_function =
            get_function("multi_distinct_count_clustered", {std::make_shared<DataTypeInt64>()});
    auto string_function =
            get_function("multi_distinct_count_clustered", {std::make_shared<DataTypeString>()});
    for (size_t batch_size : {1, 7, 4096}) {
        EXPECT_EQ(counts, run(number_function, {numbers.get()}, groups, batch_size));
        EXPECT_EQ(counts, run(string_function, {strings.get()}, groups, batch_size));
    }
}

TEST(AggUniqClusteredTest, segments_keep_their_values) {
    std::mt19937 random(2);
    auto numbers = ColumnInt64::create();
    auto strings = ColumnString::create();
    auto users = ColumnInt64::create();
    auto user_names = ColumnString::create();
    std::vector<size_t> groups;
    std::vector<std::set<int64_t>> expected(GROUPS);
    for (int64_t user = 0; user != 300; ++user) {
        // Users with up to 40 values, in random order, so that both the array and the set are used.
        int64_t values = 1 + random() % 40;
        for (size_t row = random() % 100; row != 0; --row) {
            int64_t value = user * 100 + random() % values;
            size_t group = random() % GROUPS;
            numbers->insert_value(value);
            std::string text = "order_" + std::to_string(value);
            strings->insert_data(text.data(), text.size());
            users->insert_value(user);
            std::string name = "user_" + std::to_string(user);
            user_names->insert_data(name.data(), name.size());
            groups.push_back(group);
            expected[group].insert(value);
        }
    }
    std::vector<int64_t> counts;
    for (const auto& values : expected) {
        counts.push_back(values.size());
    }
    DataTypePtr number_type = std::make_shared<DataTypeInt64>();
    DataTypePtr string_type = std::make_shared<DataTypeString>();
    const std::string name = "multi_distinct_count_segmented";
    for (size_t batch_size : {1, 7, 4096}) {
        EXPECT_EQ(counts, run(get_function(name, {number_type, number_type}),
                              {numbers.get(), users.get()}, groups, batch_size));
        EXPECT_EQ(counts, run(get_function(name, {string_type, number_type}),
                              {strings.get(), users.get()}, groups, batch_size));
        EXPECT_EQ(counts, run(get_function(name, {string_type, string_type}),
                              {strings.get(), user_names.get()}, groups, batch_size));
    }
}

TEST(AggUniqClusteredTest, nulls_are_not_counted) {
    auto type = make_nullable(std::make_shared<DataTypeInt64>());
    auto values = ColumnInt64::create();
    auto null_map = ColumnUInt8::create();
    for (const auto& [value, is_null] : std::vector<std::tuple<int64_t, uint8_t>> {
                 {0, 1}, {0, 1}, {0, 0}, {5, 0}, {5, 0}, {7, 1}}) {
        values->insert_value(value);
        null_map->insert_value(is_null);
    }
    auto column = ColumnNullable::create(std::move(values), std::move(null_map));
    std::vector<size_t> groups(column->size(), 1);
    EXPECT_EQ(
            (std::vector<int64_t> {0, 2, 0}),
            run(get_function("multi_distinct_count_clustered", {type}), {column.get()}, groups, 4));
}

TEST(AggUniqClusteredTest, streaming_is_refused) {
    Arena arena;
    auto function =
            get_function("multi_distinct_count_clustered", {std::make_shared<DataTypeInt64>()});
    auto column = ColumnInt64::create();
    column->insert_value(1);
    const IColumn* columns[1] = {column.get()};
    MutableColumnPtr serialized = function->create_serialize_column();
    EXPECT_THROW(function->streaming_agg_serialize_to_column(columns, serialized, 1, arena),
                 doris::Exception);
}

} // namespace doris::vectorized
