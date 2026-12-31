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

#include "vec/common/numbered_group_keys.h"

#include <gtest/gtest.h>

#include <map>
#include <random>
#include <string>
#include <vector>

#include "vec/columns/column_nullable.h"
#include "vec/data_types/data_type_array.h"
#include "vec/data_types/data_type_date_or_datetime_v2.h"
#include "vec/data_types/data_type_decimal.h"
#include "vec/data_types/data_type_nullable.h"
#include "vec/data_types/data_type_number.h"
#include "vec/data_types/data_type_string.h"

namespace doris::vectorized {

/// Finds the groups of random rows in batches, and compares them with a map.
static void check_groups(size_t num_keys, size_t num_batches, size_t cardinality_growth) {
    constexpr size_t ROWS = 1000;
    std::mt19937_64 random(num_keys * 31 + cardinality_growth);
    PackedGroupIndex index(num_keys);
    std::map<std::vector<Int32>, UInt32> expected;
    std::vector<std::vector<Int32>> expected_groups;
    size_t num_new_rows = 0;
    for (size_t batch = 1; batch <= num_batches; ++batch) {
        // The first column has one value only, like the partition column of a tablet.
        std::vector<size_t> cardinalities(num_keys, batch * cardinality_growth);
        if (num_keys > 1) {
            cardinalities[0] = 1;
        }
        // Few different rows, so that the groups repeat even with many columns.
        std::vector<std::vector<Int32>> rows(ROWS / 4, std::vector<Int32>(num_keys));
        for (auto& row : rows) {
            for (size_t key = 0; key != num_keys; ++key) {
                row[key] = static_cast<Int32>(random() % (cardinalities[key] + 1)) - 1;
            }
        }
        std::vector<std::vector<Int32>> columns(num_keys, std::vector<Int32>(ROWS));
        std::vector<UInt32> expected_ids(ROWS);
        for (size_t i = 0; i != ROWS; ++i) {
            const auto& row = rows[random() % rows.size()];
            for (size_t key = 0; key != num_keys; ++key) {
                columns[key][i] = row[key];
            }
            auto [it, inserted] = expected.emplace(row, static_cast<UInt32>(expected.size()));
            if (inserted) {
                expected_groups.push_back(row);
            }
            expected_ids[i] = it->second;
        }
        std::vector<const Int32*> keys;
        for (const auto& column : columns) {
            keys.push_back(column.data());
        }
        std::vector<UInt32> groups(ROWS);
        num_new_rows += index.find_or_insert(keys, cardinalities, ROWS, groups.data()).size();
        ASSERT_EQ(groups, expected_ids) << "batch " << batch;
        ASSERT_EQ(index.size(), expected.size());
        ASSERT_EQ(num_new_rows, expected.size());
    }
    for (size_t group = 0; group != expected_groups.size(); ++group) {
        for (size_t key = 0; key != num_keys; ++key) {
            ASSERT_EQ(index.group_keys(key)[group], expected_groups[group][key]);
        }
    }
}

TEST(PackedGroupIndexTest, no_key) {
    PackedGroupIndex index(0);
    std::vector<UInt32> groups(3, 7);
    EXPECT_EQ(index.find_or_insert({}, {}, 3, groups.data()).size(), 1);
    EXPECT_EQ(groups, std::vector<UInt32>({0, 0, 0}));
    EXPECT_EQ(index.find_or_insert({}, {}, 3, groups.data()).size(), 0);
    EXPECT_EQ(index.size(), 1);
}

TEST(PackedGroupIndexTest, array) {
    check_groups(1, 5, 1);
    check_groups(3, 4, 10);
}

TEST(PackedGroupIndexTest, hash_table) {
    // The first batches fit into the array.
    check_groups(3, 20, 40);
    check_groups(5, 5, 500);
}

TEST(PackedGroupIndexTest, more_than_64_bits) {
    check_groups(20, 10, 20);
    check_groups(40, 5, 1000);
}

TEST(NumberedGroupKeysTest, supported_types) {
    const auto string = std::make_shared<DataTypeString>();
    EXPECT_TRUE(NumberedGroupKeys::is_supported(
            {string, make_nullable(string), std::make_shared<DataTypeInt8>(),
             std::make_shared<DataTypeFloat64>(), std::make_shared<DataTypeDateV2>(),
             std::make_shared<DataTypeDecimal128>(20, 2)}));
    EXPECT_FALSE(
            NumberedGroupKeys::is_supported({string, std::make_shared<DataTypeArray>(string)}));
}

/// The rows are (a nullable string, a number, a string).
static MutableColumns make_keys(size_t begin, size_t end, size_t num_values) {
    MutableColumns columns;
    columns.push_back(make_nullable(std::make_shared<DataTypeString>())->create_column());
    columns.push_back(ColumnInt64::create());
    columns.push_back(ColumnString::create());
    for (size_t i = begin; i != end; ++i) {
        const std::string first = std::to_string(i % num_values);
        columns[0]->insert_data(i % num_values == 3 ? nullptr : first.data(), first.size());
        const Int64 second = static_cast<Int64>(i / num_values % num_values) - 2;
        columns[1]->insert_data(reinterpret_cast<const char*>(&second), sizeof(second));
        const std::string third(i / num_values / num_values, 'x');
        columns[2]->insert_data(third.data(), third.size());
    }
    return columns;
}

static ColumnRawPtrs raw_columns(const MutableColumns& columns) {
    ColumnRawPtrs result;
    for (const auto& column : columns) {
        result.push_back(column.get());
    }
    return result;
}

TEST(NumberedGroupKeysTest, find_and_decode) {
    // Every row is another group.
    constexpr size_t NUM_GROUPS = 20000;
    const auto all = make_keys(0, NUM_GROUPS, 100);
    NumberedGroupKeys groups(3);
    const auto first = make_keys(0, 5000, 100);
    ASSERT_TRUE(groups.init(raw_columns(first), 5000, 100));
    ASSERT_EQ(groups.size(), 5000);

    // Half of the rows are known.
    std::vector<UInt32> ids(10000);
    const auto second = make_keys(2000, 12000, 100);
    const auto& new_rows = groups.find_or_insert(raw_columns(second), 10000, ids.data());
    ASSERT_EQ(new_rows.size(), 7000);
    EXPECT_EQ(new_rows[0], 3000);
    for (size_t row = 0; row != 10000; ++row) {
        ASSERT_EQ(ids[row], row + 2000);
    }
    const auto third = make_keys(12000, NUM_GROUPS, 100);
    groups.find_or_insert(raw_columns(third), NUM_GROUPS - 12000, ids.data());
    ASSERT_EQ(groups.size(), NUM_GROUPS);
    EXPECT_GT(groups.allocated_bytes(), NUM_GROUPS * sizeof(UInt64));
    EXPECT_GT(groups.estimate_memory(100000), 0);

    auto decoded = make_keys(0, 0, 100);
    groups.decode(0, 777, decoded);
    groups.decode(777, NUM_GROUPS - 777, decoded);
    for (size_t key = 0; key != 3; ++key) {
        ASSERT_EQ(decoded[key]->size(), NUM_GROUPS);
        for (size_t row = 0; row != NUM_GROUPS; ++row) {
            ASSERT_EQ(decoded[key]->compare_at(row, row, *all[key], -1), 0) << key << " " << row;
        }
    }
}

TEST(NumberedGroupKeysTest, too_many_values) {
    NumberedGroupKeys groups(3);
    const auto columns = make_keys(0, 5000, 101);
    EXPECT_FALSE(groups.init(raw_columns(columns), 5000, 99));
}

} // namespace doris::vectorized
