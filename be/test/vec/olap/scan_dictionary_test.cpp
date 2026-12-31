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

#include "vec/olap/scan_dictionary.h"

#include <gtest/gtest.h>

#include <string>
#include <vector>

#include "vec/columns/column_decimal.h"
#include "vec/columns/column_nullable.h"
#include "vec/columns/column_string.h"
#include "vec/columns/column_vector.h"

namespace doris::vectorized {

TEST(ScanDictionaryTest, strings) {
    ScanDictionary dictionary;
    auto column = ColumnString::create();
    auto nulls = ColumnUInt8::create();
    const std::vector<std::string> values {"b", "b", "", "a", "NULL", "b", "a", "NULL"};
    for (const auto& value : values) {
        nulls->insert_value(value == "NULL");
        column->insert_data(value.data(), value.size());
    }
    PaddedPODArray<Int32> ids;
    dictionary.insert_column(*column, ids);
    EXPECT_EQ(std::vector<Int32>(ids.begin(), ids.end()),
              std::vector<Int32>({0, 0, 1, 2, 3, 0, 2, 3}));

    // Another column of the same dictionary, with NULL
    auto nullable = ColumnNullable::create(column->get_ptr(), nulls->get_ptr());
    ids.clear();
    dictionary.insert_column(*nullable, ids);
    EXPECT_EQ(std::vector<Int32>(ids.begin(), ids.end()),
              std::vector<Int32>({0, 0, 1, 2, -1, 0, 2, -1}));
    EXPECT_EQ(dictionary.size(), 4);
    EXPECT_EQ(dictionary.insert(StringRef("a", 1)), 2);

    auto decoded = nullable->clone_empty();
    dictionary.decode(ids.data(), ids.size(), *decoded);
    ASSERT_EQ(decoded->size(), nullable->size());
    for (size_t i = 0; i != ids.size(); ++i) {
        EXPECT_EQ(decoded->compare_at(i, i, *nullable, -1), 0) << i;
    }
}

template <typename Column, typename Value>
static void check_fixed_length(MutableColumnPtr column, const std::vector<Value>& values) {
    for (const auto& value : values) {
        assert_cast<Column&>(*column).insert_value(value);
    }
    ScanDictionary dictionary;
    PaddedPODArray<Int32> ids;
    dictionary.insert_column(*column, ids);
    ASSERT_EQ(ids.size(), values.size());
    for (size_t i = 0; i != values.size(); ++i) {
        for (size_t j = 0; j != values.size(); ++j) {
            EXPECT_EQ(ids[i] == ids[j], values[i] == values[j]);
        }
    }
    auto decoded = column->clone_empty();
    dictionary.decode(ids.data(), ids.size(), *decoded);
    for (size_t i = 0; i != ids.size(); ++i) {
        EXPECT_EQ(decoded->compare_at(i, i, *column, -1), 0) << i;
    }
}

TEST(ScanDictionaryTest, fixed_length_types) {
    check_fixed_length<ColumnInt8, Int8>(ColumnInt8::create(), {1, 1, -1, 0, 1});
    check_fixed_length<ColumnInt16, Int16>(ColumnInt16::create(), {300, 1, -1, 300});
    check_fixed_length<ColumnInt32, Int32>(ColumnInt32::create(), {0, 0, 70000, -1});
    check_fixed_length<ColumnInt64, Int64>(ColumnInt64::create(), {1, 1L << 40, 1, 1L << 40});
    check_fixed_length<ColumnDecimal128V3, Decimal128V3>(
            ColumnDecimal128V3::create(0, 2),
            {Decimal128V3(1), Decimal128V3(1), Decimal128V3(-5), Decimal128V3(1)});

    ScanDictionary dictionary;
    PaddedPODArray<Int32> ids;
    dictionary.insert_column(*ColumnInt32::create(), ids);
    EXPECT_TRUE(ids.empty());
}

} // namespace doris::vectorized
