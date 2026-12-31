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

#include "vec/olap/vrun_merge_iterator.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <memory>
#include <random>
#include <string>
#include <tuple>
#include <vector>

#include "olap/schema.h"
#include "olap/tablet_schema.h"
#include "vec/columns/column_nullable.h"
#include "vec/columns/column_vector.h"
#include "vec/core/field.h"

namespace doris::vectorized {

using namespace ErrorCode;

/// first key, second key (-1 is NULL), text
using TestRow = std::tuple<int64_t, int, std::string>;

static SchemaSPtr create_run_merge_schema(FieldType first_key_type) {
    std::vector<TabletColumnPtr> columns;
    int32_t id = 0;
    for (const auto& [type, nullable] :
         std::vector<std::pair<FieldType, bool>> {{first_key_type, false},
                                                  {FieldType::OLAP_FIELD_TYPE_INT, true},
                                                  {FieldType::OLAP_FIELD_TYPE_VARCHAR, false}}) {
        auto column = std::make_shared<TabletColumn>(
                FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE, type, nullable);
        column->set_unique_id(id);
        column->set_frac(0);
        column->set_name("c" + std::to_string(id++));
        columns.push_back(std::move(column));
    }
    return std::make_shared<Schema>(columns, 2);
}

/// Returns its rows in blocks of block_size rows, with some empty blocks in between.
class TestSegment final : public RowwiseIterator {
public:
    TestSegment(SchemaSPtr schema, std::vector<TestRow> rows, size_t block_size)
            : _schema(std::move(schema)), _rows(std::move(rows)), _block_size(block_size) {}

    Status next_batch(Block* block) override {
        if (_next == _rows.size()) {
            return Status::EndOfFile("end");
        }
        if (++_calls % 3 == 0) {
            return Status::OK();
        }
        auto columns = block->mutate_columns();
        for (size_t end = std::min(_rows.size(), _next + _block_size); _next != end; ++_next) {
            const auto& [first, second, text] = _rows[_next];
            columns[0]->insert_data(reinterpret_cast<const char*>(&first), sizeof(first));
            if (second == -1) {
                columns[1]->insert_default();
            } else {
                columns[1]->insert(Field::create_field<TYPE_INT>(second));
            }
            columns[2]->insert_data(text.data(), text.size());
        }
        block->set_columns(std::move(columns));
        return Status::OK();
    }

    const Schema& schema() const override { return *_schema; }

private:
    SchemaSPtr _schema;
    std::vector<TestRow> _rows;
    size_t _block_size;
    size_t _next = 0;
    size_t _calls = 0;
};

static std::vector<TestRow> merge_runs(const std::vector<std::vector<TestRow>>& segments,
                                       FieldType first_key_type, std::vector<uint32_t> key_columns,
                                       int batch_size, size_t output_columns = 3,
                                       std::set<ColumnId> filter_only_columns = {}) {
    auto schema = create_run_merge_schema(first_key_type);
    std::vector<RowwiseIteratorUPtr> inputs;
    for (size_t i = 0; i != segments.size(); ++i) {
        inputs.push_back(std::make_unique<TestSegment>(schema, segments[i], 5 + i));
    }
    VRunMergeIterator iterator(std::move(inputs), key_columns, schema);
    StorageReadOptions options;
    options.block_row_max = batch_size;
    options.filter_only_columns = std::move(filter_only_columns);
    EXPECT_TRUE(iterator.init(options).ok());
    std::vector<TestRow> result;
    Block block;
    for (ColumnId column_id = 0; column_id != output_columns; ++column_id) {
        auto type = Schema::get_data_type_ptr(*schema->column(column_id));
        block.insert({type->create_column(), type, schema->column(column_id)->name()});
    }
    while (true) {
        block.clear_column_data();
        Status status = iterator.next_batch(&block);
        if (status.is<END_OF_FILE>()) {
            return result;
        }
        EXPECT_TRUE(status.ok()) << status;
        EXPECT_GT(block.rows(), 0);
        for (size_t i = 0; i != block.rows(); ++i) {
            int64_t first = 0;
            auto first_data = block.get_by_position(0).column->get_data_at(i);
            memcpy(&first, first_data.data, first_data.size);
            const auto& second =
                    assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
            result.emplace_back(
                    first,
                    second.is_null_at(i)
                            ? -1
                            : assert_cast<const ColumnInt32&>(second.get_nested_column())
                                      .get_data()[i],
                    output_columns == 2
                            ? ""
                            : block.get_by_position(2).column->get_data_at(i).to_string());
        }
    }
}

TEST(VRunMergeIteratorTest, overlapping_segments) {
    for (int seed = 0; seed != 20; ++seed) {
        std::mt19937 random(seed);
        // 1 to 6 segments. Some have no rows, and the first keys repeat within and across the segments.
        std::vector<std::vector<TestRow>> segments(1 + random() % 6);
        std::vector<TestRow> expected;
        for (size_t i = 0; i != segments.size(); ++i) {
            size_t rows = random() % 4 == 0 ? 0 : random() % 200;
            for (size_t row = 0; row != rows; ++row) {
                segments[i].emplace_back(random() % 30, static_cast<int>(random() % 5) - 1,
                                         "text" + std::to_string(random() % 1000));
            }
            std::ranges::sort(segments[i]);
            expected.insert(expected.end(), segments[i].begin(), segments[i].end());
        }
        std::ranges::sort(expected);
        for (int batch_size : {1, 7, 4064}) {
            // A DATETIMEV2 has 8 bytes too, but is not compared by the fast path for BIGINT.
            for (auto type :
                 {FieldType::OLAP_FIELD_TYPE_BIGINT, FieldType::OLAP_FIELD_TYPE_DATETIMEV2}) {
                auto by_two = merge_runs(segments, type, {0, 1}, batch_size);
                EXPECT_TRUE(std::ranges::is_sorted(by_two, {}, [](const TestRow& row) {
                    return std::pair {std::get<0>(row), std::get<1>(row)};
                }));
                std::ranges::sort(by_two);
                EXPECT_EQ(expected, by_two);

                auto by_one = merge_runs(segments, type, {0}, batch_size);
                EXPECT_TRUE(std::ranges::is_sorted(
                        by_one, {}, [](const TestRow& row) { return std::get<0>(row); }));
                std::ranges::sort(by_one);
                EXPECT_EQ(expected, by_one);
            }
        }
    }
}

TEST(VRunMergeIteratorTest, disjoint_segments) {
    std::vector<std::vector<TestRow>> segments(3);
    std::vector<TestRow> expected;
    for (int i = 0; i != 90; ++i) {
        // The segments do not arrive in key order.
        segments[(i / 30 + 1) % 3].emplace_back(i, 0, "x");
        expected.emplace_back(i, 0, "x");
    }
    EXPECT_EQ(expected, merge_runs(segments, FieldType::OLAP_FIELD_TYPE_BIGINT, {0, 1}, 50));
}

/// The query needs the order of the last column, but not its values.
TEST(VRunMergeIteratorTest, compared_column_is_not_in_output) {
    std::vector<std::vector<TestRow>> segments(3);
    std::vector<TestRow> expected;
    for (int i = 0; i != 90; ++i) {
        // The last segment ends alone, so that whole blocks are handed over too.
        segments[i < 40 ? i % 3 : 2].emplace_back(7, i, std::to_string(100 + i));
        expected.emplace_back(7, i, "");
    }
    for (int batch_size : {1, 7, 4064}) {
        EXPECT_EQ(expected,
                  merge_runs(segments, FieldType::OLAP_FIELD_TYPE_BIGINT, {2}, batch_size, 2));
    }
}

TEST(VRunMergeIteratorTest, filter_only_column) {
    const std::vector<std::vector<TestRow>> segments {{{1, 1, "a"}, {1, 3, "b"}, {4, 1, "c"}},
                                                      {{1, 2, "d"}, {5, 1, "e"}}};
    // The rows are in the same order, but the merged values of the column are not filled.
    const auto rows = merge_runs(segments, FieldType::OLAP_FIELD_TYPE_BIGINT, {0, 1}, 4, 3, {2});
    ASSERT_EQ(rows.size(), 5);
    for (size_t i = 0; i != rows.size(); ++i) {
        const std::vector<std::pair<int64_t, int>> expected {
                {1, 1}, {1, 2}, {1, 3}, {4, 1}, {5, 1}};
        EXPECT_EQ(std::get<0>(rows[i]), expected[i].first);
        EXPECT_EQ(std::get<1>(rows[i]), expected[i].second);
    }
    EXPECT_EQ(std::get<2>(rows[0]), "");
}

TEST(VRunMergeIteratorTest, no_rows) {
    EXPECT_TRUE(merge_runs({}, FieldType::OLAP_FIELD_TYPE_BIGINT, {0}, 10).empty());
    EXPECT_TRUE(merge_runs({{}, {}}, FieldType::OLAP_FIELD_TYPE_BIGINT, {0}, 10).empty());
}

} // namespace doris::vectorized
