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

#pragma once

#include <parallel_hashmap/phmap.h>

#include <cstdint>
#include <memory>
#include <vector>

#include "vec/aggregate_functions/aggregate_function.h"
#include "vec/columns/column.h"
#include "vec/columns/column_string.h"
#include "vec/common/arena.h"
#include "vec/common/assert_cast.h"
#include "vec/common/distinct_scopes.h"
#include "vec/common/string_ref.h"
#include "vec/core/types.h"
#include "vec/data_types/data_type_string.h"

namespace doris::vectorized {
#include "common/compile_check_begin.h"

/// The different rows that the current partition has shown. A value is replaced by its position in the list of the
/// values of its column, so rows are compared as arrays of integers.
class DistinctScopesData {
public:
    void init(size_t dimensions) {
        if (_values.empty()) {
            _values.resize(dimensions);
            _row.resize(dimensions);
        }
    }

    void reset() {
        for (auto& values : _values) {
            values.clear();
        }
        _rows.clear();
        _scopes.clear();
        _arena.clear();
    }

    void add(const IColumn** columns, size_t row) {
        const size_t dimensions = _row.size();
        for (size_t i = 0; i != dimensions; ++i) {
            _row[i] = columns[i]->is_null_at(row)
                              ? NULL_CODE
                              : _values[i].code(columns[i]->get_data_at(row), _arena);
        }
        _scopes.clear();
        const uint64_t all = DistinctScopes::all(static_cast<int>(dimensions));
        // The latest rows are the most similar ones.
        for (size_t end = _rows.size(); end != 0; end -= dimensions) {
            const uint64_t set = _equal_columns(&_rows[end - dimensions]);
            DistinctScopes::add(_scopes, set);
            if (set == all) {
                // The later rows find everything about this row in the earlier one.
                return;
            }
        }
        _rows.insert(_rows.end(), _row.begin(), _row.end());
    }

    void write(ColumnString& to) const {
        const int width = DistinctScopes::width(static_cast<int>(_row.size()));
        std::vector<uint64_t> scopes = _scopes;
        // The same sets get the same string.
        std::ranges::sort(scopes);
        std::string result(scopes.size() * width, '\0');
        for (size_t i = 0; i != scopes.size(); ++i) {
            DistinctScopes::encode(scopes[i], width, &result[i * width]);
        }
        to.insert_data(result.data(), result.size());
    }

private:
    static constexpr uint32_t NULL_CODE = 0;

    class Values {
    public:
        uint32_t code(const StringRef& value, Arena& arena) {
            if (_last != NULL_CODE && _list[_last - 1] == value) {
                return _last;
            }
            if (_list.size() <= SMALL) {
                for (size_t i = 0; i != _list.size(); ++i) {
                    if (_list[i] == value) {
                        return _last = static_cast<uint32_t>(i + 1);
                    }
                }
            } else if (auto it = _index.find(value); it != _index.end()) {
                return _last = it->second;
            }
            StringRef copy = value.size == 0
                                     ? StringRef("", 0)
                                     : StringRef(arena.insert(value.data, value.size), value.size);
            _list.push_back(copy);
            _last = static_cast<uint32_t>(_list.size());
            if (_list.size() == SMALL + 1) {
                for (size_t i = 0; i != _list.size(); ++i) {
                    _index.emplace(_list[i], static_cast<uint32_t>(i + 1));
                }
            } else if (_list.size() > SMALL) {
                _index.emplace(copy, _last);
            }
            return _last;
        }

        void clear() {
            if (_list.size() > SMALL) {
                _index.clear();
            }
            _list.clear();
            _last = NULL_CODE;
        }

    private:
        static constexpr size_t SMALL = 16;
        std::vector<StringRef> _list;
        phmap::flat_hash_map<StringRef, uint32_t, StringRefHash> _index;
        uint32_t _last = NULL_CODE;
    };

    uint64_t _equal_columns(const uint32_t* other) const {
        uint64_t set = 0;
        for (size_t i = 0; i != _row.size(); ++i) {
            set |= static_cast<uint64_t>(_row[i] == other[i]) << i;
        }
        return set;
    }

    std::vector<Values> _values;
    std::vector<uint32_t> _row;
    std::vector<uint32_t> _rows;
    std::vector<uint64_t> _scopes;
    Arena _arena;
};

/// distinct_scopes(d1, ..., dn) over (partition by day, x order by ...) computes the scopes that turn
/// count(distinct x) into a sum, see DistinctScopes.
class WindowFunctionDistinctScopes final
        : public IAggregateFunctionDataHelper<DistinctScopesData, WindowFunctionDistinctScopes> {
public:
    WindowFunctionDistinctScopes(const DataTypes& argument_types_)
            : IAggregateFunctionDataHelper(argument_types_) {}

    String get_name() const override { return "distinct_scopes"; }

    DataTypePtr get_return_type() const override { return std::make_shared<DataTypeString>(); }

    void create(AggregateDataPtr __restrict place) const override {
        new (place) DistinctScopesData();
        data(place).init(argument_types.size());
    }

    void add(AggregateDataPtr place, const IColumn** columns, ssize_t row, Arena&) const override {
        data(place).add(columns, row);
    }

    /// The frame is always from the first row of the partition to the current row, and the rows are passed one by one.
    void add_range_single_place(int64_t partition_start, int64_t partition_end, int64_t frame_start,
                                int64_t frame_end, AggregateDataPtr place, const IColumn** columns,
                                Arena&, UInt8*, UInt8*) const override {
        for (int64_t row = frame_start; row < frame_end; ++row) {
            data(place).add(columns, row);
        }
    }

    void reset(AggregateDataPtr place) const override { data(place).reset(); }

    void insert_result_into(ConstAggregateDataPtr place, IColumn& to) const override {
        data(place).write(assert_cast<ColumnString&>(to));
    }

    void merge(AggregateDataPtr place, ConstAggregateDataPtr rhs, Arena&) const override {
        throw doris::Exception(ErrorCode::NOT_IMPLEMENTED_ERROR,
                               "distinct_scopes is only a window function");
    }
    void serialize(ConstAggregateDataPtr place, BufferWritable& buf) const override {
        throw doris::Exception(ErrorCode::NOT_IMPLEMENTED_ERROR,
                               "distinct_scopes is only a window function");
    }
    void deserialize(AggregateDataPtr place, BufferReadable& buf, Arena&) const override {
        throw doris::Exception(ErrorCode::NOT_IMPLEMENTED_ERROR,
                               "distinct_scopes is only a window function");
    }
};

#include "common/compile_check_end.h"
} // namespace doris::vectorized
