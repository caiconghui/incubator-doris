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

#include <cstring>
#include <vector>

#include "vec/columns/column.h"
#include "vec/columns/column_nullable.h"
#include "vec/columns/column_string.h"
#include "vec/columns/column_vector.h"
#include "vec/common/arena.h"
#include "vec/common/assert_cast.h"
#include "vec/common/string_ref.h"
#include "vec/core/types.h"

namespace doris::vectorized {
#include "common/compile_check_begin.h"

/// Numbers the distinct values that one scanner reads from a column, in the order in which they appear.
///
/// The dictionary of a string column belongs to a segment, so the same code means something else in the next segment.
/// The numbers of this class are the same for all segments of a tablet. A segment translates its codes with one lookup
/// per dictionary word, and the rows never become strings until the result is built.
class ScanDictionary {
public:
    static constexpr Int32 NULL_ID = -1;

    Int32 insert(const StringRef& value) {
        auto it = _ids.lazy_emplace(value, [&](const auto& ctor) {
            StringRef copy(_arena.insert(value.data, value.size), value.size);
            ctor(copy, static_cast<Int32>(_values.size()));
            _values.push_back(copy);
        });
        return it->second;
    }

    /// Append the numbers of all rows. A column of a type with a fixed length is numbered by its bytes.
    void insert_column(const IColumn& column, PaddedPODArray<Int32>& ids) {
        const auto* nullable = check_and_get_column<ColumnNullable>(column);
        const UInt8* nulls = nullable == nullptr ? nullptr : nullable->get_null_map_data().data();
        const IColumn& values = nullable == nullptr ? column : nullable->get_nested_column();
        if (values.is_column_string()) {
            const auto& strings = assert_cast<const ColumnString&>(values);
            _insert_rows(strings.size(), nulls, ids,
                         [&](size_t row) { return strings.get_data_at(row); });
            return;
        }
        if (values.empty()) {
            return;
        }
        const char* data = values.get_raw_data().data;
        const size_t width = values.get_data_at(0).size;
        const auto insert_values = [&]<typename T>(T) {
            const T* numbers = reinterpret_cast<const T*>(data);
            _insert_rows(values.size(), nulls, ids, [&](size_t row) { return numbers[row]; });
        };
        switch (width) {
        case sizeof(UInt32):
            return insert_values(UInt32 {});
        case sizeof(UInt64):
            return insert_values(UInt64 {});
        default:
            _insert_rows(values.size(), nulls, ids,
                         [&](size_t row) { return StringRef(data + row * width, width); });
        }
    }

    size_t size() const { return _values.size(); }

    const StringRef& get(Int32 id) const { return _values[id]; }

    /// Append the values of the ids to a column of the original type.
    void decode(const Int32* ids, size_t rows, IColumn& to) const {
        auto* nullable = is_column_nullable(to) ? assert_cast<ColumnNullable*>(&to) : nullptr;
        IColumn& values = nullable == nullptr ? to : nullable->get_nested_column();
        if (values.is_column_string()) {
            std::vector<StringRef> strings(rows, StringRef("", 0));
            for (size_t i = 0; i != rows; ++i) {
                if (ids[i] != NULL_ID) {
                    strings[i] = _values[ids[i]];
                }
            }
            values.insert_many_strings(strings.data(), rows);
        } else {
            for (size_t i = 0; i != rows; ++i) {
                if (ids[i] == NULL_ID) {
                    values.insert_default();
                } else {
                    values.insert_data(_values[ids[i]].data, _values[ids[i]].size);
                }
            }
        }
        if (nullable != nullptr) {
            auto& nulls = nullable->get_null_map_data();
            for (size_t i = 0; i != rows; ++i) {
                nulls.push_back(ids[i] == NULL_ID);
            }
        }
    }

    size_t allocated_bytes() const {
        return _arena.size() + _values.capacity() * sizeof(StringRef) +
               _ids.capacity() * sizeof(std::pair<StringRef, Int32>);
    }

private:
    template <typename GetValue>
    void _insert_rows(size_t rows, const UInt8* nulls, PaddedPODArray<Int32>& ids,
                      GetValue&& get_value) {
        const size_t begin = ids.size();
        ids.resize(begin + rows);
        Int32* result = ids.data() + begin;
        // Neighbours are often equal, for example the date in a tablet of a table that is partitioned by it.
        Int32 last_id = NULL_ID;
        decltype(get_value(0)) last {};
        for (size_t i = 0; i != rows; ++i) {
            if (nulls != nullptr && nulls[i]) {
                result[i] = NULL_ID;
                continue;
            }
            auto value = get_value(i);
            if (last_id == NULL_ID || !(value == last)) {
                last = value;
                if constexpr (std::is_same_v<decltype(value), StringRef>) {
                    last_id = insert(value);
                } else {
                    last_id = insert(StringRef(reinterpret_cast<const char*>(&last), sizeof(last)));
                }
            }
            result[i] = last_id;
        }
    }

    Arena _arena;
    std::vector<StringRef> _values;
    phmap::flat_hash_map<StringRef, Int32, StringRefHash> _ids;
};

#include "common/compile_check_end.h"
} // namespace doris::vectorized
