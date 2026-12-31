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
// This file is copied from
// https://github.com/ClickHouse/ClickHouse/blob/master/src/AggregateFunctions/AggregateFunctionUniq.h
// and modified by Doris

#pragma once

#include <parallel_hashmap/phmap.h>
#include <xxhash.h>

#include <array>
#include <cstring>
#include <memory>
#include <type_traits>
#include <vector>

#include "common/exception.h"
#include "vec/aggregate_functions/aggregate_function.h"
#include "vec/columns/column.h"
#include "vec/columns/column_fixed_length_object.h"
#include "vec/columns/column_vector.h"
#include "vec/common/assert_cast.h"
#include "vec/common/hash_table/hash.h"
#include "vec/common/string_ref.h"
#include "vec/common/uint128.h"
#include "vec/core/types.h"
#include "vec/data_types/data_type_fixed_length_object.h"
#include "vec/data_types/data_type_number.h"
#include "vec/io/io_helper.h"

namespace doris::vectorized {
#include "common/compile_check_begin.h"

class Arena;
class BufferReadable;
class BufferWritable;

/// Key of a column value. Strings are represented by their 128 bit hash, like in multi_distinct_count.
template <PrimitiveType T>
struct LocalDistinctKey {
    static constexpr bool is_string = is_string_type(T);
    using Type = std::conditional_t<is_string, UInt128, typename PrimitiveTypeTraits<T>::CppType>;

    static ALWAYS_INLINE Type hash(const StringRef& value) {
        auto hash_value = XXH_INLINE_XXH128(value.data, value.size, 0);
        return UInt128 {hash_value.high64, hash_value.low64};
    }

    /// Call func(row, key) for all rows.
    template <typename Func>
    static ALWAYS_INLINE void for_each(const IColumn& column, size_t rows, Func&& func) {
        if constexpr (is_string) {
            // The rows are sorted or nearly sorted, so many strings equal the previous one and need no new hash.
            StringRef last;
            Type key {};
            for (size_t i = 0; i != rows; ++i) {
                StringRef value = column.get_data_at(i);
                if (i == 0 || !(value == last)) {
                    key = hash(value);
                    last = value;
                }
                func(i, key);
            }
        } else {
            const auto* data = values(column);
            for (size_t i = 0; i != rows; ++i) {
                func(i, data[i]);
            }
        }
    }

    static ALWAYS_INLINE Type get(const IColumn& column, size_t row) {
        if constexpr (is_string) {
            return hash(column.get_data_at(row));
        } else {
            return values(column)[row];
        }
    }

    static ALWAYS_INLINE const Type* values(const IColumn& column)
        requires(!is_string)
    {
        return assert_cast<const typename PrimitiveTypeTraits<T>::ColumnType&,
                           TypeCheckOnRelease::DISABLE>(column)
                .get_data()
                .data();
    }
};

/// Common part of the count(distinct x) functions that finish in the local aggregate. A value of x never appears in
/// two instances for the same group, so the intermediate result is the count, and merge adds the counts. The planner
/// guarantees it, see LocalDistinctCount in FE.
template <typename Data, typename Derived>
class AggregateFunctionLocalDistinct : public IAggregateFunctionDataHelper<Data, Derived> {
public:
    using IAggregateFunctionDataHelper<Data, Derived>::IAggregateFunctionDataHelper;

    DataTypePtr get_return_type() const override { return std::make_shared<DataTypeInt64>(); }

    void merge(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs,
               Arena&) const override {
        this->data(place).count += this->data(rhs).count;
    }

    void serialize(ConstAggregateDataPtr __restrict place, BufferWritable& buf) const override {
        buf.write_var_uint(this->data(place).count);
    }

    void deserialize(AggregateDataPtr __restrict place, BufferReadable& buf,
                     Arena&) const override {
        buf.read_var_uint(this->data(place).count);
    }

    void insert_result_into(ConstAggregateDataPtr __restrict place, IColumn& to) const override {
        assert_cast<ColumnInt64&>(to).get_data().push_back(this->data(place).count);
    }

    void deserialize_from_column(AggregateDataPtr places, const IColumn& column, Arena&,
                                 size_t num_rows) const override {
        const auto* counts = _counts(column);
        for (size_t i = 0; i != num_rows; ++i) {
            auto* place = places + sizeof(Data) * i;
            this->create(place);
            this->data(place).count = counts[i];
        }
    }

    void serialize_to_column(const std::vector<AggregateDataPtr>& places, size_t offset,
                             MutableColumnPtr& dst, const size_t num_rows) const override {
        auto* counts = _resize_counts(*dst, num_rows);
        for (size_t i = 0; i != num_rows; ++i) {
            counts[i] = this->data(places[i] + offset).count;
        }
    }

    /// Passing rows through without aggregating them loses the values seen before, so the counts would be too high.
    /// The planner never asks for it.
    void streaming_agg_serialize_to_column(const IColumn** columns, MutableColumnPtr& dst,
                                           const size_t num_rows, Arena&) const override {
        throw doris::Exception(ErrorCode::INTERNAL_ERROR,
                               "{} does not support streaming pre-aggregation", this->get_name());
    }

    void deserialize_and_merge_from_column(AggregateDataPtr __restrict place, const IColumn& column,
                                           Arena&) const override {
        const auto* counts = _counts(column);
        for (size_t i = 0; i != column.size(); ++i) {
            this->data(place).count += counts[i];
        }
    }

    void deserialize_and_merge_from_column_range(AggregateDataPtr __restrict place,
                                                 const IColumn& column, size_t begin, size_t end,
                                                 Arena&) const override {
        DCHECK(end < column.size() && begin <= end)
                << ", begin:" << begin << ", end:" << end << ", column.size():" << column.size();
        const auto* counts = _counts(column);
        for (size_t i = begin; i <= end; ++i) {
            this->data(place).count += counts[i];
        }
    }

    void deserialize_and_merge_vec(const AggregateDataPtr* places, size_t offset,
                                   AggregateDataPtr rhs, const IColumn* column, Arena& arena,
                                   const size_t num_rows) const override {
        const auto* counts = _counts(*column);
        for (size_t i = 0; i != num_rows; ++i) {
            this->data(places[i] + offset).count += counts[i];
        }
    }

    void deserialize_and_merge_vec_selected(const AggregateDataPtr* places, size_t offset,
                                            AggregateDataPtr rhs, const IColumn* column,
                                            Arena& arena, const size_t num_rows) const override {
        const auto* counts = _counts(*column);
        for (size_t i = 0; i != num_rows; ++i) {
            if (places[i]) {
                this->data(places[i] + offset).count += counts[i];
            }
        }
    }

    void serialize_without_key_to_column(ConstAggregateDataPtr __restrict place,
                                         IColumn& to) const override {
        size_t old_size = to.size();
        _resize_counts(to, old_size + 1)[old_size] = this->data(place).count;
    }

    MutableColumnPtr create_serialize_column() const override {
        return ColumnFixedLengthObject::create(sizeof(UInt64));
    }

    DataTypePtr get_serialized_type() const override {
        return std::make_shared<DataTypeFixedLengthObject>();
    }

private:
    static const UInt64* _counts(const IColumn& column) {
        return reinterpret_cast<const UInt64*>(
                assert_cast<const ColumnFixedLengthObject&>(column).get_data().data());
    }

    static UInt64* _resize_counts(IColumn& column, size_t rows) {
        auto& col = assert_cast<ColumnFixedLengthObject&>(column);
        DCHECK_EQ(col.item_size(), sizeof(UInt64));
        col.resize(rows);
        return reinterpret_cast<UInt64*>(col.get_data().data());
    }
};

/// State of multi_distinct_count_clustered. All rows of a group with the same value arrive next to each other. So a
/// value is new exactly when it differs from the previous one of the group.
template <PrimitiveType T>
struct AggregateFunctionUniqClusteredData {
    using Key = typename LocalDistinctKey<T>::Type;

    UInt64 count = 0;
    bool has_last = false;
    Key last {};

    ALWAYS_INLINE void add(const Key& key) {
        count += !has_last || !(last == key);
        has_last = true;
        last = key;
    }

    void reset() {
        count = 0;
        has_last = false;
    }
};

/// multi_distinct_count_clustered(x): count(distinct x) for an input that is clustered by x.
template <PrimitiveType T>
class AggregateFunctionUniqClustered final
        : public AggregateFunctionLocalDistinct<AggregateFunctionUniqClusteredData<T>,
                                                AggregateFunctionUniqClustered<T>>,
          UnaryExpression,
          NotNullableAggregateFunction {
public:
    using Data = AggregateFunctionUniqClusteredData<T>;
    using Base = AggregateFunctionLocalDistinct<Data, AggregateFunctionUniqClustered<T>>;
    using Key = typename Data::Key;

    AggregateFunctionUniqClustered(const DataTypes& argument_types_) : Base(argument_types_) {}

    String get_name() const override { return "multi_distinct_count_clustered"; }

    void reset(AggregateDataPtr __restrict place) const override { this->data(place).reset(); }

    void add(AggregateDataPtr __restrict place, const IColumn** columns, ssize_t row_num,
             Arena&) const override {
        this->data(place).add(LocalDistinctKey<T>::get(*columns[0], row_num));
    }

    void add_batch(size_t batch_size, AggregateDataPtr* places, size_t place_offset,
                   const IColumn** columns, Arena&, bool /*agg_many*/) const override {
        LocalDistinctKey<T>::for_each(*columns[0], batch_size, [&](size_t i, const Key& key) {
            this->data(places[i] + place_offset).add(key);
        });
    }

    void add_batch_single_place(size_t batch_size, AggregateDataPtr place, const IColumn** columns,
                                Arena&) const override {
        auto& data = this->data(place);
        if constexpr (LocalDistinctKey<T>::is_string) {
            LocalDistinctKey<T>::for_each(*columns[0], batch_size,
                                          [&](size_t, const Key& key) { data.add(key); });
        } else if (batch_size != 0) {
            const auto* values = LocalDistinctKey<T>::values(*columns[0]);
            data.add(values[0]);
            UInt64 num_changes = 0;
            for (size_t i = 1; i < batch_size; ++i) {
                num_changes += !(values[i] == values[i - 1]);
            }
            data.count += num_changes;
            data.last = values[batch_size - 1];
        }
    }
};

/// State of multi_distinct_count_segmented. All rows of a group with the same value are in one segment, and the
/// segments arrive one after another. So only the values of the current segment have to be remembered.
template <PrimitiveType T>
struct AggregateFunctionUniqSegmentedData {
    using Key = typename LocalDistinctKey<T>::Type;
    static constexpr size_t MAX_INLINE_VALUES = 8;

    UInt64 count = 0;
    UInt128 segment {};
    size_t inline_size = 0;
    std::array<Key, MAX_INLINE_VALUES> inline_values {};
    /// Holds all values of the segment once they do not fit into inline_values.
    std::unique_ptr<phmap::flat_hash_set<Key, HashCRC32<Key>>> values;

    ALWAYS_INLINE void add(const Key& key, const UInt128& row_segment) {
        if (!(segment == row_segment)) {
            segment = row_segment;
            inline_size = 0;
            values.reset();
        }
        if (values) {
            count += values->insert(key).second;
            return;
        }
        for (size_t i = 0; i != inline_size; ++i) {
            if (inline_values[i] == key) {
                return;
            }
        }
        ++count;
        if (inline_size < MAX_INLINE_VALUES) {
            inline_values[inline_size++] = key;
            return;
        }
        values = std::make_unique<phmap::flat_hash_set<Key, HashCRC32<Key>>>(inline_values.begin(),
                                                                             inline_values.end());
        values->insert(key);
    }

    void reset() {
        count = 0;
        inline_size = 0;
        values.reset();
    }
};

/// multi_distinct_count_segmented(x, segment): count(distinct x) for an input that is clustered by segment, where all
/// rows with the same x have the same segment. For example x is an order and segment is the user of the order.
template <PrimitiveType T>
class AggregateFunctionUniqSegmented final
        : public AggregateFunctionLocalDistinct<AggregateFunctionUniqSegmentedData<T>,
                                                AggregateFunctionUniqSegmented<T>>,
          MultiExpression,
          NotNullableAggregateFunction {
public:
    using Data = AggregateFunctionUniqSegmentedData<T>;
    using Base = AggregateFunctionLocalDistinct<Data, AggregateFunctionUniqSegmented<T>>;
    using Key = typename Data::Key;

    AggregateFunctionUniqSegmented(const DataTypes& argument_types_) : Base(argument_types_) {}

    String get_name() const override { return "multi_distinct_count_segmented"; }

    void reset(AggregateDataPtr __restrict place) const override { this->data(place).reset(); }

    void add(AggregateDataPtr __restrict place, const IColumn** columns, ssize_t row_num,
             Arena&) const override {
        this->data(place).add(LocalDistinctKey<T>::get(*columns[0], row_num),
                              _get_segment(*columns[1], row_num));
    }

    void add_batch(size_t batch_size, AggregateDataPtr* places, size_t place_offset,
                   const IColumn** columns, Arena&, bool /*agg_many*/) const override {
        _for_each(columns, batch_size, [&](size_t i, const Key& key, const UInt128& segment) {
            this->data(places[i] + place_offset).add(key, segment);
        });
    }

    void add_batch_single_place(size_t batch_size, AggregateDataPtr place, const IColumn** columns,
                                Arena&) const override {
        auto& data = this->data(place);
        _for_each(columns, batch_size,
                  [&](size_t, const Key& key, const UInt128& segment) { data.add(key, segment); });
    }

private:
    static ALWAYS_INLINE UInt128 _get_segment(const IColumn& column, size_t row) {
        StringRef value = column.get_data_at(row);
        if (value.size <= sizeof(UInt128)) {
            // All values of a fixed length type have the same size, so different values stay different. Short strings
            // are told apart by the hash below.
            if (!column.is_column_string()) {
                UInt128 segment {};
                memcpy(&segment, value.data, value.size);
                return segment;
            }
        }
        return LocalDistinctKey<TYPE_VARCHAR>::hash(value);
    }

    template <typename Func>
    static ALWAYS_INLINE void _for_each(const IColumn** columns, size_t rows, Func&& func) {
        const IColumn& segments = *columns[1];
        StringRef last;
        UInt128 segment {};
        LocalDistinctKey<T>::for_each(*columns[0], rows, [&](size_t i, const Key& key) {
            StringRef value = segments.get_data_at(i);
            if (i == 0 || !(value == last)) {
                segment = _get_segment(segments, i);
                last = value;
            }
            func(i, key, segment);
        });
    }
};

} // namespace doris::vectorized

#include "common/compile_check_end.h"
