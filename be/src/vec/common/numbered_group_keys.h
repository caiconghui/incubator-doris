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

#include <vector>

#include "vec/columns/column.h"
#include "vec/common/hash_table/hash.h"
#include "vec/common/pod_array.h"
#include "vec/core/types.h"
#include "vec/data_types/data_type.h"
#include "vec/olap/scan_dictionary.h"

namespace doris::vectorized {
#include "common/compile_check_begin.h"

/// Finds the group of a row whose group by columns are given as small numbers.
///
/// The numbers of all columns are packed into one integer. If it has few bits, it is the index of an array, so that a
/// row costs one load. Otherwise it is looked up in a hash table of integers. If the numbers need more than 64 bits,
/// the first columns are packed and numbered on their own, and that number takes their place.
class PackedGroupIndex {
public:
    explicit PackedGroupIndex(size_t num_keys) : _group_keys(num_keys) {}

    /// Set groups[i] to the group of row i. keys[k][i] is the value of column k, -1 for NULL, and is smaller than
    /// cardinalities[k]. Returns the rows that started a new group.
    const std::vector<UInt32>& find_or_insert(const std::vector<const Int32*>& keys,
                                              const std::vector<size_t>& cardinalities, size_t rows,
                                              UInt32* groups);

    size_t size() const { return _num_groups; }

    /// Values of a group by column for all groups.
    const PaddedPODArray<Int32>& group_keys(size_t key) const { return _group_keys[key]; }

    size_t allocated_bytes() const;
    /// Memory that is allocated for a larger hash table when this many groups are added.
    size_t estimate_memory(size_t rows) const;

private:
    static constexpr size_t MAX_ARRAY_BITS = 16;
    static constexpr UInt32 NO_GROUP = UINT32_MAX;

    using Ids = phmap::flat_hash_map<UInt64, UInt32, HashCRC32<UInt64>>;

    /// Columns that are packed into one integer.
    struct Stage {
        size_t first_key;
        std::vector<size_t> shifts;
        Ids ids;
    };

    void _rebuild(const std::vector<size_t>& cardinalities);
    /// Pack the columns of a stage. The result of the previous stage is in groups.
    void _pack(size_t stage, const std::vector<const Int32*>& keys, size_t rows,
               const UInt32* groups);
    void _hash_packed(const Ids& ids, size_t rows);
    /// Load the entry of a later row of the packed rows.
    void _prefetch(const Ids& ids, size_t row, size_t rows) const;
    /// Do all stages but the last one, and pack the last one.
    void _pack_all(const std::vector<const Int32*>& keys, size_t rows, UInt32* groups);

    size_t _num_groups = 0;
    std::vector<PaddedPODArray<Int32>> _group_keys;
    /// The largest number of values that the packed integers have room for.
    std::vector<size_t> _capacities;
    std::vector<Stage> _stages;
    /// Replaces the hash table of the only stage.
    PaddedPODArray<UInt32> _group_of_packed;
    PaddedPODArray<UInt64> _packed;
    PaddedPODArray<size_t> _hashes;
    std::vector<UInt32> _new_rows;
};

/// The groups of an aggregation with several group by columns that have few values each, although there are many groups.
///
/// The usual hash table keeps the values of all columns of a group as one long string, and a row whose group exists is
/// compared with it, wherever it is in memory. Here the values of every column are numbered, which needs small hash
/// tables only, and the group is found by one integer that is made of these numbers.
class NumberedGroupKeys {
public:
    explicit NumberedGroupKeys(size_t num_keys)
            : _dictionaries(num_keys), _ids(num_keys), _groups(num_keys) {}

    static bool is_supported(const DataTypes& types);

    /// Make the groups 0, 1, 2 ... of the rows, which are different from each other. Returns false if a column has more
    /// than max_values values. Then the object is useless.
    bool init(const ColumnRawPtrs& columns, size_t rows, size_t max_values);

    /// Set groups[i] to the group of row i. New groups are numbered in the order of their first rows, which are
    /// returned.
    const std::vector<UInt32>& find_or_insert(const ColumnRawPtrs& columns, size_t rows,
                                              UInt32* groups);

    /// Append the group by columns of consecutive groups.
    void decode(size_t first_group, size_t rows, MutableColumns& columns) const;

    size_t size() const { return _groups.size(); }
    size_t allocated_bytes() const;
    size_t estimate_memory(size_t rows) const { return _groups.estimate_memory(rows); }

private:
    const std::vector<UInt32>& _find_or_insert_ids(size_t rows, UInt32* groups);

    std::vector<ScanDictionary> _dictionaries;
    /// Numbers of the values of the current rows.
    std::vector<PaddedPODArray<Int32>> _ids;
    PackedGroupIndex _groups;
};

#include "common/compile_check_end.h"
} // namespace doris::vectorized
