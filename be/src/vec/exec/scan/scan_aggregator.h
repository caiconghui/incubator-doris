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

#include <functional>
#include <map>
#include <memory>
#include <set>
#include <vector>

#include "common/status.h"
#include "vec/aggregate_functions/aggregate_function.h"
#include "vec/common/arena.h"
#include "vec/common/hash_table/hash.h"
#include "vec/common/pod_array.h"
#include "vec/core/block.h"
#include "vec/exprs/vexpr_fwd.h"
#include "vec/olap/scan_dictionary.h"

namespace doris {
class RuntimeState;

namespace vectorized {
#include "common/compile_check_begin.h"
class AggFnEvaluator;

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

private:
    static constexpr size_t MAX_ARRAY_BITS = 16;
    static constexpr UInt32 NO_GROUP = UINT32_MAX;

    /// Columns that are packed into one integer.
    struct Stage {
        size_t first_key;
        std::vector<size_t> shifts;
        phmap::flat_hash_map<UInt64, UInt32, HashCRC32<UInt64>> ids;
    };

    void _rebuild(const std::vector<size_t>& cardinalities);
    /// Pack the columns of a stage. The result of the previous stage is in groups.
    void _pack(size_t stage, const std::vector<const Int32*>& keys, size_t rows,
               const UInt32* groups);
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
    std::vector<UInt32> _new_rows;
};

/// What the aggregation above a scan computes.
struct ScanAggregation {
    VExprContextSPtrs key_exprs;
    std::vector<AggFnEvaluator*> functions;
    std::vector<size_t> state_offsets;
    size_t state_size = 0;
    size_t state_alignment = 1;
};

/// The first phase of an aggregation inside a scanner.
///
/// A scan without it builds the strings of the group by columns for every row, copies all columns into a block for the
/// aggregation, and the aggregation hashes the strings again. Here the group by columns stay dictionary codes, and the
/// rows are aggregated where they were decoded. The scanner returns one row per group, with the group by columns
/// followed by the serialized states, and the aggregation above merges them.
class ScanAggregator {
public:
    ScanAggregator(std::shared_ptr<const ScanAggregation> aggregation, RuntimeState* state)
            : _aggregation(std::move(aggregation)),
              _state(state),
              _groups(_aggregation->key_exprs.size()) {}
    ~ScanAggregator();

    /// Whether the aggregation is worth it for these functions. States that grow with the number of values would be
    /// built twice.
    static bool is_supported(const ScanAggregation& aggregation);

    /// projections: the expressions that make the input of the aggregation from the columns of the scan.
    /// can_use_dictionary: whether nothing else reads the strings of this column of the scan.
    Status init(const VExprContextSPtrs& projections,
                const std::vector<VExprContextSPtrs>& intermediate_projections,
                const std::function<bool(int)>& can_use_dictionary);

    /// Columns of the scan that must arrive as ColumnInt32 with the numbers of the dictionary.
    const std::map<int, std::unique_ptr<ScanDictionary>>& dictionaries() const {
        return _dictionaries;
    }

    /// All columns of the scan that the aggregation reads.
    std::set<int> input_columns() const;

    /// Turn the numbers back into strings, for an expression that arrived late.
    void decode_dictionary_columns(Block& block) const;

    Status add(const Block& block);

    /// Give the block the columns of the result, without rows.
    void init_output(Block& block) const;
    Status get_output(Block& block, size_t max_rows, bool* eos);

private:
    struct Key {
        VExprContextSPtr expr;
        /// Column of the scan if it arrives as numbers, otherwise the values are numbered in values.
        int dictionary_column = -1;
        std::unique_ptr<ScanDictionary> values;
        PaddedPODArray<Int32> ids;
    };

    struct Function {
        AggregateFunctionPtr function;
        size_t offset = 0;
        VExprContextSPtrs arguments;
        /// Only for any_value of a column that arrives as numbers. The first number of each group is remembered.
        int dictionary_column = -1;
        PaddedPODArray<Int32> first_ids;
    };

    /// The column of the scan that the expression returns unchanged, or -1.
    int _source_column(const VExprContextSPtr& expr) const;
    Status _project(const Block& block);
    const Int32* _get_ids(const Block& block, int column, PaddedPODArray<Int32>& buffer) const;
    void _create_state();
    void _destroy_states();

    const std::shared_ptr<const ScanAggregation> _aggregation;
    RuntimeState* const _state;

    VExprContextSPtrs _projections;
    std::vector<VExprContextSPtrs> _intermediate_projections;
    std::vector<bool> _is_projection_needed;
    Block _projected;

    std::map<int, std::unique_ptr<ScanDictionary>> _dictionaries;
    std::vector<Key> _keys;
    std::vector<Function> _functions;

    PackedGroupIndex _groups;
    Arena _arena;
    /// States of the groups.
    std::vector<AggregateDataPtr> _states;
    PaddedPODArray<UInt32> _row_groups;
    PaddedPODArray<AggregateDataPtr> _places;
    size_t _num_returned = 0;
};

#include "common/compile_check_end.h"
} // namespace vectorized
} // namespace doris
