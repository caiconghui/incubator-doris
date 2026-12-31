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

#include <memory>
#include <vector>

#include "common/status.h"
#include "olap/iterators.h"
#include "olap/schema.h"
#include "vec/common/pod_array.h"
#include "vec/core/block.h"

namespace doris::vectorized {
#include "common/compile_check_begin.h"

/// Merge sorted segments into one stream that is sorted by the given columns, for queries that read a whole tablet of
/// a duplicate key table in key order.
///
/// VMergeIterator moves every row through a heap, and the rows of several rowsets even go through three of them. If the
/// rows of a user are spread over all segments, the next row is hardly predictable, and a heap costs several branch
/// misses per row. Here the segments of all rowsets are merged in slices: every step takes a few hundred rows of each
/// segment, computes the order of all of them by merging lists of row numbers without branches, and then copies column
/// by column.
///
/// Rows with equal keys are all returned, in no particular order. While the keys of a segment do not overlap those of
/// other segments, its blocks are handed over without copying them.
class VRunMergeIterator final : public RowwiseIterator {
public:
    /// key_columns: positions of the sort columns in the schema. The blocks of next_batch may lack the last columns of
    /// the schema, which are only compared then.
    VRunMergeIterator(std::vector<RowwiseIteratorUPtr>&& segments,
                      const std::vector<uint32_t>& key_columns, SchemaSPtr output_schema)
            : _segments(std::move(segments)),
              _key_columns(key_columns),
              _output_schema(std::move(output_schema)) {}

    Status init(const StorageReadOptions& options) override;

    Status next_batch(Block* block) override;

    const Schema& schema() const override { return *_output_schema; }

    void update_profile(RuntimeProfile* profile) override {
        for (auto& source : _sources) {
            source->segment->update_profile(profile);
        }
    }

private:
    /// Current block of a segment.
    struct Source {
        RowwiseIteratorUPtr segment;
        Block block;
        size_t row = 0;
        size_t rows = 0;
        /// Values of the leading key columns that are BIGINT.
        std::vector<const Int64*> int_keys;
    };

    /// The rows of a source that are merged next.
    struct Slice {
        Source* source;
        size_t rows;
        /// Position of the first row if the rows of all slices are numbered one after another.
        size_t begin;
    };

    /// Merges two sorted lists of row numbers.
    struct MergeTask {
        const UInt32* left;
        const UInt32* left_end;
        const UInt32* right;
        const UInt32* right_end;
        UInt32* result;
    };

    /// A step of a merge has to wait for the comparison of the step before. So several independent merges take their
    /// steps in turns, which the CPU executes at the same time.
    static constexpr size_t NUM_MERGE_LANES = 4;

    template <typename Less>
    static void _merge(MergeTask& task, const Less& less);
    template <typename Less>
    static void _merge_lanes(MergeTask* tasks, const Less& less);

    Status _create_block(Block* block) const;
    /// Load the next block that has rows. rows is 0 at the end of the segment.
    Status _load_block(Source& source);
    int _compare(const Source& left, size_t left_row, const Source& right, size_t right_row) const;
    /// Choose the rows of all sources that are merged next, about max_rows in total. They are not behind any row that
    /// is left out.
    void _choose_slices(size_t max_rows);
    /// Set _order to the numbers of the rows of the slices in the order of the key.
    void _merge_slices();
    template <typename Less>
    void _merge_slices(const Less& less);
    /// Append the merge of two neighboring parts of _order to _merge_tasks. It is split into num_tasks tasks.
    template <typename Less>
    void _add_merge_tasks(size_t begin, size_t middle, size_t end, size_t num_tasks,
                          const Less& less);
    /// Append the rows of the slices to the output and move the sources on.
    void _append_slices(MutableColumns& columns);
    template <size_t value_size>
    void _append_values(IColumn& column, size_t position) const;
    void _append_objects(IColumn& column, size_t position) const;
    /// Load new blocks for the sources without rows, and drop those at their end.
    Status _refill();

    std::vector<RowwiseIteratorUPtr> _segments;
    const std::vector<uint32_t> _key_columns;
    const SchemaSPtr _output_schema;
    size_t _batch_size = 0;
    /// Positions of the columns that the segments return as numbers of a dictionary.
    std::vector<size_t> _dictionary_columns;
    /// By the position in the block, 0 if the size is not fixed.
    std::vector<size_t> _value_sizes;
    /// By the position in the block. Nobody reads the values of these columns.
    std::vector<bool> _is_filter_only;
    std::vector<std::unique_ptr<Source>> _sources;

    std::vector<Slice> _slices;
    size_t _slice_rows = 0;
    /// The leading BIGINT keys of the rows of all slices.
    std::vector<PaddedPODArray<Int64>> _int_keys;
    PaddedPODArray<UInt32> _order;
    PaddedPODArray<UInt32> _merge_buffer;
    std::vector<MergeTask> _merge_tasks;
    /// The place of each row in _order.
    PaddedPODArray<UInt32> _ranks;
};

#include "common/compile_check_end.h"
} // namespace doris::vectorized
