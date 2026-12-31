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
#include "vec/core/block.h"

namespace doris::vectorized {
#include "common/compile_check_begin.h"

/// Merge sorted segments into one stream that is sorted by the given columns, for queries that read a whole tablet of
/// a duplicate key table in key order.
///
/// VMergeIterator moves every row through a heap, and the rows of several rowsets even go through three of them. Here
/// the segments of all rowsets are merged at once, and in runs: the segment with the smallest row delivers rows until
/// it passes the smallest row of the other segments. A row costs one comparison, mostly of one integer, and the heap
/// is touched once per run. A run is copied with one call per column.
///
/// Rows with equal keys are all returned, in no particular order. A segment whose keys are above those of all other
/// segments costs nothing extra, because its blocks are handed over without copying them when it is the last one.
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
        for (auto& source : _heap) {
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
        /// Values of the first key column if it is a BIGINT, otherwise nullptr.
        const Int64* first_keys = nullptr;
    };

    /// A range of rows of a source that has to be appended to the output.
    struct Run {
        const Block* block;
        size_t begin;
        size_t rows;
    };

    Status _create_block(Block* block) const;
    /// Load the next block that has rows. rows is 0 at the end of the segment.
    Status _load_block(Source& source);
    int _compare(const Source& left, size_t left_row, const Source& right) const;
    /// Number of rows of source, beginning with the current one, that are not behind the current row of next.
    size_t _run_length(const Source& source, const Source& next, size_t limit) const;
    /// Restore the heap after the first source has moved on.
    void _sift_down();
    void _flush(MutableColumns& columns);

    std::vector<RowwiseIteratorUPtr> _segments;
    const std::vector<uint32_t> _key_columns;
    const SchemaSPtr _output_schema;
    size_t _batch_size = 0;
    /// Binary heap, the source with the smallest current row is the first.
    std::vector<std::unique_ptr<Source>> _heap;
    std::vector<Run> _runs;
};

#include "common/compile_check_end.h"
} // namespace doris::vectorized
