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

#include <algorithm>
#include <utility>

#include "vec/columns/column_vector.h"
#include "vec/common/assert_cast.h"

namespace doris::vectorized {
#include "common/compile_check_begin.h"
using namespace ErrorCode;

Status VRunMergeIterator::init(const StorageReadOptions& options) {
    _batch_size = options.block_row_max;
    for (auto& segment : _segments) {
        auto source = std::make_unique<Source>();
        source->segment = std::move(segment);
        RETURN_IF_ERROR(_create_block(&source->block));
        RETURN_IF_ERROR(_load_block(*source));
        if (source->rows > 0) {
            _heap.push_back(std::move(source));
        }
    }
    _segments.clear();
    std::ranges::sort(_heap, [this](const auto& left, const auto& right) {
        return _compare(*left, left->row, *right) < 0;
    });
    return Status::OK();
}

Status VRunMergeIterator::_create_block(Block* block) const {
    for (auto column_id : _output_schema->column_ids()) {
        const auto* column = _output_schema->column(column_id);
        auto type = Schema::get_data_type_ptr(*column);
        DORIS_CHECK(type != nullptr);
        block->insert({type->create_column(), type, column->name()});
    }
    return Status::OK();
}

Status VRunMergeIterator::_load_block(Source& source) {
    source.row = 0;
    source.rows = 0;
    while (source.rows == 0) {
        source.block.clear_column_data();
        Status status = source.segment->next_batch(&source.block);
        if (status.is<END_OF_FILE>()) {
            return Status::OK();
        }
        RETURN_IF_ERROR(status);
        source.rows = source.block.rows();
    }
    const auto* first_key = check_and_get_column<ColumnInt64>(
            source.block.get_by_position(_key_columns[0]).column.get());
    source.first_keys = first_key == nullptr ? nullptr : first_key->get_data().data();
    return Status::OK();
}

int VRunMergeIterator::_compare(const Source& left, size_t left_row, const Source& right) const {
    size_t i = 0;
    if (left.first_keys != nullptr) {
        Int64 left_key = left.first_keys[left_row];
        Int64 right_key = right.first_keys[right.row];
        if (left_key != right_key) {
            return left_key < right_key ? -1 : 1;
        }
        i = 1;
    }
    for (; i != _key_columns.size(); ++i) {
        // NULL is the smallest value in the sort key.
        int result = left.block.get_by_position(_key_columns[i])
                             .column->compare_at(
                                     left_row, right.row,
                                     *right.block.get_by_position(_key_columns[i]).column, -1);
        if (result != 0) {
            return result;
        }
    }
    return 0;
}

size_t VRunMergeIterator::_run_length(const Source& source, const Source& next,
                                      size_t limit) const {
    size_t begin = source.row;
    size_t end = begin + limit;
    // The current row is the smallest of all, so it always belongs to the run.
    size_t row = begin + 1;
    while (row != end && _compare(source, row, next) <= 0) {
        ++row;
    }
    return row - begin;
}

void VRunMergeIterator::_sift_down() {
    size_t parent = 0;
    while (true) {
        size_t child = 2 * parent + 1;
        if (child >= _heap.size()) {
            return;
        }
        if (child + 1 < _heap.size() &&
            _compare(*_heap[child + 1], _heap[child + 1]->row, *_heap[child]) < 0) {
            ++child;
        }
        if (_compare(*_heap[parent], _heap[parent]->row, *_heap[child]) <= 0) {
            return;
        }
        std::swap(_heap[parent], _heap[child]);
        parent = child;
    }
}

void VRunMergeIterator::_flush(MutableColumns& columns) {
    for (size_t i = 0; i != columns.size(); ++i) {
        for (const auto& run : _runs) {
            columns[i]->insert_range_from(*run.block->get_by_position(i).column, run.begin,
                                          run.rows);
        }
    }
    _runs.clear();
}

Status VRunMergeIterator::next_batch(Block* block) {
    if (_heap.empty()) {
        return Status::EndOfFile("no more data in segments");
    }
    if (_heap.size() == 1 && _heap[0]->row == 0 && block->rows() == 0) {
        for (size_t i = 0; i != block->columns(); ++i) {
            std::swap(block->get_by_position(i).column, _heap[0]->block.get_by_position(i).column);
        }
        RETURN_IF_ERROR(_load_block(*_heap[0]));
        if (_heap[0]->rows == 0) {
            _heap.clear();
        }
        return Status::OK();
    }

    auto columns = block->mutate_columns();
    size_t rows = 0;
    while (rows < _batch_size && !_heap.empty()) {
        Source& source = *_heap[0];
        size_t limit = std::min(source.rows - source.row, _batch_size - rows);
        size_t run = limit;
        if (_heap.size() > 1) {
            size_t next = 1;
            if (_heap.size() > 2 && _compare(*_heap[2], _heap[2]->row, *_heap[1]) < 0) {
                next = 2;
            }
            run = _run_length(source, *_heap[next], limit);
        }
        _runs.push_back({&source.block, source.row, run});
        source.row += run;
        rows += run;
        if (source.row == source.rows) {
            // The rows of the old block must be copied before the block is reused.
            _flush(columns);
            RETURN_IF_ERROR(_load_block(source));
            if (source.rows == 0) {
                std::swap(_heap.front(), _heap.back());
                _heap.pop_back();
            }
        }
        _sift_down();
    }
    _flush(columns);
    block->set_columns(std::move(columns));
    return Status::OK();
}

#include "common/compile_check_end.h"
} // namespace doris::vectorized
