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
#include <array>
#include <numeric>
#include <utility>

#include "vec/columns/column_vector.h"
#include "vec/common/assert_cast.h"

namespace doris::vectorized {
#include "common/compile_check_begin.h"
using namespace ErrorCode;

namespace {
/// Size of the values in memory if the merge copies them as bytes, otherwise 0.
size_t get_value_size(const IDataType& type) {
    if (type.is_nullable()) {
        return 0;
    }
    switch (type.get_primitive_type()) {
    case TYPE_INT:
    case TYPE_DATEV2:
    case TYPE_DECIMAL32:
        return 4;
    case TYPE_BIGINT:
    case TYPE_DATETIMEV2:
    case TYPE_DECIMAL64:
        return 8;
    case TYPE_LARGEINT:
    case TYPE_DECIMAL128I:
        return 16;
    default:
        return 0;
    }
}
} // namespace

Status VRunMergeIterator::init(const StorageReadOptions& options) {
    _batch_size = options.block_row_max;
    for (size_t i = 0; i != _output_schema->num_column_ids(); ++i) {
        if (options.scan_dictionaries.contains(_output_schema->column_id(i))) {
            _dictionary_columns.push_back(i);
        }
        _is_filter_only.push_back(
                options.filter_only_columns.contains(_output_schema->column_id(i)));
        const auto type =
                Schema::get_data_type_ptr(*_output_schema->column(_output_schema->column_id(i)));
        _value_sizes.push_back(get_value_size(*type));
    }
    for (size_t i : _dictionary_columns) {
        _value_sizes[i] = sizeof(Int32);
    }
    for (auto& segment : _segments) {
        auto source = std::make_unique<Source>();
        source->segment = std::move(segment);
        RETURN_IF_ERROR(_create_block(&source->block));
        RETURN_IF_ERROR(_load_block(*source));
        if (source->rows > 0) {
            _sources.push_back(std::move(source));
        }
    }
    _segments.clear();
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
    source.int_keys.clear();
    for (uint32_t position : _key_columns) {
        const auto* keys = check_and_get_column<ColumnInt64>(
                source.block.get_by_position(position).column.get());
        if (keys == nullptr) {
            break;
        }
        source.int_keys.push_back(keys->get_data().data());
    }
    return Status::OK();
}

int VRunMergeIterator::_compare(const Source& left, size_t left_row, const Source& right,
                                size_t right_row) const {
    size_t i = 0;
    for (; i != left.int_keys.size(); ++i) {
        Int64 left_key = left.int_keys[i][left_row];
        Int64 right_key = right.int_keys[i][right_row];
        if (left_key != right_key) {
            return left_key < right_key ? -1 : 1;
        }
    }
    for (; i != _key_columns.size(); ++i) {
        // NULL is the smallest value in the sort key.
        int result = left.block.get_by_position(_key_columns[i])
                             .column->compare_at(
                                     left_row, right_row,
                                     *right.block.get_by_position(_key_columns[i]).column, -1);
        if (result != 0) {
            return result;
        }
    }
    return 0;
}

void VRunMergeIterator::_choose_slices(size_t max_rows) {
    Source* first = _sources[0].get();
    for (const auto& source : _sources) {
        if (_compare(*source, source->row, *first, first->row) < 0) {
            first = source.get();
        }
    }
    // Sources that begin behind the block of the first source have to wait for its next block.
    _slices.clear();
    for (const auto& source : _sources) {
        if (source.get() == first || _compare(*source, source->row, *first, first->rows - 1) <= 0) {
            _slices.push_back({source.get(), 0, 0});
        }
    }
    const size_t max_slice_rows = std::max<size_t>(max_rows / _slices.size(), 1);

    // The rows up to the smallest last row of the slices can be merged without looking at the rows behind them.
    const auto get_last_row = [&](const Source& source) {
        return std::min(source.rows, source.row + max_slice_rows) - 1;
    };
    const Source* bound = first;
    size_t bound_row = get_last_row(*first);
    for (const auto& slice : _slices) {
        size_t last_row = get_last_row(*slice.source);
        if (_compare(*slice.source, last_row, *bound, bound_row) < 0) {
            bound = slice.source;
            bound_row = last_row;
        }
    }
    _slice_rows = 0;
    size_t num_slices = 0;
    for (const auto& slice : _slices) {
        size_t begin = slice.source->row;
        size_t end = get_last_row(*slice.source) + 1;
        while (begin != end) {
            size_t middle = begin + (end - begin) / 2;
            if (_compare(*slice.source, middle, *bound, bound_row) <= 0) {
                begin = middle + 1;
            } else {
                end = middle;
            }
        }
        const size_t rows = end - slice.source->row;
        if (rows != 0) {
            _slices[num_slices++] = {slice.source, rows, _slice_rows};
            _slice_rows += rows;
        }
    }
    _slices.resize(num_slices);
}

template <typename Less>
void VRunMergeIterator::_merge(MergeTask& task, const Less& less) {
    while (task.left != task.left_end && task.right != task.right_end) {
        const bool is_right = less(*task.right, *task.left);
        *task.result++ = is_right ? *task.right : *task.left;
        task.left += !is_right;
        task.right += is_right;
    }
    task.result = std::copy(task.left, task.left_end, task.result);
    std::copy(task.right, task.right_end, task.result);
}

template <typename Less>
void VRunMergeIterator::_merge_lanes(MergeTask* tasks, const Less& less) {
    while (true) {
        // So many steps cannot reach the end of any list.
        size_t steps = SIZE_MAX;
        for (size_t lane = 0; lane != NUM_MERGE_LANES; ++lane) {
            const auto& task = tasks[lane];
            steps = std::min({steps, static_cast<size_t>(task.left_end - task.left),
                              static_cast<size_t>(task.right_end - task.right)});
        }
        if (steps < NUM_MERGE_LANES) {
            break;
        }
        std::array<MergeTask, NUM_MERGE_LANES> lanes;
        std::copy_n(tasks, NUM_MERGE_LANES, lanes.begin());
        for (size_t step = 0; step != steps; ++step) {
#pragma unroll
            for (size_t lane = 0; lane != NUM_MERGE_LANES; ++lane) {
                auto& task = lanes[lane];
                const UInt32 left = *task.left;
                const UInt32 right = *task.right;
                // Which side comes next is not predictable, so there is no branch for it.
                const bool is_right = less(right, left);
                task.result[step] = is_right ? right : left;
                task.left += !is_right;
                task.right += is_right;
            }
        }
        for (size_t lane = 0; lane != NUM_MERGE_LANES; ++lane) {
            tasks[lane] = lanes[lane];
            tasks[lane].result += steps;
        }
    }
    for (size_t lane = 0; lane != NUM_MERGE_LANES; ++lane) {
        _merge(tasks[lane], less);
    }
}

template <typename Less>
void VRunMergeIterator::_add_merge_tasks(size_t begin, size_t middle, size_t end, size_t num_tasks,
                                         const Less& less) {
    const UInt32* left = _order.data() + begin;
    const UInt32* right = _order.data() + middle;
    const size_t left_rows = middle - begin;
    const size_t right_rows = end - middle;
    size_t left_begin = 0;
    size_t right_begin = 0;
    for (size_t task = 1; task <= num_tasks; ++task) {
        // Find how many of the first rows of the result come from the left side.
        const size_t rows = (end - begin) * task / num_tasks;
        size_t left_end = rows > right_rows ? rows - right_rows : 0;
        size_t limit = std::min(rows, left_rows);
        while (left_end != limit) {
            const size_t row = left_end + (limit - left_end) / 2;
            if (less(left[row], right[rows - row - 1])) {
                left_end = row + 1;
            } else {
                limit = row;
            }
        }
        const size_t right_end = rows - left_end;
        _merge_tasks.push_back({left + left_begin, left + left_end, right + right_begin,
                                right + right_end,
                                _merge_buffer.data() + begin + left_begin + right_begin});
        left_begin = left_end;
        right_begin = right_end;
    }
}

template <typename Less>
void VRunMergeIterator::_merge_slices(const Less& less) {
    _order.resize(_slice_rows);
    _merge_buffer.resize(_slice_rows);
    std::iota(_order.begin(), _order.end(), 0);
    std::vector<size_t> bounds;
    for (const auto& slice : _slices) {
        bounds.push_back(slice.begin);
    }
    bounds.push_back(_slice_rows);
    while (bounds.size() > 2) {
        const size_t num_merges = bounds.size() / 2;
        const size_t num_tasks = (NUM_MERGE_LANES + num_merges - 1) / num_merges;
        std::vector<size_t> merged_bounds {0};
        _merge_tasks.clear();
        for (size_t i = 0; i + 1 < bounds.size(); i += 2) {
            // The last part may have no partner, then it is merged with nothing.
            const size_t end = bounds[std::min(i + 2, bounds.size() - 1)];
            _add_merge_tasks(bounds[i], bounds[i + 1], end, num_tasks, less);
            merged_bounds.push_back(end);
        }
        size_t task = 0;
        for (; task + NUM_MERGE_LANES <= _merge_tasks.size(); task += NUM_MERGE_LANES) {
            _merge_lanes(&_merge_tasks[task], less);
        }
        for (; task != _merge_tasks.size(); ++task) {
            _merge(_merge_tasks[task], less);
        }
        _order.swap(_merge_buffer);
        bounds = std::move(merged_bounds);
    }
}

void VRunMergeIterator::_merge_slices() {
    const size_t num_int_keys = _slices[0].source->int_keys.size();
    _int_keys.resize(num_int_keys);
    for (size_t i = 0; i != num_int_keys; ++i) {
        _int_keys[i].resize(_slice_rows);
        for (const auto& slice : _slices) {
            std::copy_n(slice.source->int_keys[i] + slice.source->row, slice.rows,
                        _int_keys[i].data() + slice.begin);
        }
    }
    if (num_int_keys != _key_columns.size() || num_int_keys > 3) {
        PaddedPODArray<UInt32> slice_of_row(_slice_rows);
        for (size_t i = 0; i != _slices.size(); ++i) {
            std::fill_n(slice_of_row.data() + _slices[i].begin, _slices[i].rows,
                        static_cast<UInt32>(i));
        }
        _merge_slices([&](UInt32 left, UInt32 right) {
            const auto& left_slice = _slices[slice_of_row[left]];
            const auto& right_slice = _slices[slice_of_row[right]];
            return _compare(*left_slice.source, left_slice.source->row + left - left_slice.begin,
                            *right_slice.source,
                            right_slice.source->row + right - right_slice.begin) < 0;
        });
        return;
    }
    const Int64* first = _int_keys[0].data();
    if (num_int_keys == 1) {
        _merge_slices([=](UInt32 left, UInt32 right) { return first[left] < first[right]; });
        return;
    }
    const Int64* second = _int_keys[1].data();
    if (num_int_keys == 2) {
        _merge_slices([=](UInt32 left, UInt32 right) {
            return (first[left] < first[right]) |
                   ((first[left] == first[right]) & (second[left] < second[right]));
        });
        return;
    }
    const Int64* third = _int_keys[2].data();
    _merge_slices([=](UInt32 left, UInt32 right) {
        return (first[left] < first[right]) |
               ((first[left] == first[right]) &
                ((second[left] < second[right]) |
                 ((second[left] == second[right]) & (third[left] < third[right]))));
    });
}

template <size_t value_size>
void VRunMergeIterator::_append_values(IColumn& column, size_t position) const {
    struct Value {
        char bytes[value_size];
    };
    const size_t old_rows = column.size();
    column.resize(old_rows + _slice_rows);
    auto* destination =
            reinterpret_cast<Value*>(const_cast<char*>(column.get_raw_data().data)) + old_rows;
    for (const auto& slice : _slices) {
        const auto* values =
                reinterpret_cast<const Value*>(
                        slice.source->block.get_by_position(position).column->get_raw_data().data) +
                slice.source->row;
        const UInt32* ranks = _ranks.data() + slice.begin;
        for (size_t row = 0; row != slice.rows; ++row) {
            destination[ranks[row]] = values[row];
        }
    }
}

void VRunMergeIterator::_append_objects(IColumn& column, size_t position) const {
    for (size_t begin = 0; begin != _slice_rows;) {
        const UInt32 row = _order[begin];
        const auto& slice = *std::prev(std::ranges::upper_bound(_slices, row, {}, &Slice::begin));
        size_t end = begin + 1;
        while (end != _slice_rows && _order[end] == row + (end - begin) &&
               _order[end] < slice.begin + slice.rows) {
            ++end;
        }
        column.insert_range_from(*slice.source->block.get_by_position(position).column,
                                 slice.source->row + row - slice.begin, end - begin);
        begin = end;
    }
}

void VRunMergeIterator::_append_slices(MutableColumns& columns) {
    if (_slices.size() > 1) {
        _merge_slices();
        _ranks.resize(_slice_rows);
        for (size_t i = 0; i != _slice_rows; ++i) {
            _ranks[_order[i]] = static_cast<UInt32>(i);
        }
    }
    for (size_t i = 0; i != columns.size(); ++i) {
        if (_is_filter_only[i]) {
            columns[i]->insert_many_defaults(_slice_rows);
            continue;
        }
        if (_slices.size() == 1) {
            const Source& source = *_slices[0].source;
            columns[i]->insert_range_from(*source.block.get_by_position(i).column, source.row,
                                          _slice_rows);
            continue;
        }
        switch (_value_sizes[i]) {
        case 4:
            _append_values<4>(*columns[i], i);
            break;
        case 8:
            _append_values<8>(*columns[i], i);
            break;
        case 16:
            _append_values<16>(*columns[i], i);
            break;
        default:
            _append_objects(*columns[i], i);
        }
    }
    for (const auto& slice : _slices) {
        slice.source->row += slice.rows;
    }
}

Status VRunMergeIterator::_refill() {
    for (auto& source : _sources) {
        if (source->row == source->rows) {
            RETURN_IF_ERROR(_load_block(*source));
        }
    }
    std::erase_if(_sources, [](const auto& source) { return source->rows == 0; });
    return Status::OK();
}

Status VRunMergeIterator::next_batch(Block* block) {
    if (_sources.empty()) {
        return Status::EndOfFile("no more data in segments");
    }
    _choose_slices(_batch_size);
    if (_slices.size() == 1 && _slice_rows == _slices[0].source->block.rows() &&
        block->rows() == 0) {
        Source& source = *_slices[0].source;
        for (size_t i = 0; i != block->columns(); ++i) {
            std::swap(block->get_by_position(i).column, source.block.get_by_position(i).column);
        }
        source.row = source.rows;
        return _refill();
    }

    for (size_t i : _dictionary_columns) {
        block->get_by_position(i).column = ColumnInt32::create();
    }
    auto columns = block->mutate_columns();
    size_t rows = 0;
    while (true) {
        _append_slices(columns);
        rows += _slice_rows;
        RETURN_IF_ERROR(_refill());
        // The slices get small if little room is left.
        if (_sources.empty() || rows >= _batch_size / 2) {
            break;
        }
        _choose_slices(_batch_size - rows);
    }
    block->set_columns(std::move(columns));
    return Status::OK();
}

#include "common/compile_check_end.h"
} // namespace doris::vectorized
