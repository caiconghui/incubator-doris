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

#include "vec/olap/block_reader.h"

#include <gen_cpp/olap_file.pb.h>
#include <glog/logging.h>
#include <stdint.h>

#include <algorithm>
#include <boost/iterator/iterator_facade.hpp>
#include <memory>
#include <ostream>
#include <string>

// IWYU pragma: no_include <opentelemetry/common/threadlocal.h>
#include "cloud/config.h"
#include "common/compiler_util.h" // IWYU pragma: keep
#include "common/exception.h"
#include "common/status.h"
#include "exprs/function_filter.h"
#include "olap/changelog.h"
#include "olap/like_column_predicate.h"
#include "olap/olap_common.h"
#include "olap/olap_define.h"
#include "olap/rowset/rowset.h"
#include "olap/rowset/rowset_reader_context.h"
#include "olap/tablet.h"
#include "olap/tablet_schema.h"
#include "runtime/runtime_state.h"
#include "vec/aggregate_functions/aggregate_function_reader.h"
#include "vec/columns/column_nullable.h"
#include "vec/columns/column_string.h"
#include "vec/columns/column_vector.h"
#include "vec/core/column_with_type_and_name.h"
#include "vec/data_types/data_type_number.h"
#include "vec/olap/changelog_block_reader_utils.h"
#include "vec/olap/vcollect_iterator.h"

namespace doris {
class ColumnPredicate;
} // namespace doris

namespace doris::vectorized {
#include "common/compile_check_begin.h"
using namespace ErrorCode;

BlockReader::~BlockReader() {
    for (int i = 0; i < _agg_functions.size(); ++i) {
        _agg_functions[i]->destroy(_agg_places[i]);
        delete[] _agg_places[i];
    }
}

Status BlockReader::next_block_with_aggregation(Block* block, bool* eof) {
    auto res = (this->*_next_block_func)(block, eof);
    if (!config::is_cloud_mode()) {
        if (!res.ok()) [[unlikely]] {
            static_cast<Tablet*>(_tablet.get())->report_error(res);
        }
    }
    return res;
}

// Lazily resolves the positions of the binlog meta columns (tso / lsn / op) inside the
// merged source block, and builds _before_column_idx mapping each non-meta column to its
// before-image mirror. The resolved positions are reused across blocks; if the column
// layout changes (detected via _changelog_op_pos sanity check), they are re-resolved.
Status BlockReader::_ensure_changelog_column_pos(const Block& src_block) {
    if (_changelog_column_pos_inited) {
        if (_changelog_op_pos >= 0 && _changelog_op_pos < src_block.columns() &&
            src_block.get_by_position(_changelog_op_pos).name == CHANGELOG_OP_COL) {
            return Status::OK();
        }
        _changelog_tso_pos = -1;
        _changelog_lsn_pos = -1;
        _changelog_op_pos = -1;
        _changelog_column_pos_inited = false;
    }

    const uint32_t col_num = src_block.columns();
    _before_column_idx.resize(col_num);
    for (uint32_t i = 0; i < col_num; ++i) {
        const auto& name = src_block.get_by_position(i).name;
        if (name == CHANGELOG_TSO_COL) {
            _changelog_tso_pos = static_cast<int>(i);
        } else if (name == CHANGELOG_LSN_COL) {
            _changelog_lsn_pos = static_cast<int>(i);
        } else if (name == CHANGELOG_OP_COL) {
            _changelog_op_pos = static_cast<int>(i);
        } else {
            std::string before_name = changelog::build_before_column_name(name);
            int tmp_idx = src_block.get_position_by_name(before_name);
            _before_column_idx[i] = tmp_idx < 0 ? i : tmp_idx;
        }
    }
    _changelog_column_pos_inited = true;
    return Status::OK();
}

int64_t BlockReader::_read_changelog_op(const IColumn& col, size_t row) const {
    const IColumn* cur = &col;
    if (const auto* nullable = check_and_get_column<ColumnNullable>(*cur)) {
        if (nullable->is_null_at(row)) {
            return changelog::CHANGELOG_OP_UNKNOWN;
        }
        cur = &nullable->get_nested_column();
    }

    if (const auto* int64_col = check_and_get_column<ColumnInt64>(*cur)) {
        return int64_col->get_element(row);
    }

    return changelog::CHANGELOG_OP_UNKNOWN;
}

Status BlockReader::_write_changelog_op(IColumn& col, int64_t op) const {
    IColumn* cur = &col;
    ColumnNullable* nullable = nullptr;
    if (auto* n = typeid_cast<ColumnNullable*>(cur)) {
        nullable = n;
        cur = &nullable->get_nested_column();
    }

    if (auto* int64_col = typeid_cast<ColumnInt64*>(cur)) {
        int64_col->insert_value(op);
    } else {
        return Status::InternalError("invalid column type");
    }

    if (nullable != nullptr) {
        nullable->get_null_map_data().push_back(0);
    }
    return Status::OK();
}

bool BlockReader::_is_changelog_meta_column(int idx) const {
    return idx == _changelog_tso_pos || idx == _changelog_lsn_pos || idx == _changelog_op_pos;
}

// Resolves which source-block column to read from for a given binlog row position.
// When use_before is true and idx is a regular data column, return the index of its
// before-image mirror (built in _before_column_idx); otherwise return idx itself.
// Binlog meta columns (tso / lsn / op) have no BEFORE mirror, so they always pass through.
int BlockReader::_resolve_source_column_index(int idx, bool use_before) const {
    if (!use_before || _is_changelog_meta_column(idx)) {
        return idx;
    }

    return _before_column_idx[idx];
}

void BlockReader::_init_min_delta_value_pairs(const ReaderParams& read_params) {
    const auto& return_columns = read_params.return_columns;
    auto position_of = [&](ColumnId cid) {
        auto it = std::find(return_columns.begin(), return_columns.end(), cid);
        DORIS_CHECK(it != return_columns.end());
        return static_cast<int>(it - return_columns.begin());
    };
    for (const auto& [after_cid, before_cid] : _tablet_schema->changelog_value_column_pairs()) {
        _min_delta_value_pairs.emplace_back(position_of(after_cid), position_of(before_cid));
    }
}

bool BlockReader::_min_delta_values_equal(size_t last_row) {
    if (_min_delta_value_pairs.empty() || _min_delta_value_compare_unsupported) {
        return false;
    }
    bool before_image_available = false;
    for (const auto& [after_idx, before_idx] : _min_delta_value_pairs) {
        const auto& before_column = *_stored_data_columns[before_idx];
        if (const auto* nullable = check_and_get_column<ColumnNullable>(before_column)) {
            before_image_available |= !nullable->is_null_at(0);
        } else {
            before_image_available = true;
        }
        try {
            if (before_column.compare_at(0, last_row, *_stored_data_columns[after_idx], -1) != 0) {
                return false;
            }
        } catch (const Exception& e) {
            if (e.code() != ErrorCode::NOT_IMPLEMENTED_ERROR) {
                throw;
            }
            // Column types are stable for the lifetime of this reader. Once one value column
            // reports that compare_at is unsupported, no row can be proven to be a no-op. Cache
            // that so BITMAP-like columns pay the exception cost at most once.
            _min_delta_value_compare_unsupported = true;
            return false;
        }
    }
    // An unavailable BEFORE image is stored as an all-NULL row and there is no persisted validity
    // bit, so keeping the UPDATE is the only safe choice for it.
    return before_image_available;
}

void BlockReader::_init_pending_row_columns(const Block& block) {
    if (!_pending_row_columns.empty()) {
        return;
    }
    _pending_row_columns = block.clone_empty_columns();
}

// Drains the carry-over row produced on the previous batch boundary into the current
// output block. Returns true if a row was emitted, false if no pending row exists.
bool BlockReader::_emit_pending_row(MutableColumns& target_columns, size_t& output_row_count) {
    if (!_has_pending_row) {
        return false;
    }
    for (size_t i = 0; i < _pending_row_columns.size(); ++i) {
        target_columns[i]->insert_from(*_pending_row_columns[i], 0);
        _pending_row_columns[i]->clear();
    }
    _has_pending_row = false;
    output_row_count++;
    return true;
}

// Copies one source row into target_columns with the given output op code, picking BEFORE
// or AFTER values per column according to use_before. Used by _detail_change_next_block to
// materialize the BEFORE / AFTER halves of an UPDATE pair (and INSERT / DELETE singletons).
Status BlockReader::_append_change_row(MutableColumns& target_columns, const Block& src_block,
                                       size_t row_pos, int64_t output_op, bool use_before) {
    for (auto idx : _normal_columns_idx) {
        int target_col_idx = _return_columns_loc[idx];
        if (target_col_idx < 0) {
            continue;
        }
        if (idx == _changelog_op_pos) {
            RETURN_IF_ERROR(_write_changelog_op(*target_columns[target_col_idx], output_op));
            continue;
        }
        int source_idx = _resolve_source_column_index(idx, use_before);
        target_columns[target_col_idx]->insert_from(*src_block.get_by_position(source_idx).column,
                                                    row_pos);
    }
    return Status::OK();
}

// MIN_DELTA reader: groups consecutive rows sharing the same primary key in
// _stored_data_columns, then collapses the group into the minimum equivalent change
// (SKIP / INSERT / DELETE / UPDATE_BEFORE+AFTER) via AggregateFunctionMinDelta.
Status BlockReader::_min_delta_next_block(Block* block, bool* eof) {
    if (UNLIKELY(_eof && !_has_pending_row)) {
        *eof = true;
        return Status::OK();
    }

    if (_stored_data_columns.empty()) {
        _stored_data_columns = _next_row.block->clone_empty_columns();
    }

    auto target_columns = block->mutate_columns();
    size_t output_row_count = 0;
    _init_pending_row_columns(*block);
    RETURN_IF_ERROR(_ensure_changelog_column_pos(*_next_row.block));
    // A group is a run of consecutive rows sharing the same user key. Changelog reads are
    // globally key-ordered (ReaderParams::force_key_ordered_read), and the key columns are the
    // leading num_key_columns() columns of every read block, so a group boundary is exactly
    // where the user key changes. _stored_data_columns keeps the group's first row at index 0.
    const size_t num_key_columns = _tablet_schema->num_key_columns();
    while (output_row_count < _reader_context.batch_size) {
        if (_emit_pending_row(target_columns, output_row_count)) {
            continue;
        }
        if (_eof) {
            break;
        }
        bool need_pop = _stored_data_columns[0]->size() > 1;
        for (size_t i = 0; i < _stored_data_columns.size(); ++i) {
            if (need_pop) {
                _stored_data_columns[i]->pop_back(1);
            }
            _stored_data_columns[i]->insert_from(*_next_row.block->get_by_position(i).column,
                                                 _next_row.row_pos);
        }
        auto res = _vcollect_iter.next(&_next_row);
        if (UNLIKELY(res.is<END_OF_FILE>())) {
            _eof = true;
        } else if (UNLIKELY(!res.ok())) {
            return res;
        }

        // Extend the current group while the next row shares the same user key. is_same cannot
        // be used here: it marks cross-segment key matches for dedup, so consecutive same-key
        // rows that a compaction/quick-merge folded into one segment are left unmarked, which
        // would split one key's change chain into several groups. Compare the leading key
        // columns directly against the group's first row (index 0 of _stored_data_columns).
        if (!_eof) {
            if (_next_row.is_same) {
                continue;
            }
            bool same_key = true;
            for (size_t k = 0; k < num_key_columns; ++k) {
                if (_stored_data_columns[k]->compare_at(0, _next_row.row_pos,
                                                        *_next_row.block->get_by_position(k).column,
                                                        -1) != 0) {
                    same_key = false;
                    break;
                }
            }
            if (same_key) {
                continue;
            }
        }
        size_t group_size = _stored_data_columns[0]->size();
        auto first_op = _read_changelog_op(*_stored_data_columns[_changelog_op_pos], 0);
        auto last_op = _read_changelog_op(*_stored_data_columns[_changelog_op_pos], group_size - 1);
        auto result = changelog::AggregateFunctionMinDelta::calculate_result(first_op, last_op);
        switch (result) {
        case changelog::AggregateFunctionMinDelta::ResultType::SKIP:
            break;
        case changelog::AggregateFunctionMinDelta::ResultType::INSERT:
            for (auto idx : _normal_columns_idx) {
                int target_col_idx = _return_columns_loc[idx];
                if (idx == _changelog_op_pos) {
                    RETURN_IF_ERROR(_write_changelog_op(*target_columns[target_col_idx],
                                                        changelog::STREAM_CHANGE_INSERT));
                } else {
                    // insert should use most recent value
                    target_columns[target_col_idx]->insert_from(*_stored_data_columns[idx],
                                                                group_size - 1);
                }
            }
            output_row_count++;
            break;
        case changelog::AggregateFunctionMinDelta::ResultType::DELETE:
            for (auto idx : _normal_columns_idx) {
                int target_col_idx = _return_columns_loc[idx];
                if (idx == _changelog_op_pos) {
                    RETURN_IF_ERROR(_write_changelog_op(*target_columns[target_col_idx],
                                                        changelog::STREAM_CHANGE_DELETE));
                } else if (idx == _changelog_lsn_pos || idx == _changelog_tso_pos) {
                    target_columns[target_col_idx]->insert_from(*_stored_data_columns[idx],
                                                                group_size - 1);
                } else {
                    // delete should use first op value
                    int source_idx = _resolve_source_column_index(idx, true);
                    target_columns[target_col_idx]->insert_from(*_stored_data_columns[source_idx],
                                                                0);
                }
            }
            output_row_count++;
            break;
        case changelog::AggregateFunctionMinDelta::ResultType::UPDATE_BEFORE_AFTER:
            if (changelog::is_valid_changelog_op(first_op) &&
                changelog::is_valid_changelog_op(last_op) &&
                _min_delta_values_equal(group_size - 1)) {
                break;
            }
            for (auto idx : _normal_columns_idx) {
                int target_col_idx = _return_columns_loc[idx];
                if (idx == _changelog_op_pos) {
                    RETURN_IF_ERROR(_write_changelog_op(*target_columns[target_col_idx],
                                                        changelog::STREAM_CHANGE_UPDATE_BEFORE));
                } else {
                    int source_idx = _resolve_source_column_index(idx, true);
                    target_columns[target_col_idx]->insert_from(*_stored_data_columns[source_idx],
                                                                0);
                }
            }
            output_row_count++;
            if (output_row_count >= _reader_context.batch_size) {
                for (auto idx : _normal_columns_idx) {
                    int target_col_idx = _return_columns_loc[idx];
                    if (idx == _changelog_op_pos) {
                        RETURN_IF_ERROR(_write_changelog_op(*_pending_row_columns[target_col_idx],
                                                            changelog::STREAM_CHANGE_UPDATE_AFTER));
                    } else {
                        _pending_row_columns[target_col_idx]->insert_from(
                                *_stored_data_columns[idx], group_size - 1);
                    }
                }
                _has_pending_row = true;
            } else {
                for (auto idx : _normal_columns_idx) {
                    int target_col_idx = _return_columns_loc[idx];
                    if (idx == _changelog_op_pos) {
                        RETURN_IF_ERROR(_write_changelog_op(*target_columns[target_col_idx],
                                                            changelog::STREAM_CHANGE_UPDATE_AFTER));
                    } else {
                        target_columns[target_col_idx]->insert_from(*_stored_data_columns[idx],
                                                                    group_size - 1);
                    }
                }
                output_row_count++;
            }
            break;
        }

        for (auto& col : _stored_data_columns) {
            col->clear();
        }
    }
    block->set_columns(std::move(target_columns));
    *eof = _eof && !_has_pending_row;
    return Status::OK();
}

// DETAIL reader: emits every recorded changelog change verbatim. APPEND -> single INSERT row,
// DELETE -> single DELETE row, UPDATE -> a BEFORE+AFTER pair. When the AFTER row would
// overflow _reader_context.batch_size, it is parked in _pending_row_columns and flushed next call.
Status BlockReader::_detail_change_next_block(Block* block, bool* eof) {
    if (UNLIKELY(_eof && !_has_pending_row)) {
        *eof = true;
        return Status::OK();
    }
    auto target_columns = block->mutate_columns();
    size_t output_row_count = 0;
    _init_pending_row_columns(*block);
    RETURN_IF_ERROR(_ensure_changelog_column_pos(*_next_row.block));
    while (output_row_count < _reader_context.batch_size) {
        if (_emit_pending_row(target_columns, output_row_count)) {
            continue;
        }
        if (_eof) {
            break;
        }
        if (UNLIKELY(_next_row.block == nullptr)) {
            return Status::InternalError("invalid row reference in detail change reader");
        }
        const Block& source_block = *_next_row.block;
        const size_t row = _next_row.row_pos;
        int64_t op =
                _read_changelog_op(*source_block.get_by_position(_changelog_op_pos).column, row);
        if (op == CHANGELOG_OP_UPDATE) {
            RETURN_IF_ERROR(_append_change_row(target_columns, source_block, row,
                                               changelog::STREAM_CHANGE_UPDATE_BEFORE, true));
            output_row_count++;
            if (output_row_count >= _reader_context.batch_size) {
                RETURN_IF_ERROR(_append_change_row(_pending_row_columns, source_block, row,
                                                   changelog::STREAM_CHANGE_UPDATE_AFTER, false));
                _has_pending_row = true;
            } else {
                RETURN_IF_ERROR(_append_change_row(target_columns, source_block, row,
                                                   changelog::STREAM_CHANGE_UPDATE_AFTER, false));
                output_row_count++;
            }
        } else if (op == CHANGELOG_OP_APPEND) {
            RETURN_IF_ERROR(_append_change_row(target_columns, source_block, row,
                                               changelog::STREAM_CHANGE_INSERT, false));
            output_row_count++;
        } else if (op == CHANGELOG_OP_DELETE) {
            RETURN_IF_ERROR(_append_change_row(target_columns, source_block, row,
                                               changelog::STREAM_CHANGE_DELETE, true));
            output_row_count++;
        }

        auto res = _vcollect_iter.next(&_next_row);
        if (UNLIKELY(res.is<END_OF_FILE>())) {
            _eof = true;
        } else if (UNLIKELY(!res.ok())) {
            return res;
        }
    }
    block->set_columns(std::move(target_columns));
    *eof = _eof && !_has_pending_row;
    return Status::OK();
}

bool BlockReader::_rowsets_not_mono_asc_disjoint(const ReaderParams& read_params) {
    std::string pre_rs_last_key;
    bool pre_rs_key_bounds_truncated {false};
    const std::vector<RowSetSplits>& rs_splits = read_params.rs_splits;
    for (const auto& rs_split : rs_splits) {
        if (rs_split.rs_reader->rowset()->num_rows() == 0) {
            continue;
        }
        if (rs_split.rs_reader->rowset()->is_segments_overlapping()) {
            return true;
        }
        std::string rs_first_key;
        bool has_first_key = rs_split.rs_reader->rowset()->first_key(&rs_first_key);
        if (!has_first_key) {
            return true;
        }
        bool cur_rs_key_bounds_truncated {
                rs_split.rs_reader->rowset()->is_segments_key_bounds_truncated()};
        if (!Slice::lhs_is_strictly_less_than_rhs(Slice {pre_rs_last_key},
                                                  pre_rs_key_bounds_truncated, Slice {rs_first_key},
                                                  cur_rs_key_bounds_truncated)) {
            return true;
        }
        bool has_last_key = rs_split.rs_reader->rowset()->last_key(&pre_rs_last_key);
        pre_rs_key_bounds_truncated = cur_rs_key_bounds_truncated;
        CHECK(has_last_key);
    }
    return false;
}

Status BlockReader::_init_collect_iter(const ReaderParams& read_params) {
    auto res = _capture_rs_readers(read_params);
    if (!res.ok()) {
        LOG(WARNING) << "fail to init reader when _capture_rs_readers. res:" << res
                     << ", tablet_id:" << read_params.tablet->tablet_id()
                     << ", schema_hash:" << read_params.tablet->schema_hash()
                     << ", reader_type:" << int(read_params.reader_type)
                     << ", version:" << read_params.version;
        return res;
    }
    // check if rowsets are noneoverlapping
    {
        SCOPED_RAW_TIMER(&_stats.block_reader_vcollect_iter_init_timer_ns);
        _is_rowsets_overlapping = _rowsets_not_mono_asc_disjoint(read_params);
        const bool is_min_delta_stream =
                read_params.changelog_scan_type == TChangelogScanType::MIN_DELTA;
        const bool force_merge = read_params.read_orderby_key || is_min_delta_stream;
        const bool is_reverse = !is_min_delta_stream && read_params.read_orderby_key_reverse;
        _vcollect_iter.init(this, _is_rowsets_overlapping, force_merge, is_reverse);
    }

    std::vector<RowsetReaderSharedPtr> valid_rs_readers;
    RuntimeState* runtime_state = read_params.runtime_state;

    {
        SCOPED_RAW_TIMER(&_stats.block_reader_rs_readers_init_timer_ns);
        for (int i = 0; i < read_params.rs_splits.size(); ++i) {
            if (runtime_state != nullptr && runtime_state->is_cancelled()) {
                return runtime_state->cancel_reason();
            }

            auto& rs_split = read_params.rs_splits[i];

            // _vcollect_iter.topn_next() will init rs_reader by itself
            if (!_vcollect_iter.use_topn_next()) {
                RETURN_IF_ERROR(rs_split.rs_reader->init(&_reader_context, rs_split));
            }

            Status res1 = _vcollect_iter.add_child(rs_split);
            if (!res1.ok() && !res1.is<END_OF_FILE>()) {
                LOG(WARNING) << "failed to add child to iterator, err=" << res1;
                return res1;
            }
            if (res1.ok()) {
                valid_rs_readers.push_back(rs_split.rs_reader);
            }
        }
    }
    {
        SCOPED_RAW_TIMER(&_stats.block_reader_build_heap_init_timer_ns);
        RETURN_IF_ERROR(_vcollect_iter.build_heap(valid_rs_readers));
        // _vcollect_iter.topn_next() can not use current_row
        if (!_vcollect_iter.use_topn_next()) {
            auto status = _vcollect_iter.current_row(&_next_row);
            _eof = status.is<END_OF_FILE>();
        }
    }

    return Status::OK();
}

Status BlockReader::_init_agg_state(const ReaderParams& read_params) {
    if (_eof) {
        return Status::OK();
    }

    _stored_data_columns =
            _next_row.block->create_same_struct_block(_reader_context.batch_size)->mutate_columns();

    _stored_has_null_tag.resize(_stored_data_columns.size());
    _stored_has_variable_length_tag.resize(_stored_data_columns.size());

    auto& tablet_schema = *_tablet_schema;
    for (auto idx : _agg_columns_idx) {
        auto column = tablet_schema.column(
                read_params.origin_return_columns->at(_return_columns_loc[idx]));
        AggregateFunctionPtr function = column.get_aggregate_function(
                vectorized::AGG_READER_SUFFIX, read_params.get_be_exec_version());

        // to avoid coredump when something goes wrong(i.e. column missmatch)
        if (!function) {
            return Status::InternalError(
                    "Failed to init reader when init agg state: "
                    "tablet_id: {}, schema_hash: {}, reader_type: {}, version: {}",
                    read_params.tablet->tablet_id(), read_params.tablet->schema_hash(),
                    int(read_params.reader_type), read_params.version.to_string());
        }
        _agg_functions.push_back(function);
        // create aggregate data
        AggregateDataPtr place = new char[function->size_of_data()];
        SAFE_CREATE(function->create(place), {
            _agg_functions.pop_back();
            delete[] place;
        });
        _agg_places.push_back(place);

        // calculate `_has_variable_length_tag` tag. like string, array, map
        _stored_has_variable_length_tag[idx] = _stored_data_columns[idx]->is_variable_length();
    }

    return Status::OK();
}

Status BlockReader::init(const ReaderParams& read_params) {
    RETURN_IF_ERROR(TabletReader::init(read_params));

    auto return_column_size = read_params.origin_return_columns->size();
    _return_columns_loc.resize(read_params.return_columns.size());
    for (int i = 0; i < return_column_size; ++i) {
        auto cid = read_params.origin_return_columns->at(i);
        // For each original cid, find the index in return_columns
        for (int j = 0; j < read_params.return_columns.size(); ++j) {
            if (read_params.return_columns[j] == cid) {
                if (j < _tablet->num_key_columns() || _tablet->keys_type() != AGG_KEYS) {
                    _normal_columns_idx.emplace_back(j);
                } else {
                    _agg_columns_idx.emplace_back(j);
                }
                _return_columns_loc[j] = i;
                break;
            }
        }
    }

    auto status = _init_collect_iter(read_params);
    if (!status.ok()) [[unlikely]] {
        if (!config::is_cloud_mode()) {
            static_cast<Tablet*>(_tablet.get())->report_error(status);
        }
        return status;
    }

    // MIN_DELTA: collapse consecutive same-key changes to the minimum equivalent change set
    // (e.g. INSERT+DELETE -> SKIP, INSERT+UPDATE -> INSERT). Reduces downstream traffic.
    if (read_params.changelog_scan_type == TChangelogScanType::MIN_DELTA) {
        _init_min_delta_value_pairs(read_params);
        _next_block_func = &BlockReader::_min_delta_next_block;
        return Status::OK();
    }
    // DETAIL: emit every recorded change as-is, with BEFORE+AFTER rows for UPDATE.
    // Used when the consumer needs full change history rather than the net delta.
    if (read_params.changelog_scan_type == TChangelogScanType::DETAIL) {
        _next_block_func = &BlockReader::_detail_change_next_block;
        return Status::OK();
    }

    if (_direct_mode) {
        _next_block_func = &BlockReader::_direct_next_block;
        return Status::OK();
    }

    switch (_tablet_schema->keys_type()) {
    case KeysType::DUP_KEYS:
        _next_block_func = &BlockReader::_direct_next_block;
        break;
    case KeysType::UNIQUE_KEYS:
        if (read_params.reader_type == ReaderType::READER_QUERY &&
            _reader_context.enable_unique_key_merge_on_write) {
            _next_block_func = &BlockReader::_direct_next_block;
        } else {
            _next_block_func = &BlockReader::_unique_key_next_block;
            if (_filter_delete) {
                _delete_filter_column = ColumnUInt8::create();
            }
        }
        break;
    case KeysType::AGG_KEYS:
        _next_block_func = &BlockReader::_agg_key_next_block;
        RETURN_IF_ERROR(_init_agg_state(read_params));
        break;
    default:
        DCHECK(false) << "No next row function for type:" << _tablet_schema->keys_type();
        break;
    }

    return Status::OK();
}

Status BlockReader::_direct_next_block(Block* block, bool* eof) {
    auto res = _vcollect_iter.next(block);
    if (UNLIKELY(!res.ok() && !res.is<END_OF_FILE>())) {
        return res;
    }
    *eof = res.is<END_OF_FILE>();
    _eof = *eof;
    if (UNLIKELY(_reader_context.record_rowids)) {
        res = _vcollect_iter.current_block_row_locations(&_block_row_locations);
        if (UNLIKELY(!res.ok() && res != Status::Error<END_OF_FILE>(""))) {
            return res;
        }
        DCHECK_EQ(_block_row_locations.size(), block->rows());
    }
    return Status::OK();
}

Status BlockReader::_direct_agg_key_next_block(Block* block, bool* eof) {
    return Status::OK();
}

Status BlockReader::_agg_key_next_block(Block* block, bool* eof) {
    if (UNLIKELY(_eof)) {
        *eof = true;
        return Status::OK();
    }

    auto target_block_row = 0;
    auto merged_row = 0;
    auto target_columns = block->mutate_columns();
    RETURN_IF_ERROR(_insert_data_normal(target_columns));
    target_block_row++;
    _append_agg_data(target_columns);

    while (true) {
        auto res = _vcollect_iter.next(&_next_row);
        if (UNLIKELY(res.is<END_OF_FILE>())) {
            _eof = true;
            *eof = true;
            break;
        }
        if (UNLIKELY(!res.ok())) {
            LOG(WARNING) << "next failed: " << res;
            return res;
        }

        if (!_next_row.is_same) {
            if (target_block_row == _reader_context.batch_size) {
                break;
            }
            _agg_data_counters.push_back(_last_agg_data_counter);
            _last_agg_data_counter = 0;

            RETURN_IF_ERROR(_insert_data_normal(target_columns));

            target_block_row++;
        } else {
            merged_row++;
        }

        _append_agg_data(target_columns);
    }

    _agg_data_counters.push_back(_last_agg_data_counter);
    _last_agg_data_counter = 0;
    _update_agg_data(target_columns);
    block->set_columns(std::move(target_columns));

    _merged_rows += merged_row;
    return Status::OK();
}

Status BlockReader::_unique_key_next_block(Block* block, bool* eof) {
    if (UNLIKELY(_eof)) {
        *eof = true;
        return Status::OK();
    }

    auto target_block_row = 0;
    auto target_columns = block->mutate_columns();
    if (UNLIKELY(_reader_context.record_rowids)) {
        _block_row_locations.resize(_reader_context.batch_size);
    }

    do {
        RETURN_IF_ERROR(_insert_data_normal(target_columns));

        if (UNLIKELY(_reader_context.record_rowids)) {
            _block_row_locations[target_block_row] = _vcollect_iter.current_row_location();
        }
        target_block_row++;

        // the version is in reverse order, the first row is the highest version,
        // in UNIQUE_KEY highest version is the final result, there is no need to
        // merge the lower versions
        auto res = _vcollect_iter.next(&_next_row);
        if (UNLIKELY(res.is<END_OF_FILE>())) {
            _eof = true;
            *eof = true;
            if (UNLIKELY(_reader_context.record_rowids)) {
                _block_row_locations.resize(target_block_row);
            }
            break;
        }

        if (UNLIKELY(!res.ok())) {
            LOG(WARNING) << "next failed: " << res;
            return res;
        }
    } while (target_block_row < _reader_context.batch_size);

    if (_delete_sign_available) {
        int delete_sign_idx = _reader_context.tablet_schema->field_index(DELETE_SIGN);
        DCHECK(delete_sign_idx > 0);
        if (delete_sign_idx <= 0 || delete_sign_idx >= target_columns.size()) {
            LOG(WARNING) << "tablet_id: " << tablet()->tablet_id() << " delete sign idx "
                         << delete_sign_idx
                         << " not invalid, skip filter delete in base compaction";
            return Status::OK();
        }
        MutableColumnPtr delete_filter_column = (*std::move(_delete_filter_column)).mutate();
        reinterpret_cast<ColumnUInt8*>(delete_filter_column.get())->resize(target_block_row);

        auto* __restrict filter_data =
                reinterpret_cast<ColumnUInt8*>(delete_filter_column.get())->get_data().data();
        auto* __restrict delete_data =
                reinterpret_cast<ColumnInt8*>(target_columns[delete_sign_idx].get())
                        ->get_data()
                        .data();
        int delete_count = 0;
        for (int i = 0; i < target_block_row; ++i) {
            bool sign = (delete_data[i] == 0);
            filter_data[i] = sign;
            if (UNLIKELY(!sign)) {
                if (UNLIKELY(_reader_context.record_rowids)) {
                    _block_row_locations[i].row_id = -1;
                    delete_count++;
                }
            }
        }
        auto target_columns_size = target_columns.size();
        ColumnWithTypeAndName column_with_type_and_name {_delete_filter_column,
                                                         std::make_shared<DataTypeUInt8>(),
                                                         "__DORIS_COMPACTION_FILTER__"};
        block->set_columns(std::move(target_columns));
        block->insert(column_with_type_and_name);
        RETURN_IF_ERROR(Block::filter_block(block, target_columns_size, target_columns_size));
        _stats.rows_del_filtered += target_block_row - block->rows();
        if (UNLIKELY(_reader_context.record_rowids)) {
            DCHECK_EQ(_block_row_locations.size(), block->rows() + delete_count);
        }
    } else {
        block->set_columns(std::move(target_columns));
    }
    return Status::OK();
}

Status BlockReader::_insert_data_normal(MutableColumns& columns) {
    auto block = _next_row.block.get();

    RETURN_IF_CATCH_EXCEPTION({
        for (auto idx : _normal_columns_idx) {
            columns[_return_columns_loc[idx]]->insert_from(*block->get_by_position(idx).column,
                                                           _next_row.row_pos);
        }
    });
    return Status::OK();
}

void BlockReader::_append_agg_data(MutableColumns& columns) {
    _stored_row_ref.push_back(_next_row);
    _last_agg_data_counter++;

    // execute aggregate when have `batch_size` column or some ref invalid soon
    bool is_last = (_next_row.block->rows() == _next_row.row_pos + 1);
    if (is_last || _stored_row_ref.size() == _reader_context.batch_size) {
        _update_agg_data(columns);
    }
}

void BlockReader::_update_agg_data(MutableColumns& columns) {
    // copy data to stored block
    size_t copy_size = _copy_agg_data();

    // calculate has_null_tag
    for (auto idx : _agg_columns_idx) {
        _stored_has_null_tag[idx] = _stored_data_columns[idx]->has_null(0, copy_size);
    }

    // calculate aggregate and insert
    int counter_sum = 0;
    for (int counter : _agg_data_counters) {
        _update_agg_value(columns, counter_sum, counter_sum + counter - 1);
        counter_sum += counter;
    }

    // some key still has value at next block, so do not insert
    if (_last_agg_data_counter) {
        _update_agg_value(columns, counter_sum, counter_sum + _last_agg_data_counter - 1, false);
        _last_agg_data_counter = 0;
    }

    _agg_data_counters.clear();
}

size_t BlockReader::_copy_agg_data() {
    size_t copy_size = _stored_row_ref.size();

    for (size_t i = 0; i < copy_size; i++) {
        auto& ref = _stored_row_ref[i];
        _temp_ref_map[ref.block.get()].emplace_back(ref.row_pos, i);
    }

    for (auto idx : _agg_columns_idx) {
        auto& dst_column = _stored_data_columns[idx];
        if (_stored_has_variable_length_tag[idx]) {
            //variable length type should replace ordered
            dst_column->clear();
            for (size_t i = 0; i < copy_size; i++) {
                auto& ref = _stored_row_ref[i];
                dst_column->insert_from(*ref.block->get_by_position(idx).column, ref.row_pos);
            }
        } else {
            for (auto& it : _temp_ref_map) {
                if (!it.second.empty()) {
                    auto& src_column = *it.first->get_by_position(idx).column;
                    for (auto& pos : it.second) {
                        dst_column->replace_column_data(src_column, pos.first, pos.second);
                    }
                }
            }
        }
    }

    for (auto& it : _temp_ref_map) {
        it.second.clear();
    }
    _stored_row_ref.clear();

    return copy_size;
}

void BlockReader::_update_agg_value(MutableColumns& columns, int begin, int end, bool is_close) {
    for (int i = 0; i < _agg_columns_idx.size(); i++) {
        auto idx = _agg_columns_idx[i];

        AggregateFunctionPtr function = _agg_functions[i];
        AggregateDataPtr place = _agg_places[i];
        auto* column_ptr = _stored_data_columns[idx].get();

        if (begin <= end) {
            function->add_batch_range(begin, end, place, const_cast<const IColumn**>(&column_ptr),
                                      _arena, _stored_has_null_tag[idx]);
        }

        if (is_close) {
            function->insert_result_into(place, *columns[_return_columns_loc[idx]]);
            // reset aggregate data
            function->reset(place);
        }
    }
    if (is_close) {
        _arena.clear();
    }
}

#include "common/compile_check_end.h"
} // namespace doris::vectorized
