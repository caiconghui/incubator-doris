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

#include "vec/exec/scan/scan_aggregator.h"

#include <algorithm>
#include <bit>
#include <functional>
#include <set>

#include "common/exception.h"
#include "runtime/runtime_state.h"
#include "vec/columns/column_const.h"
#include "vec/data_types/data_type_nullable.h"
#include "vec/exprs/vectorized_agg_fn.h"
#include "vec/exprs/vexpr.h"
#include "vec/exprs/vexpr_context.h"
#include "vec/exprs/vslot_ref.h"

namespace doris::vectorized {
#include "common/compile_check_begin.h"

void PackedGroupIndex::_rebuild(const std::vector<size_t>& cardinalities) {
    _capacities.clear();
    _stages.clear();
    _stages.push_back({.first_key = 0, .shifts = {}, .ids = {}});
    size_t bits = 0;
    for (size_t key = 0; key != _group_keys.size(); ++key) {
        // The packed value is one more than the number, because NULL is -1. One more bit leaves room for the values
        // that follow.
        size_t key_bits = std::bit_width(cardinalities[key]) + 1;
        if (bits + key_bits > 64) {
            _stages.push_back({.first_key = key, .shifts = {}, .ids = {}});
            bits = 32;
        }
        _stages.back().shifts.push_back(bits);
        bits += key_bits;
        _capacities.push_back((size_t(1) << key_bits) - 1);
    }
    _group_of_packed.clear();
    if (_stages.size() == 1 && bits <= MAX_ARRAY_BITS) {
        _group_of_packed.resize_fill(size_t(1) << bits, NO_GROUP);
    }
    if (_num_groups == 0) {
        return;
    }

    std::vector<const Int32*> keys;
    for (const auto& group_keys : _group_keys) {
        keys.push_back(group_keys.data());
    }
    std::vector<UInt32> groups(_num_groups);
    _pack_all(keys, _num_groups, groups.data());
    for (UInt32 group = 0; group != _num_groups; ++group) {
        if (_group_of_packed.empty()) {
            _stages.back().ids.emplace(_packed[group], group);
        } else {
            _group_of_packed[_packed[group]] = group;
        }
    }
}

void PackedGroupIndex::_pack(size_t stage, const std::vector<const Int32*>& keys, size_t rows,
                             const UInt32* groups) {
    _packed.resize(rows);
    UInt64* packed = _packed.data();
    if (stage == 0) {
        std::fill_n(packed, rows, 0);
    } else {
        std::copy_n(groups, rows, packed);
    }
    for (size_t i = 0; i != _stages[stage].shifts.size(); ++i) {
        const Int32* values = keys[_stages[stage].first_key + i];
        const size_t shift = _stages[stage].shifts[i];
        for (size_t row = 0; row != rows; ++row) {
            packed[row] |= static_cast<UInt64>(static_cast<UInt32>(values[row] + 1)) << shift;
        }
    }
}

void PackedGroupIndex::_pack_all(const std::vector<const Int32*>& keys, size_t rows,
                                 UInt32* groups) {
    for (size_t stage = 0; stage + 1 < _stages.size(); ++stage) {
        _pack(stage, keys, rows, groups);
        auto& ids = _stages[stage].ids;
        for (size_t row = 0; row != rows; ++row) {
            groups[row] = ids.emplace(_packed[row], static_cast<UInt32>(ids.size())).first->second;
        }
    }
    _pack(_stages.size() - 1, keys, rows, groups);
}

const std::vector<UInt32>& PackedGroupIndex::find_or_insert(
        const std::vector<const Int32*>& keys, const std::vector<size_t>& cardinalities,
        size_t rows, UInt32* groups) {
    bool fits = !_stages.empty();
    for (size_t key = 0; fits && key != keys.size(); ++key) {
        fits = cardinalities[key] <= _capacities[key];
    }
    if (!fits) {
        _rebuild(cardinalities);
    }
    _pack_all(keys, rows, groups);

    _new_rows.clear();
    const auto add_group = [&](size_t row) {
        _new_rows.push_back(static_cast<UInt32>(row));
        return static_cast<UInt32>(_num_groups++);
    };
    const UInt64* packed = _packed.data();
    if (!_group_of_packed.empty()) {
        UInt32* group_of_packed = _group_of_packed.data();
        for (size_t row = 0; row != rows; ++row) {
            UInt32& group = group_of_packed[packed[row]];
            if (group == NO_GROUP) [[unlikely]] {
                group = add_group(row);
            }
            groups[row] = group;
        }
    } else {
        auto& ids = _stages.back().ids;
        for (size_t row = 0; row != rows; ++row) {
            if (row != 0 && packed[row] == packed[row - 1]) {
                groups[row] = groups[row - 1];
                continue;
            }
            groups[row] = ids.lazy_emplace(packed[row], [&](const auto& ctor) {
                                 ctor(packed[row], add_group(row));
                             })->second;
        }
    }
    for (size_t key = 0; key != keys.size(); ++key) {
        for (UInt32 row : _new_rows) {
            _group_keys[key].push_back(keys[key][row]);
        }
    }
    return _new_rows;
}

size_t PackedGroupIndex::allocated_bytes() const {
    size_t bytes = _group_of_packed.allocated_bytes() + _packed.allocated_bytes();
    for (const auto& group_keys : _group_keys) {
        bytes += group_keys.allocated_bytes();
    }
    for (const auto& stage : _stages) {
        bytes += stage.ids.capacity() * sizeof(std::pair<UInt64, UInt32>);
    }
    return bytes;
}

ScanAggregator::~ScanAggregator() {
    _destroy_states();
}

bool ScanAggregator::is_supported(const ScanAggregation& aggregation) {
    static const std::set<std::string> FUNCTIONS {"count",
                                                  "sum",
                                                  "sum0",
                                                  "min",
                                                  "max",
                                                  "avg",
                                                  "any",
                                                  "any_value",
                                                  "multi_distinct_count_clustered",
                                                  "multi_distinct_count_segmented",
                                                  "multi_distinct_count_distribute_key"};
    return std::ranges::all_of(aggregation.functions, [](AggFnEvaluator* evaluator) {
        return !evaluator->is_merge() && !evaluator->has_order_by() &&
               evaluator->fn().binary_type == TFunctionBinaryType::BUILTIN &&
               FUNCTIONS.contains(evaluator->fn().name.function_name);
    });
}

int ScanAggregator::_source_column(const VExprContextSPtr& expr) const {
    if (!expr->root()->is_slot_ref() || !_intermediate_projections.empty()) {
        return -1;
    }
    const auto& projection = _projections[static_cast<const VSlotRef&>(*expr->root()).column_id()];
    return projection->root()->is_slot_ref()
                   ? static_cast<const VSlotRef&>(*projection->root()).column_id()
                   : -1;
}

Status ScanAggregator::init(const VExprContextSPtrs& projections,
                            const std::vector<VExprContextSPtrs>& intermediate_projections,
                            const std::function<bool(int)>& can_use_dictionary) {
    _projections = projections;
    _intermediate_projections = intermediate_projections;

    _keys.resize(_aggregation->key_exprs.size());
    for (size_t i = 0; i != _keys.size(); ++i) {
        RETURN_IF_ERROR(_aggregation->key_exprs[i]->clone(_state, _keys[i].expr));
        _keys[i].dictionary_column = _source_column(_keys[i].expr);
    }
    _functions.resize(_aggregation->functions.size());
    for (size_t i = 0; i != _functions.size(); ++i) {
        auto* evaluator = _aggregation->functions[i];
        auto& function = _functions[i];
        function.function = evaluator->function();
        function.offset = _aggregation->state_offsets[i];
        for (const auto& argument : evaluator->input_exprs_ctxs()) {
            RETURN_IF_ERROR(argument->clone(_state, function.arguments.emplace_back()));
        }
        const auto& name = evaluator->fn().name.function_name;
        if ((name == "any_value" || name == "any") &&
            !function.arguments[0]->root()->is_nullable()) {
            function.dictionary_column = _source_column(function.arguments[0]);
        }
    }

    // A column can stay in its dictionary if it is only grouped or passed through.
    std::set<int> columns_with_values;
    std::set<int> projected_columns;
    for (const auto& function : _functions) {
        if (function.dictionary_column < 0) {
            for (const auto& argument : function.arguments) {
                argument->root()->collect_slot_column_ids(projected_columns);
            }
        }
    }
    for (const auto& key : _keys) {
        if (key.dictionary_column < 0) {
            key.expr->root()->collect_slot_column_ids(projected_columns);
        }
    }
    const auto& first_projections =
            _intermediate_projections.empty() ? _projections : _intermediate_projections[0];
    for (size_t i = 0; i != first_projections.size(); ++i) {
        if (!_intermediate_projections.empty() || projected_columns.contains(cast_set<int>(i))) {
            first_projections[i]->root()->collect_slot_column_ids(columns_with_values);
        }
    }
    const auto use_dictionary = [&](int& column) {
        if (column < 0) {
            return;
        }
        if (columns_with_values.contains(column) || !can_use_dictionary(column)) {
            column = -1;
        } else {
            _dictionaries.try_emplace(column, std::make_unique<ScanDictionary>());
        }
    };
    _is_projection_needed.assign(_projections.size(), false);
    const auto need_projections = [&](const VExprContextSPtr& expr) {
        std::set<int> columns;
        expr->root()->collect_slot_column_ids(columns);
        for (int column : columns) {
            _is_projection_needed[column] = true;
        }
    };
    for (auto& key : _keys) {
        use_dictionary(key.dictionary_column);
        if (key.dictionary_column < 0) {
            key.values = std::make_unique<ScanDictionary>();
            need_projections(key.expr);
        }
    }
    for (auto& function : _functions) {
        use_dictionary(function.dictionary_column);
        if (function.dictionary_column < 0) {
            std::ranges::for_each(function.arguments, need_projections);
        }
    }
    for (const auto& projection : _projections) {
        _projected.insert({nullptr, projection->root()->data_type(), ""});
    }
    return Status::OK();
}

std::set<int> ScanAggregator::input_columns() const {
    std::set<int> columns;
    for (const auto& [position, _] : _dictionaries) {
        columns.insert(position);
    }
    for (const auto& projections : _intermediate_projections) {
        for (const auto& projection : projections) {
            projection->root()->collect_slot_column_ids(columns);
        }
    }
    if (_intermediate_projections.empty()) {
        for (size_t i = 0; i != _projections.size(); ++i) {
            if (_is_projection_needed[i]) {
                _projections[i]->root()->collect_slot_column_ids(columns);
            }
        }
    }
    return columns;
}

void ScanAggregator::decode_dictionary_columns(Block& block) const {
    for (const auto& [position, dictionary] : _dictionaries) {
        auto& column = block.get_by_position(position);
        if (const auto* ids = check_and_get_column<ColumnInt32>(column.column.get())) {
            auto strings = column.type->create_column();
            dictionary->decode(ids->get_data().data(), ids->size(), *strings);
            column.column = std::move(strings);
        }
    }
}

const Int32* ScanAggregator::_get_ids(const Block& block, int column,
                                      PaddedPODArray<Int32>& buffer) const {
    const auto& values = *block.get_by_position(column).column;
    if (const auto* ids = check_and_get_column<ColumnInt32>(values)) {
        return ids->get_data().data();
    }
    buffer.clear();
    _dictionaries.at(column)->insert_column(values, buffer);
    return buffer.data();
}

Status ScanAggregator::_project(const Block& block) {
    Block input = block;
    std::vector<int> column_ids;
    for (const auto& projections : _intermediate_projections) {
        column_ids.resize(projections.size());
        for (size_t i = 0; i != projections.size(); ++i) {
            RETURN_IF_ERROR(projections[i]->execute(&input, &column_ids[i]));
        }
        input.shuffle_columns(column_ids);
    }
    for (size_t i = 0; i != _projections.size(); ++i) {
        if (!_is_projection_needed[i]) {
            continue;
        }
        auto& result = _projected.get_by_position(i);
        RETURN_IF_ERROR(_projections[i]->execute(&input, result.column));
        result.column = result.column->convert_to_full_column_if_const();
        if (result.column->is_nullable() != result.type->is_nullable()) {
            return Status::InternalError("Nullable mismatch of projection {}",
                                         _projections[i]->root()->debug_string());
        }
    }
    return Status::OK();
}

void ScanAggregator::_create_state() {
    auto* state = _arena.aligned_alloc(_aggregation->state_size, _aggregation->state_alignment);
    size_t created = 0;
    try {
        for (; created != _functions.size(); ++created) {
            _functions[created].function->create(state + _functions[created].offset);
        }
        _states.push_back(state);
    } catch (...) {
        while (created != 0) {
            --created;
            _functions[created].function->destroy(state + _functions[created].offset);
        }
        throw;
    }
}

void ScanAggregator::_destroy_states() {
    for (const auto& function : _functions) {
        for (auto* state : _states) {
            function.function->destroy(state + function.offset);
        }
    }
    _states.clear();
}

Status ScanAggregator::add(const Block& block) {
    const size_t rows = block.rows();
    RETURN_IF_ERROR(_project(block));

    std::vector<const Int32*> keys;
    std::vector<size_t> cardinalities;
    for (auto& key : _keys) {
        if (key.dictionary_column >= 0) {
            keys.push_back(_get_ids(block, key.dictionary_column, key.ids));
            cardinalities.push_back(_dictionaries[key.dictionary_column]->size());
            continue;
        }
        ColumnPtr values;
        RETURN_IF_ERROR(key.expr->execute(&_projected, values));
        values = values->convert_to_full_column_if_const();
        values->assume_mutable()->replace_float_special_values();
        key.ids.clear();
        key.values->insert_column(*values, key.ids);
        keys.push_back(key.ids.data());
        cardinalities.push_back(key.values->size());
    }

    _row_groups.resize(rows);
    const auto& new_rows = _groups.find_or_insert(keys, cardinalities, rows, _row_groups.data());
    for (size_t i = 0; i != new_rows.size(); ++i) {
        _create_state();
    }
    bool is_one_group = true;
    for (size_t row = 0; row != rows; ++row) {
        is_one_group &= _row_groups[row] == _row_groups[0];
    }
    if (!is_one_group) {
        _places.resize(rows);
        for (size_t row = 0; row != rows; ++row) {
            _places[row] = _states[_row_groups[row]];
        }
    }

    for (auto& function : _functions) {
        if (function.dictionary_column >= 0) {
            PaddedPODArray<Int32> buffer;
            const Int32* ids = _get_ids(block, function.dictionary_column, buffer);
            for (UInt32 row : new_rows) {
                function.first_ids.push_back(ids[row]);
            }
            continue;
        }
        Columns arguments(function.arguments.size());
        std::vector<const IColumn*> argument_columns(function.arguments.size());
        for (size_t i = 0; i != arguments.size(); ++i) {
            RETURN_IF_ERROR(function.arguments[i]->execute(&_projected, arguments[i]));
            arguments[i] = arguments[i]->convert_to_full_column_if_const();
            argument_columns[i] = arguments[i].get();
        }
        if (is_one_group) {
            function.function->add_batch_single_place(rows,
                                                      _states[_row_groups[0]] + function.offset,
                                                      argument_columns.data(), _arena);
        } else {
            function.function->add_batch(rows, _places.data(), function.offset,
                                         argument_columns.data(), _arena, false);
        }
    }
    // The scan reuses its columns only if nobody else holds them.
    for (auto& column : _projected) {
        column.column = nullptr;
    }
    return Status::OK();
}

void ScanAggregator::init_output(Block& block) const {
    block.clear();
    for (const auto& key : _keys) {
        const auto& type = key.expr->root()->data_type();
        block.insert({type->create_column(), type, ""});
    }
    for (const auto& function : _functions) {
        block.insert({function.function->create_serialize_column(),
                      function.function->get_serialized_type(), ""});
    }
}

Status ScanAggregator::get_output(Block& block, size_t max_rows, bool* eos) {
    init_output(block);
    const size_t begin = _num_returned;
    const size_t rows = std::min(max_rows, _states.size() - begin);
    auto columns = block.mutate_columns();
    for (size_t i = 0; i != _keys.size(); ++i) {
        const auto& values = _keys[i].dictionary_column >= 0
                                     ? *_dictionaries[_keys[i].dictionary_column]
                                     : *_keys[i].values;
        values.decode(_groups.group_keys(i).data() + begin, rows, *columns[i]);
    }

    const std::vector<AggregateDataPtr> states(_states.begin() + begin,
                                               _states.begin() + begin + rows);
    for (size_t i = 0; i != _functions.size(); ++i) {
        const auto& function = _functions[i];
        if (function.dictionary_column >= 0) {
            auto values = function.arguments[0]->root()->data_type()->create_column();
            _dictionaries[function.dictionary_column]->decode(function.first_ids.data() + begin,
                                                              rows, *values);
            const IColumn* argument = values.get();
            for (size_t row = 0; row != rows; ++row) {
                function.function->add(states[row] + function.offset, &argument, row, _arena);
            }
        }
        function.function->serialize_to_column(states, function.offset, columns[_keys.size() + i],
                                               rows);
    }
    block.set_columns(std::move(columns));
    _num_returned += rows;
    *eos = _num_returned == _states.size();
    return Status::OK();
}

#include "common/compile_check_end.h"
} // namespace doris::vectorized
