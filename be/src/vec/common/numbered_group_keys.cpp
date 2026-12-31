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

#include "vec/common/numbered_group_keys.h"

#include <algorithm>
#include <bit>

#include "runtime/define_primitive_type.h"
#include "runtime/primitive_type.h"

namespace doris::vectorized {
#include "common/compile_check_begin.h"

/// How many rows ahead the entry of the hash table is loaded.
static constexpr size_t PREFETCH_ROWS = 16;

void PackedGroupIndex::_hash_packed(const Ids& ids, size_t rows) {
    _hashes.resize(rows);
    for (size_t row = 0; row != rows; ++row) {
        _hashes[row] = ids.hash(_packed[row]);
    }
}

void PackedGroupIndex::_prefetch(const Ids& ids, size_t row, size_t rows) const {
    if (row + PREFETCH_ROWS < rows) {
        ids.prefetch_hash(_hashes[row + PREFETCH_ROWS]);
    }
}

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
    if (!_group_of_packed.empty()) {
        for (UInt32 group = 0; group != _num_groups; ++group) {
            _group_of_packed[_packed[group]] = group;
        }
        return;
    }
    auto& ids = _stages.back().ids;
    ids.reserve(_num_groups);
    _hash_packed(ids, _num_groups);
    for (UInt32 group = 0; group != _num_groups; ++group) {
        _prefetch(ids, group, _num_groups);
        ids.lazy_emplace_with_hash(_packed[group], _hashes[group],
                                   [&](const auto& ctor) { ctor(_packed[group], group); });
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
        _hash_packed(ids, rows);
        for (size_t row = 0; row != rows; ++row) {
            _prefetch(ids, row, rows);
            groups[row] =
                    ids.lazy_emplace_with_hash(_packed[row], _hashes[row], [&](const auto& ctor) {
                           ctor(_packed[row], static_cast<UInt32>(ids.size()));
                       })->second;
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
        _hash_packed(ids, rows);
        for (size_t row = 0; row != rows; ++row) {
            _prefetch(ids, row, rows);
            if (row != 0 && packed[row] == packed[row - 1]) {
                groups[row] = groups[row - 1];
                continue;
            }
            groups[row] =
                    ids.lazy_emplace_with_hash(packed[row], _hashes[row], [&](const auto& ctor) {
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
    size_t bytes = _group_of_packed.allocated_bytes() + _packed.allocated_bytes() +
                   _hashes.allocated_bytes();
    for (const auto& group_keys : _group_keys) {
        bytes += group_keys.allocated_bytes();
    }
    for (const auto& stage : _stages) {
        bytes += stage.ids.capacity() * sizeof(Ids::slot_type);
    }
    return bytes;
}

size_t PackedGroupIndex::estimate_memory(size_t rows) const {
    size_t bytes = 0;
    for (const auto& stage : _stages) {
        // The load factor of the hash table is 7/8.
        if (stage.ids.size() + rows > stage.ids.capacity() / 8 * 7) {
            bytes += (stage.ids.capacity() * 2 + 1) * sizeof(Ids::slot_type);
        }
    }
    return bytes;
}

bool NumberedGroupKeys::is_supported(const DataTypes& types) {
    return std::ranges::all_of(types, [](const DataTypePtr& type) {
        const auto primitive_type = type->get_primitive_type();
        return is_string_type(primitive_type) || is_int_or_bool(primitive_type) ||
               is_float_or_double(primitive_type) || is_date_type(primitive_type) ||
               is_decimal(primitive_type) || is_ip(primitive_type);
    });
}

bool NumberedGroupKeys::init(const ColumnRawPtrs& columns, size_t rows, size_t max_values) {
    for (size_t i = 0; i != columns.size(); ++i) {
        _ids[i].clear();
        _dictionaries[i].insert_column(*columns[i], _ids[i]);
        if (_dictionaries[i].size() > max_values) {
            return false;
        }
    }
    std::vector<UInt32> groups(rows);
    _find_or_insert_ids(rows, groups.data());
    DORIS_CHECK(_groups.size() == rows);
    return true;
}

const std::vector<UInt32>& NumberedGroupKeys::find_or_insert(const ColumnRawPtrs& columns,
                                                             size_t rows, UInt32* groups) {
    for (size_t i = 0; i != columns.size(); ++i) {
        _ids[i].clear();
        _dictionaries[i].insert_column(*columns[i], _ids[i]);
    }
    return _find_or_insert_ids(rows, groups);
}

const std::vector<UInt32>& NumberedGroupKeys::_find_or_insert_ids(size_t rows, UInt32* groups) {
    std::vector<const Int32*> keys;
    std::vector<size_t> cardinalities;
    for (size_t i = 0; i != _ids.size(); ++i) {
        keys.push_back(_ids[i].data());
        cardinalities.push_back(_dictionaries[i].size());
    }
    return _groups.find_or_insert(keys, cardinalities, rows, groups);
}

void NumberedGroupKeys::decode(size_t first_group, size_t rows, MutableColumns& columns) const {
    for (size_t i = 0; i != columns.size(); ++i) {
        _dictionaries[i].decode(_groups.group_keys(i).data() + first_group, rows, *columns[i]);
    }
}

size_t NumberedGroupKeys::allocated_bytes() const {
    size_t bytes = _groups.allocated_bytes();
    for (const auto& dictionary : _dictionaries) {
        bytes += dictionary.allocated_bytes();
    }
    return bytes;
}

#include "common/compile_check_end.h"
} // namespace doris::vectorized
