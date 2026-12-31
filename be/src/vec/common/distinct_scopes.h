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

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <vector>

#include "common/compiler_util.h" // IWYU pragma: keep
#include "vec/common/string_ref.h"

namespace doris::vectorized {

/// The scopes of a row tell for which queries the row repeats a value, so that count(distinct x) becomes a sum.
///
/// Take the rows of one value x, for example of one user on one day, in any fixed order. For every earlier row of x,
/// a row has a set of dimensions on which both are equal. The scopes are the maximal ones of these sets. A query that
/// groups by the dimensions G and fixes the dimensions P with equality predicates finds x again in the same group if
/// and only if G and P are part of one of these sets. The row is counted if they are part of none.
///
/// A set is a bitmap of the dimensions, 6 dimensions in each printable character. All sets of a row are concatenated.
struct DistinctScopes {
    static constexpr int BITS_PER_CHAR = 6;
    static constexpr char ZERO = '0';
    static constexpr int MAX_DIMENSIONS = 60;

    static constexpr int width(int dimensions) {
        return (dimensions + BITS_PER_CHAR - 1) / BITS_PER_CHAR;
    }

    static constexpr uint64_t all(int dimensions) { return (1ULL << dimensions) - 1; }

    static uint64_t decode(const char* data, int width) {
        uint64_t set = 0;
        for (int i = 0; i < width; ++i) {
            set |= static_cast<uint64_t>(data[i] - ZERO) << (i * BITS_PER_CHAR);
        }
        return set;
    }

    static void encode(uint64_t set, int width, char* data) {
        for (int i = 0; i < width; ++i) {
            data[i] = static_cast<char>(ZERO + ((set >> (i * BITS_PER_CHAR)) & 63));
        }
    }

    static bool contains(uint64_t set, uint64_t subset) { return (set & subset) == subset; }

    /// Add a set and keep only the maximal ones.
    static void add(std::vector<uint64_t>& scopes, uint64_t set) {
        for (uint64_t scope : scopes) {
            if (contains(scope, set)) {
                return;
            }
        }
        std::erase_if(scopes, [&](uint64_t scope) { return contains(set, scope); });
        scopes.push_back(set);
    }
};

/// Finds the rows that a query on some columns has to count. The columns are encoded like a scope, so that a scope is
/// checked with one or two integers.
class DistinctScopesMatcher {
public:
    DistinctScopesMatcher(int width, uint64_t columns) : _width(width) {
        char encoded[2 * sizeof(uint64_t)];
        memset(encoded, DistinctScopes::ZERO, sizeof(encoded));
        DistinctScopes::encode(columns, width, encoded);
        for (int i = 0; i < width; ++i) {
            encoded[i] = static_cast<char>(encoded[i] - DistinctScopes::ZERO);
        }
        for (int i = width; i < static_cast<int>(sizeof(encoded)); ++i) {
            encoded[i] = 0;
        }
        memcpy(_columns, encoded, sizeof(_columns));
    }

    /// Whether no scope contains all of the columns, which means that the row has to be counted.
    ALWAYS_INLINE bool is_first(const char* scopes, size_t size) const {
        for (const char* end = scopes + size; scopes != end; scopes += _width) {
            bool contains;
            if (_width == 4) {
                contains = _contains<uint32_t>(scopes, 4, _columns[0]);
            } else if (_width <= 8) {
                contains = _contains<uint64_t>(scopes, _width, _columns[0]);
            } else {
                contains = _contains<uint64_t>(scopes, 8, _columns[0]) &&
                           _contains<uint64_t>(scopes + 8, _width - 8, _columns[1]);
            }
            if (contains) {
                return false;
            }
        }
        return true;
    }

private:
    template <typename T>
    static ALWAYS_INLINE bool _contains(const char* scope, int size, uint64_t columns) {
        T value = static_cast<T>(ZEROS);
        if (size == sizeof(T)) {
            memcpy(&value, scope, sizeof(T));
        } else {
            memcpy(&value, scope, size);
        }
        // No character is less than ZERO, so nothing is borrowed from the next one.
        value = static_cast<T>(value - static_cast<T>(ZEROS));
        return (value & static_cast<T>(columns)) == static_cast<T>(columns);
    }

    static constexpr uint64_t ZEROS = 0x0101010101010101ULL * DistinctScopes::ZERO;

    const int _width;
    uint64_t _columns[2];
};

} // namespace doris::vectorized
