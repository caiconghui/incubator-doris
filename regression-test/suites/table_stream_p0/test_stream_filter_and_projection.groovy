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

suite("test_stream_filter_and_projection", "nonConcurrent") {
    sql "DROP STREAM IF EXISTS test_stream_filter_append_only FORCE"
    sql "DROP STREAM IF EXISTS test_stream_filter_min_delta FORCE"
    sql "DROP STREAM IF EXISTS test_stream_filter_initial FORCE"
    sql "DROP TABLE IF EXISTS test_stream_filter_base FORCE"
    sql "DROP TABLE IF EXISTS test_stream_filter_sink FORCE"

    sql """
        CREATE TABLE test_stream_filter_base (
            id INT NOT NULL,
            name VARCHAR(16),
            amount DECIMAL(10, 2)
        )
        UNIQUE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 4
        PROPERTIES (
            "replication_num" = "1",
            "enable_unique_key_merge_on_write" = "true",
            "changelog.enable" = "true",
            "changelog.need_historical_value" = "true"
        )
    """
    sql """
        CREATE TABLE test_stream_filter_sink (id INT NOT NULL, name VARCHAR(16))
        DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql "INSERT INTO test_stream_filter_base VALUES (1, 'a', 1.00), (2, 'b', 2.00)"
    sql """CREATE STREAM test_stream_filter_append_only ON TABLE test_stream_filter_base
        PROPERTIES ("type" = "append_only", "show_initial_rows" = "false")"""
    sql """CREATE STREAM test_stream_filter_min_delta ON TABLE test_stream_filter_base
        PROPERTIES ("type" = "min_delta", "show_initial_rows" = "false")"""
    sql """CREATE STREAM test_stream_filter_initial ON TABLE test_stream_filter_base
        PROPERTIES ("type" = "min_delta", "show_initial_rows" = "true")"""
    sql "INSERT INTO test_stream_filter_base VALUES (1, 'a2', 1.50), (3, 'c', 3.00), (4, 'd', 4.00)"

    for (def stream : ["append_only", "min_delta", "initial"]) {
        // No column is read, only value columns are read, and the filter is on a column not returned.
        "qt_${stream}_count" "SELECT count(*) FROM test_stream_filter_${stream}"
        "order_qt_${stream}_value" "SELECT name FROM test_stream_filter_${stream}"
        "order_qt_${stream}_key_filter" "SELECT name FROM test_stream_filter_${stream} WHERE id = 3"
        "order_qt_${stream}_value_filter" "SELECT id FROM test_stream_filter_${stream} WHERE amount > 3.50"
        "order_qt_${stream}_type_filter" """SELECT id, name FROM test_stream_filter_${stream}
            WHERE __DORIS_STREAM_CHANGE_TYPE_COL__ = 'APPEND'"""
    }

    // The new column has different unique ids in the base index and in the changelog index.
    sql "ALTER TABLE test_stream_filter_base ADD COLUMN note VARCHAR(16) DEFAULT 'none'"
    sql "INSERT INTO test_stream_filter_base VALUES (4, 'd2', 4.50, 'x'), (5, 'e', 5.00, 'y')"
    for (def stream : ["append_only", "min_delta", "initial"]) {
        "order_qt_${stream}_added_column" "SELECT note, id FROM test_stream_filter_${stream} WHERE id >= 4"
    }

    // Consuming with a filter writes the matching rows, and consumes the others too.
    sql "INSERT INTO test_stream_filter_sink SELECT id, name FROM test_stream_filter_append_only WHERE id = 5"
    order_qt_sink "SELECT * FROM test_stream_filter_sink"
    qt_consumed "SELECT count(*) FROM test_stream_filter_append_only"
}
