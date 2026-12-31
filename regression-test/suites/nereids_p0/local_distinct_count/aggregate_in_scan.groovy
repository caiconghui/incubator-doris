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

// The scanners do the first phase of an aggregation with a local distinct count. They group by dictionary codes, so
// the cases are about the ways in which a group by column can be stored and used.
suite("aggregate_in_scan") {
    def createTable = { String name, String properties ->
        sql "DROP TABLE IF EXISTS ${name}"
        sql """
            CREATE TABLE ${name} (
                uv_id BIGINT NOT NULL,
                pv_id BIGINT NOT NULL,
                dt DATE NOT NULL,
                name VARCHAR(16) NOT NULL,
                nullable_name VARCHAR(16) NULL,
                text STRING NULL,
                fixed_name CHAR(8) NOT NULL,
                unique_name VARCHAR(64) NOT NULL,
                small TINYINT NULL,
                price DOUBLE NULL,
                amount DECIMAL(18, 2) NULL
            )
            DUPLICATE KEY(uv_id, pv_id)
            PARTITION BY RANGE(dt) (
                PARTITION p1 VALUES LESS THAN ('2026-01-02'),
                PARTITION p2 VALUES LESS THAN ('2026-01-03')
            )
            DISTRIBUTED BY HASH(uv_id) BUCKETS 2
            PROPERTIES ("replication_num" = "1", "disable_auto_compaction" = "true" ${properties})
        """
        // The first load does not have the words of the later ones, and the files overlap.
        for (int i = 0; i < 3; i++) {
            sql """
                INSERT INTO ${name}
                SELECT number % 700, number % 7000, date_add('2026-01-01', INTERVAL number % 2 DAY),
                       concat('n', number % ${3 + 4 * i}),
                       if(number % 5 = 0, NULL, concat('', number % ${2 + 3 * i})),
                       if(number % 7 = 0, NULL, if(number % 7 = 1, '', concat('t', number % 11))),
                       concat('f', number % 4), concat('unique value ', number),
                       if(number % 6 = 0, NULL, number % 6), if(number % 9 = 0, NULL, number % 3 - 1), number % 97
                FROM numbers("number" = "30000") WHERE number % 3 = ${i}
            """
        }
    }
    createTable("aggregate_in_scan_t", ', "functional_dependencies" = "pv_id->uv_id"')
    createTable("aggregate_in_scan_plain", "")
    sql "DROP TABLE IF EXISTS aggregate_in_scan_names"
    sql """
        CREATE TABLE aggregate_in_scan_names (name VARCHAR(16) NULL, title VARCHAR(16) NULL)
        DUPLICATE KEY(name) DISTRIBUTED BY HASH(name) BUCKETS 1 PROPERTIES ("replication_num" = "1")
    """
    sql "INSERT INTO aggregate_in_scan_names VALUES ('n1', 'one'), ('n5', 'five'), ('1', 'number')"

    def counts = "COUNT(DISTINCT uv_id), COUNT(DISTINCT pv_id), COUNT(*), SUM(amount)"
    def groupBy = { String columns, String where = "TRUE" ->
        "SELECT ${columns}, ${counts} FROM %s WHERE ${where} GROUP BY ${columns} ORDER BY ${columns}"
    }
    def all = "dt, name, nullable_name, text, fixed_name, small, price"
    def queries = [
        name                : groupBy("dt, name"),
        nullable            : groupBy("dt, nullable_name"),
        text                : groupBy("dt, text"),
        fixed_length        : groupBy("dt, fixed_name, small, price"),
        all_columns         : groupBy(all, "uv_id < 100 AND amount < 50"),
        without_key         : "SELECT ${counts} FROM %s WHERE dt = '2026-01-02' AND name != 'n1'",
        no_rows             : "SELECT ${counts} FROM %s WHERE dt = '2026-01-02' AND name = 'x'",
        // A group by column is also filtered, with a predicate that the storage layer evaluates or not.
        filtered            : groupBy("dt, name", "name IN ('n1', 'n5', 'n9')"),
        filtered_range      : groupBy("dt, name", "name >= 'n3' AND nullable_name < '3'"),
        filtered_nullable   : groupBy("dt, nullable_name", "nullable_name > '0' AND name != 'n7'"),
        filtered_twice      : groupBy("dt, name, text", "name < 'n7' AND text != 't2' AND length(concat(nullable_name, fixed_name)) > 3"),
        filtered_by_function: groupBy("dt, name", "length(concat(name, text)) > 3"),
        filtered_null       : groupBy("dt, nullable_name", "nullable_name IS NULL OR name = 'n2'"),
        // A group by column is also the input of an expression or of an aggregate function.
        used_twice          : """SELECT dt, name, upper(name), MIN(name), MAX(text), COUNT(text), COUNT(DISTINCT pv_id)
            FROM %s GROUP BY dt, name, upper(name) ORDER BY dt, name""",
        expression_key      : """SELECT dt, substr(name, 2, 1) k, price + 1 p, COUNT(DISTINCT uv_id) FROM %s
            GROUP BY dt, k, p ORDER BY dt, k, p""",
        conditional         : """SELECT dt, name, COUNT(DISTINCT if(text = 't3', pv_id, NULL)), AVG(price),
            MIN(small), MAX(amount), SUM(if(fixed_name = 'f1', amount, 0)) FROM %s GROUP BY dt, name ORDER BY dt, name""",
        any_value           : """SELECT dt, name, ANY_VALUE(substr(name, 1, 1)), ANY_VALUE(dt), COUNT(DISTINCT pv_id)
            FROM %s GROUP BY dt, name ORDER BY dt, name""",
        // The runtime filter of the join is applied to the scan.
        runtime_filter      : """SELECT a.*, title FROM (${groupBy("dt, name").split(" ORDER BY ")[0]}) a
            JOIN aggregate_in_scan_names b ON a.name = b.name ORDER BY dt, a.name""",
        // The values are in a hash set, because the rows are not ordered by them.
        distribution_key    : """SELECT dt, uv_id, name, COUNT(DISTINCT small), COUNT(DISTINCT text), COUNT(DISTINCT pv_id)
            FROM %s WHERE uv_id < 30 GROUP BY dt, uv_id, name ORDER BY dt, uv_id, name""",
        only_hash_sets      : """SELECT dt, uv_id, COUNT(DISTINCT small), COUNT(DISTINCT text) FROM %s
            WHERE uv_id < 50 GROUP BY dt, uv_id ORDER BY dt, uv_id""",
        having              : """SELECT dt, name, COUNT(DISTINCT pv_id) n FROM %s GROUP BY dt, name
            HAVING n > 500 ORDER BY dt, name""",
        limited             : """SELECT dt, name, COUNT(DISTINCT pv_id) FROM %s GROUP BY dt, name
            ORDER BY dt, name LIMIT 7""",
        no_dictionary       : """SELECT dt, unique_name, COUNT(DISTINCT pv_id) FROM %s WHERE pv_id % 1000 = 7
            GROUP BY dt, unique_name ORDER BY dt, unique_name""",
        // More groups than one batch has rows
        many_groups         : """SELECT COUNT(*), SUM(n), MIN(unique_name), MAX(unique_name) FROM (
            SELECT dt, unique_name, COUNT(DISTINCT pv_id) n FROM %s GROUP BY dt, unique_name) t""",
    ]

    explain {
        sql(queries.name.replace("%s", "aggregate_in_scan_t"))
        contains "multi_distinct_count_clustered"
    }
    queries.each { name, query ->
        def expected = sql(query.replace("%s", "aggregate_in_scan_plain"))
        for (int instances : [0, 1, 4]) {
            sql "SET parallel_pipeline_task_num = ${instances}"
            assertEquals(expected, sql(query.replace("%s", "aggregate_in_scan_t")), "${name}, ${instances} instances")
        }
        "qt_${name}"(query.replace("%s", "aggregate_in_scan_t"))
    }

    // Many groups, although each group by column has few values. The scanners return about as many groups as they read
    // rows, so the groups are not merged before the exchange, and the final aggregation numbers the values.
    sql "DROP TABLE IF EXISTS aggregate_in_scan_many"
    sql """
        CREATE TABLE aggregate_in_scan_many (
            uv_id BIGINT NOT NULL, dt DATE NOT NULL, a VARCHAR(16) NULL, b VARCHAR(16) NOT NULL,
            c SMALLINT NOT NULL, d VARCHAR(64) NOT NULL
        )
        DUPLICATE KEY(uv_id)
        PARTITION BY RANGE(dt) (
            PARTITION p1 VALUES LESS THAN ('2026-01-02'),
            PARTITION p2 VALUES LESS THAN ('2026-01-03')
        )
        DISTRIBUTED BY HASH(uv_id) BUCKETS 3
        PROPERTIES ("replication_num" = "1")
    """
    sql """
        INSERT INTO aggregate_in_scan_many
        SELECT number % 1009, date_add('2026-01-01', INTERVAL number % 2 DAY),
               if(number % 60 = 0, NULL, concat('a', number % 60)), concat('b', number DIV 60 % 100),
               number DIV 6000 % 100, concat('d', number % 300000)
        FROM numbers("number" = "1000000")
    """
    // The result of the same groups from one long string, which is not numbered.
    def groupedBy = { String columns, String key ->
        """SELECT COUNT(*), SUM(n), SUM(uv), COUNT(a), MIN(a), MAX(b), SUM(c), SUM(crc32(concat(a, b, d)) * uv)
            FROM (SELECT ${columns}, COUNT(*) n, COUNT(DISTINCT uv_id) uv FROM aggregate_in_scan_many GROUP BY ${key}) t"""
    }
    for (int instances : [1, 4]) {
        sql "SET parallel_pipeline_task_num = ${instances}"
        assertEquals(sql(groupedBy("ANY_VALUE(a) a, ANY_VALUE(b) b, ANY_VALUE(c) c, 'x' d",
                                   "concat_ws('|', dt, ifnull(a, 'NULL'), b, c)")),
                     sql(groupedBy("a, b, c, 'x' d", "dt, a, b, c")), "few values, ${instances} instances")
        assertEquals(sql(groupedBy("ANY_VALUE(a) a, ANY_VALUE(b) b, ANY_VALUE(c) c, ANY_VALUE(d) d",
                                   "concat_ws('|', dt, ifnull(a, 'NULL'), b, c, d)")),
                     sql(groupedBy("a, b, c, d", "dt, a, b, c, d")), "many values, ${instances} instances")
    }
    qt_many_groups_of_few_values(groupedBy("a, b, c, 'x' d", "dt, a, b, c"))
    qt_many_groups_of_many_values(groupedBy("a, b, c, d", "dt, a, b, c, d"))
}
