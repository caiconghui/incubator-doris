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

suite("scoped_distinct_count") {
    String db = context.config.getDbNameByFile(context.file)

    sql "DROP MATERIALIZED VIEW IF EXISTS scoped_distinct_count_mv"
    sql "DROP TABLE IF EXISTS scoped_distinct_count_raw"
    sql """
        CREATE TABLE scoped_distinct_count_raw (
            dt DATE NOT NULL,
            type VARCHAR(16) NOT NULL,
            c1 VARCHAR(16) NOT NULL,
            c2 VARCHAR(16) NOT NULL,
            os VARCHAR(16) NULL,
            city INT NOT NULL,
            uv_id BIGINT NOT NULL,
            pv_id BIGINT NOT NULL,
            amount DECIMAL(18, 2)
        )
        DUPLICATE KEY(dt, type)
        DISTRIBUTED BY HASH(uv_id) BUCKETS 3
        PROPERTIES ("replication_num" = "1")
    """
    sql """
        INSERT INTO scoped_distinct_count_raw
        SELECT date_add('2026-01-01', INTERVAL n % 3 DAY), if(murmur_hash3_32(n, 1) % 3 = 0, 'web', 'app'),
               concat('a', abs(murmur_hash3_32(n, 2)) % 6 % 2), concat('b', abs(murmur_hash3_32(n, 2)) % 6),
               if(n % 7 = 0, NULL, concat('os', abs(murmur_hash3_32(n, 3)) % 3)), abs(murmur_hash3_32(n, 4)) % 5,
               abs(murmur_hash3_32(n, 5)) % 500, abs(murmur_hash3_32(n, 6)) % 3000, n % 100
        FROM (SELECT number AS n FROM numbers("number" = "20000")) t
    """

    sql "DROP TABLE IF EXISTS scoped_distinct_count_t"
    sql """
        CREATE TABLE scoped_distinct_count_t (
            dt DATE NOT NULL,
            type VARCHAR(16) NOT NULL,
            c1 VARCHAR(16) NOT NULL,
            c2 VARCHAR(16) NOT NULL,
            os VARCHAR(16) NULL,
            city INT NOT NULL,
            uv_id BIGINT NOT NULL,
            pv_id BIGINT NOT NULL,
            amount DECIMAL(18, 2),
            uv_scopes VARCHAR(65533) NOT NULL,
            pv_scopes VARCHAR(65533) NOT NULL
        )
        DUPLICATE KEY(dt, type, c1, c2)
        PARTITION BY RANGE(dt) (
            PARTITION p1 VALUES LESS THAN ('2026-01-02'),
            PARTITION p2 VALUES LESS THAN ('2026-01-03'),
            PARTITION p3 VALUES LESS THAN ('2026-01-04')
        )
        DISTRIBUTED BY HASH(uv_id) BUCKETS 3
        PROPERTIES (
            "replication_num" = "1",
            "functional_dependencies" = "c2->c1",
            "distinct_scopes" = "uv_id->uv_scopes, pv_id->pv_scopes; partition by dt; dimensions type, c1, c2, os, city"
        )
    """
    sql """
        INSERT INTO scoped_distinct_count_t
        SELECT dt, type, c1, c2, os, city, uv_id, pv_id, amount,
               distinct_scopes(type, c1, c2, os, city) OVER (PARTITION BY dt, uv_id ORDER BY pv_id),
               distinct_scopes(type, c1, c2, os, city) OVER (PARTITION BY dt, pv_id ORDER BY uv_id)
        FROM scoped_distinct_count_raw
    """
    qt_scopes """
        SELECT distinct_scopes(a, b) OVER (PARTITION BY x ORDER BY i) FROM (
            SELECT 1 x, 1 i, 'a' a, 1 b UNION ALL SELECT 1, 2, 'b', 2 UNION ALL SELECT 1, 3, 'a', 2
            UNION ALL SELECT 1, 4, 'a', 1 UNION ALL SELECT 2, 5, NULL, 1 UNION ALL SELECT 2, 6, NULL, 2) t
        ORDER BY i
    """
    test {
        sql "SELECT is_first_in_scope(uv_scopes, 61, 1) FROM scoped_distinct_count_t"
        exception "must be 1 to"
    }

    // rewritten: every filter is on the columns of group by, or fixes a column
    def rewritten = [
        dims: """SELECT dt, c1, c2, COUNT(DISTINCT pv_id), COUNT(DISTINCT uv_id), SUM(amount) FROM TBL
                 WHERE dt < '2026-01-03' AND type = 'app' GROUP BY dt, c1, c2""",
        nullable_dim: "SELECT dt, os, COUNT(DISTINCT uv_id) FROM TBL GROUP BY dt, os",
        constants: "SELECT COUNT(DISTINCT uv_id) FROM TBL WHERE dt = '2026-01-02' AND os = 'os1' AND city = 3",
        no_rows: "SELECT COUNT(DISTINCT uv_id) FROM TBL WHERE dt = '2026-01-02' AND os = 'nothing'",
        filter_on_group: """SELECT dt, city, COUNT(DISTINCT uv_id), COUNT(*) FROM TBL
                            WHERE city IN (1, 3) AND city != 1 GROUP BY dt, city"""
    ]
    // not rewritten: the scopes do not tell what is needed
    def fallback = [
        in_filter: "SELECT dt, COUNT(DISTINCT uv_id) FROM TBL WHERE city IN (1, 3) GROUP BY dt",
        is_null: "SELECT dt, COUNT(DISTINCT uv_id) FROM TBL WHERE os IS NULL OR os = 'os2' GROUP BY dt",
        across_days: "SELECT c1, COUNT(DISTINCT uv_id) FROM TBL GROUP BY c1",
        other_filter: "SELECT dt, COUNT(DISTINCT uv_id) FROM TBL WHERE amount > 50 GROUP BY dt"
    ]
    rewritten.each { name, query ->
        explain {
            sql(query.replace("TBL", "scoped_distinct_count_t"))
            contains "is_first_in_scope"
        }
    }
    fallback.each { name, query ->
        explain {
            sql(query.replace("TBL", "scoped_distinct_count_t"))
            notContains "is_first_in_scope"
        }
    }
    (rewritten + fallback).each { name, query ->
        "order_qt_${name}"(query.replace("TBL", "scoped_distinct_count_t"))
        "order_qt_${name}_raw"(query.replace("TBL", "scoped_distinct_count_raw"))
        def expected = (sql query.replace("TBL", "scoped_distinct_count_raw")).collect { it.toString() }.sort()
        def actual = (sql query.replace("TBL", "scoped_distinct_count_t")).collect { it.toString() }.sort()
        assertEquals(expected, actual)
    }

    // One view answers every combination of its dimensions: type, c1, c2 and os, which is the bitmap 15.
    sql "ANALYZE TABLE scoped_distinct_count_t WITH SYNC"
    create_async_mv(db, "scoped_distinct_count_mv", """
        SELECT dt, type, c1, c2, os, narrow_scopes(uv_scopes, 5, 15) AS uv_scopes,
               narrow_scopes(pv_scopes, 5, 15) AS pv_scopes, COUNT(*) AS row_count, SUM(amount) AS amount
        FROM scoped_distinct_count_t
        GROUP BY dt, type, c1, c2, os, narrow_scopes(uv_scopes, 5, 15), narrow_scopes(pv_scopes, 5, 15)""")
    for (def name : ["dims", "nullable_dim"]) {
        def query = rewritten[name]
        mv_rewrite_success_without_check_chosen(query.replace("TBL", "scoped_distinct_count_t"),
                "scoped_distinct_count_mv")
        "order_qt_${name}_mv"(query.replace("TBL", "scoped_distinct_count_t"))
    }
    // count(*) of no rows is 0 with the view too
    def noRows = "SELECT COUNT(DISTINCT uv_id), COUNT(*) FROM scoped_distinct_count_t WHERE dt = '2026-01-02' AND os = 'x'"
    mv_rewrite_success_without_check_chosen(noRows, "scoped_distinct_count_mv")
    order_qt_no_rows_mv noRows
    // The view does not have city.
    mv_rewrite_fail(rewritten["constants"].replace("TBL", "scoped_distinct_count_t"), "scoped_distinct_count_mv")

    // The scan computes is_first_in_scope from the dictionary of the scopes. concat(s, '') prevents that.
    for (def tbl : ["scoped_distinct_count_dict", "scoped_distinct_count_dict_unique"]) {
        def unique = tbl.endsWith("unique")
        sql "DROP TABLE IF EXISTS ${tbl}"
        sql """
            CREATE TABLE ${tbl} (
                id INT NOT NULL,
                k INT NOT NULL,
                few VARCHAR(16) NOT NULL,
                many STRING NOT NULL,
                can_be_null VARCHAR(16) NULL
            )
            ${unique ? "UNIQUE" : "DUPLICATE"} KEY(id)
            DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES ("replication_num" = "1"
                ${unique ? ', "enable_unique_key_merge_on_write" = "true"' : ""})
        """
        // The values of many do not fit into a dictionary.
        sql """
            INSERT INTO ${tbl}
            SELECT number, number % 10, if(number % 3 = 0, '', cast(number % 50 AS STRING)),
                   concat(cast(number AS STRING), repeat('0', 20)), if(number % 4 = 0, NULL, cast(number % 9 AS STRING))
            FROM numbers("number" = "100000")
        """
        sql "INSERT INTO ${tbl} VALUES (100001, 1, '', '', NULL), (7, 3, '12', '3', '1')"
        sql "DELETE FROM ${tbl} WHERE few = '17'"
        def queries = [
            few: "SELECT k, SUM(is_first_in_scope(ARG(few), 4, 5)), COUNT(*) FROM ${tbl} GROUP BY k",
            many: "SELECT k, SUM(is_first_in_scope(ARG(many), 4, 5)) FROM ${tbl} GROUP BY k",
            can_be_null: "SELECT k, SUM(is_first_in_scope(ARG(can_be_null), 4, 5)) FROM ${tbl} GROUP BY k",
            two_functions: """SELECT SUM(is_first_in_scope(ARG(few), 4, 1)), SUM(is_first_in_scope(ARG(few), 4, 2)),
                              SUM(is_first_in_scope(ARG(many), 4, 2)) FROM ${tbl} WHERE k IN (2, 3, 5)""",
            other_use: """SELECT few, MAX(few), SUM(is_first_in_scope(ARG(few), 4, 3)) FROM ${tbl}
                          WHERE k < 5 GROUP BY few""",
            filter_on_scopes: "SELECT SUM(is_first_in_scope(ARG(few), 4, 3)) FROM ${tbl} WHERE few > '2' AND k != 3",
            expression_filter: """SELECT SUM(is_first_in_scope(ARG(few), 4, 3)) FROM ${tbl}
                                  WHERE length(few) + k > 4 AND k > 1""",
            function_filter: """SELECT k, SUM(is_first_in_scope(ARG(few), 4, 3)) FROM ${tbl}
                                WHERE is_first_in_scope(few, 4, 3) = 1 AND abs(k) > 1 GROUP BY k""",
            no_rows: "SELECT SUM(is_first_in_scope(ARG(few), 4, 3)) FROM ${tbl} WHERE k = 77"
        ]
        queries.each { name, query ->
            explain {
                sql(query.replaceAll("ARG\\((\\w+)\\)", '$1'))
                check { plan -> plan =~ /is_first_in_scope\(\w+, 4, \d\)\[#/ }
            }
            "order_qt_${tbl}_${name}"(query.replaceAll("ARG\\((\\w+)\\)", '$1'))
            "order_qt_${tbl}_${name}_check"(query.replaceAll("ARG\\((\\w+)\\)", "concat(\$1, '')"))
        }
    }
    test {
        sql "SELECT SUM(is_first_in_scope(few, 13, 1)) FROM scoped_distinct_count_dict"
        exception "do not have 13 dimensions"
    }
}
