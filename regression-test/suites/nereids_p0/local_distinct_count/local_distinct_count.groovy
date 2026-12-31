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

suite("local_distinct_count") {
    sql "DROP TABLE IF EXISTS local_distinct_count_t"
    sql """
        CREATE TABLE local_distinct_count_t (
            uv_id BIGINT NOT NULL,
            pv_id BIGINT NOT NULL,
            pv_1_id BIGINT NOT NULL,
            order_id VARCHAR(32) NULL,
            item_id BIGINT NOT NULL,
            dt DATE NOT NULL,
            type VARCHAR(16) NOT NULL,
            c1 VARCHAR(16) NOT NULL,
            c2 VARCHAR(16) NOT NULL,
            amount DECIMAL(18, 2)
        )
        DUPLICATE KEY(uv_id, pv_id, pv_1_id)
        PARTITION BY RANGE(dt) (
            PARTITION p1 VALUES LESS THAN ('2026-01-02'),
            PARTITION p2 VALUES LESS THAN ('2026-01-03'),
            PARTITION p3 VALUES LESS THAN ('2026-01-04')
        )
        DISTRIBUTED BY HASH(uv_id) BUCKETS 3
        PROPERTIES (
            "replication_num" = "1",
            "disable_auto_compaction" = "true",
            "functional_dependencies" = "pv_1_id->pv_id,pv_id->uv_id,order_id->uv_id,c2->c1"
        )
    """

    // Every load is one sorted file per tablet. The same users, page views and orders appear in all of them, so the
    // scan has to merge the files to keep the order.
    for (int i = 0; i < 4; i++) {
        sql """
            INSERT INTO local_distinct_count_t
            SELECT uv_id, pv_id, pv_1_id, if(pv_id % 5 = 0, NULL, concat('o', uv_id * 10 + pv_1_id % 7)),
                   pv_1_id % 40, date_add('2026-01-01', INTERVAL pv_1_id % 3 DAY),
                   if(pv_id % 3 = 0, 'web', 'app'), concat('a', uv_id % 2), concat('b', uv_id % 6), pv_1_id % 100
            FROM (
                SELECT number % 6000 AS pv_1_id, (number % 6000) % 1500 AS pv_id,
                       ((number % 6000) % 1500) % 400 AS uv_id
                FROM numbers("number" = "20000")
                WHERE number % 4 = ${i}
            ) t
        """
    }

    def nested = """
        SELECT dt, c1, c2, COUNT(DISTINCT pv_1_id) AS pv_1_count, COUNT(DISTINCT pv_id) AS pv_count,
               COUNT(DISTINCT uv_id) AS uv_count, SUM(amount) AS expo_sum
        FROM local_distinct_count_t
        WHERE dt >= '2026-01-01' AND dt < '2026-01-04' AND type = 'app'
        GROUP BY dt, c1, c2
        ORDER BY dt, c1, c2"""
    def segmented = """
        SELECT dt, type, COUNT(DISTINCT order_id), COUNT(DISTINCT uv_id), COUNT(order_id)
        FROM local_distinct_count_t GROUP BY dt, type ORDER BY dt, type"""
    def onlySegmented = """
        SELECT dt, COUNT(DISTINCT order_id) FROM local_distinct_count_t GROUP BY dt ORDER BY dt"""
    def disjoint = """
        SELECT dt, uv_id, COUNT(DISTINCT item_id) FROM local_distinct_count_t WHERE uv_id < 20
        GROUP BY dt, uv_id ORDER BY dt, uv_id"""
    // The key ranges of the IN lists are not sorted.
    def keyRanges = """
        SELECT dt, COUNT(DISTINCT pv_id), COUNT(DISTINCT pv_1_id) FROM local_distinct_count_t
        WHERE uv_id IN (7, 3, 11, 200) AND pv_id IN (407, 7, 3, 403, 803, 411, 1000, 600) GROUP BY dt ORDER BY dt"""
    def acrossPartitions = """
        SELECT c1, COUNT(DISTINCT uv_id), COUNT(DISTINCT pv_id) FROM local_distinct_count_t GROUP BY c1 ORDER BY c1"""
    def oneDay = """
        SELECT c1, COUNT(DISTINCT uv_id), COUNT(DISTINCT pv_id) FROM local_distinct_count_t
        WHERE dt = '2026-01-02' GROUP BY c1 ORDER BY c1"""
    def topn = """
        SELECT dt, c2, COUNT(DISTINCT pv_id) FROM local_distinct_count_t GROUP BY dt, c2 ORDER BY dt, c2 LIMIT 5"""
    def queries = [nested: nested, segmented: segmented, only_segmented: onlySegmented, disjoint: disjoint,
                   key_ranges: keyRanges, across_partitions: acrossPartitions, one_day: oneDay, topn: topn]

    explain {
        sql(nested)
        contains "multi_distinct_count_clustered"
        contains "KEY ORDERED: 3"
        notContains "STREAMING"
    }
    explain {
        sql(segmented)
        contains "multi_distinct_count_segmented"
        contains "KEY ORDERED: 1"
    }
    explain {
        sql(onlySegmented)
        contains "multi_distinct_count_segmented"
    }
    explain {
        sql(disjoint)
        contains "multi_distinct_count_distribute_key"
    }
    explain {
        sql(acrossPartitions)
        notContains "KEY ORDERED"
    }
    explain {
        sql(oneDay)
        contains "multi_distinct_count_clustered"
    }

    for (def instances : [1, 4, 16]) {
        sql "SET parallel_pipeline_task_num = ${instances}"
        queries.each { name, query ->
            "order_qt_${name}_${instances}"(query)
        }
    }
    sql "SET enable_local_distinct_count = false"
    queries.each { name, query ->
        "order_qt_${name}_off"(query)
    }
    // The results must not depend on the switch.
    queries.each { name, query ->
        sql "SET enable_local_distinct_count = false"
        def expected = sql query
        sql "SET enable_local_distinct_count = true"
        def actual = sql query
        assertEquals(expected, actual)
    }

    // The property can be changed, and the columns in it can not be renamed or dropped.
    test {
        sql "ALTER TABLE local_distinct_count_t RENAME COLUMN order_id order_no"
        exception "is used in the table property"
    }
    test {
        sql "ALTER TABLE local_distinct_count_t DROP COLUMN order_id"
        exception "is used in the table property"
    }
    test {
        sql """ALTER TABLE local_distinct_count_t SET ("functional_dependencies" = "nothing->uv_id")"""
        exception "Unknown column"
    }
    sql """ALTER TABLE local_distinct_count_t SET ("functional_dependencies" = "")"""
    explain {
        sql(nested)
        notContains "KEY ORDERED"
    }
    sql """
        ALTER TABLE local_distinct_count_t
        SET ("functional_dependencies" = "pv_1_id->pv_id,pv_id->uv_id,order_id->uv_id,c2->c1")
    """
    explain {
        sql(nested)
        contains "KEY ORDERED: 3"
    }
}
