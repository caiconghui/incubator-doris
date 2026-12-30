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

package org.apache.doris.catalog;

import org.apache.doris.catalog.stream.OlapTableStreamWrapper;
import org.apache.doris.common.Pair;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableMap;

import java.util.Map;
import java.util.Optional;

/**
 * A lightweight wrapper base for read changelog of table
 */
public class OlapChangelogTableWrapper extends OlapTableWrapper {

    private final MaterializedIndexMeta changelogIndexMeta;
    private final Optional<OlapTableStreamWrapper> parent;
    // Partition id -> TSO range [start, end) of an @incr query. A null end means no upper bound.
    private final Map<Long, Pair<Long, Long>> partitionTsoRanges;

    public OlapChangelogTableWrapper(OlapTable originTable) {
        this(originTable, ImmutableMap.of());
    }

    public OlapChangelogTableWrapper(OlapTable originTable, Map<Long, Pair<Long, Long>> partitionTsoRanges) {
        super(originTable, originTable.getName(), originTable.getChangelogIndexMeta().getSchema(), KeysType.DUP_KEYS);
        this.changelogIndexMeta = originTable.getChangelogIndexMeta();
        Preconditions.checkNotNull(changelogIndexMeta, "changelog meta is null, table=%s", originTable.getName());
        this.setBaseIndexId(changelogIndexMeta.getIndexId());
        this.parent = Optional.empty();
        this.partitionTsoRanges = partitionTsoRanges;
    }

    public OlapChangelogTableWrapper(OlapTable originTable, OlapTableStreamWrapper parent) {
        super(originTable, originTable.getName(), originTable.getChangelogIndexMeta().getSchema(), KeysType.DUP_KEYS);
        this.changelogIndexMeta = originTable.getChangelogIndexMeta();
        Preconditions.checkNotNull(changelogIndexMeta, "changelog meta is null, table=%s", originTable.getName());
        this.setBaseIndexId(changelogIndexMeta.getIndexId());
        this.parent = Optional.of(parent);
        this.partitionTsoRanges = ImmutableMap.of();
    }

    @Override
    public long getBaseIndexId() {
        return changelogIndexMeta.getIndexId();
    }

    public static boolean isChangelogSyntheticColumn(Column column) {
        return column.getName().equals(Column.CHANGELOG_TSO_COL)
                || column.getName().equals(Column.CHANGELOG_LSN_COL);
    }

    @Override
    public MaterializedIndex getPartitionIndex(Partition partition, long indexId) {
        MaterializedIndex index = partition.getIndex(indexId);
        if (index != null) {
            return index;
        }
        // The changelog index meta does not exist as a partition index.
        // For scan range generation, reuse the base index's tablets.
        if (indexId == changelogIndexMeta.getIndexId()) {
            return partition.getIndex(originTable.getBaseIndexId());
        }
        return null;
    }

    public Optional<OlapTableStreamWrapper> getParent() {
        return parent;
    }

    public Map<Long, Pair<Long, Long>> getPartitionTsoRanges() {
        return partitionTsoRanges;
    }

    @Override
    public KeysType getKeysType() {
        return KeysType.DUP_KEYS;
    }
}
