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

package org.apache.doris.catalog.stream;

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.stream.OlapTableStream.PartitionStreamState;
import org.apache.doris.catalog.stream.OlapTableStreamUpdate.PartitionUpdate;
import org.apache.doris.changelog.ChangelogUtils;
import org.apache.doris.common.util.Util;
import org.apache.doris.thrift.TColumn;
import org.apache.doris.thrift.TPrimitiveType;
import org.apache.doris.tso.TSOTimestamp;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

// runtime-only class for unified query/insert experience, created when bind relation with OlapTableStream
public class OlapTableStreamWrapper extends OlapTable {
    private OlapTableStream stream;
    private OlapTable baseTable;
    private final KeysType keysType;
    // Stream state, base table version and TSO of every partition when the statement was planned. One statement
    // reads and commits the same range even if another consumer moves the stream in the meantime.
    private final Map<Long, PartitionReadState> partitionReadStates;
    // Changes at or before this TSO have expired. Null if the changelog of the base table never expires.
    private Long changelogCutoffTso;

    private static class PartitionReadState {
        private final PartitionStreamState streamState;
        private final long version;
        private final long tso;

        private PartitionReadState(PartitionStreamState streamState, Partition partition) {
            this.streamState = streamState;
            this.version = partition.getVisibleVersion();
            this.tso = partition.getTso();
        }
    }

    public OlapTableStreamWrapper(OlapTableStream stream, OlapTable baseTable) {
        super(stream.getId(), stream.getName(), stream.getFullSchema(), baseTable.getKeysType(),
                baseTable.getPartitionInfo(), baseTable.getDefaultDistributionInfo());
        // Inherit base table's qualifiedDbName so that wrapper.getDatabase() can resolve the
        // owning Database via Env.getCurrentInternalCatalog().getDbNullable(qualifiedDbName).
        // Otherwise downstream consumers (e.g. QueryPartitionCollector, partition routing,
        // MV partition compensation) treat the wrapper as having no database and silently
        // fall back to empty results when scanning the stream.
        setQualifiedDbName(baseTable.getQualifiedDbName());
        this.stream = stream;
        this.baseTable = baseTable;
        this.keysType = baseTable.getKeysType();
        this.partitionReadStates = baseTable.getPartitions().stream().collect(ImmutableMap.toImmutableMap(
                Partition::getId,
                partition -> new PartitionReadState(stream.getPartitionState(partition.getId()), partition)));
        this.getOrCreatTableProperty().setEnableUniqueKeyMergeOnWrite(baseTable.getEnableUniqueKeyMergeOnWrite());
    }

    @Override
    public List<Column> getBaseSchema(boolean full) {
        return baseTable.getBaseSchema(full);
    }

    @Override
    public List<Column> getBaseSchema() {
        return baseTable.getBaseSchema();
    }

    // for display
    public String getIndexNameById(long indexId) {
        // always returns base index name
        return baseTable.getName();
    }

    // for olap table to thrift
    @Override
    public void getColumnDesc(long selectedIndexId, List<TColumn> columnsDesc, List<String> keyColumnNames,
                              List<TPrimitiveType> keyColumnTypes) {
        baseTable.getColumnDesc(selectedIndexId, columnsDesc, keyColumnNames, keyColumnTypes);
    }

    @Override
    public int getIndexSchemaVersion(long indexId) {
        return baseTable.getIndexSchemaVersion(indexId);
    }

    // no need for pre agg on olap table stream
    @Override
    public boolean isDupKeysOrMergeOnWrite() {
        return false;
    }

    @Override
    public long getBaseIndexId() {
        return baseTable.getBaseIndexId();
    }

    @Override
    public MaterializedIndexMeta getIndexMetaByIndexId(long indexId) {
        return baseTable.getIndexMetaByIndexId(indexId);
    }

    @Override
    public List<Column> getSchemaByIndexId(Long indexId) {
        // here is base table indexId, we can ignore it and use olap table stream schema
        return getBaseSchema(Util.showHiddenColumns());
    }

    // override all partition methods, olap table stream inherit all partitions from base table
    @Override
    public Partition getPartition(String partitionName) {
        return baseTable.getPartition(partitionName);
    }

    @Override
    public Partition getPartition(long partitionId) {
        return baseTable.getPartition(partitionId);
    }

    @Override
    public Partition getPartition(String partitionName, boolean isTempPartition) {
        return baseTable.getPartition(partitionName, isTempPartition);
    }

    @Override
    public List<Long> getPartitionIds() {
        return baseTable.getPartitionIds();
    }

    public PartitionStreamState getPartitionState(Long partitionId) {
        return partitionReadStates.get(partitionId).streamState;
    }

    /** The version whose rows an initial read of this partition returns. It holds every change up to the TSO. */
    public long getPartitionVersion(Long partitionId) {
        return partitionReadStates.get(partitionId).version;
    }

    /** The inclusive end TSO of a read of this partition. */
    public long getPartitionTso(Long partitionId) {
        return partitionReadStates.get(partitionId).tso;
    }

    /** What consuming these partitions changes in the stream. */
    public OlapTableStreamUpdate getStreamUpdate(Collection<Long> partitionIds) {
        Map<Long, PartitionUpdate> updates = Maps.newHashMapWithExpectedSize(partitionIds.size());
        for (Long partitionId : partitionIds) {
            PartitionStreamState state = getPartitionState(partitionId);
            if (hasHistoricalData(partitionId)) {
                // The initial rows are those of the current version, so they include every change since the
                // stream was created. A negative previous offset tells that no offset was consumed yet.
                updates.put(partitionId, new PartitionUpdate(-state.getHistoricalTso(),
                        state.atOffset(getPartitionTso(partitionId))));
            } else if (hasUnconsumedData(partitionId)) {
                updates.put(partitionId, new PartitionUpdate(state.getOffset(),
                        state.atOffset(getPartitionTso(partitionId))));
            }
        }
        return new OlapTableStreamUpdate(updates);
    }

    private boolean hasUnconsumedData(Long partitionId) {
        return getPartition(partitionId).hasData()
                && !Objects.equals(getPartitionState(partitionId).getOffset(), getPartitionTso(partitionId));
    }

    private boolean hasHistoricalData(Long partitionId) {
        return getPartitionState(partitionId).getHistoricalTso() != null;
    }

    public void setChangelogCutoffTso(long changelogCutoffTso) {
        this.changelogCutoffTso = changelogCutoffTso;
    }

    /**
     * The inclusive start TSO of an incremental read of this partition, or null to read from the beginning.
     * A min_delta stream needs every change since its offset to fold a key correctly, so it fails once
     * the offset has expired. Other streams continue from the oldest change that is still retained.
     */
    public Long getIncrementalStartTso(Long partitionId) {
        // The offset is the last consumed TSO, so the next read starts right after it.
        Long startTso = TSOTimestamp.toExclusiveBound(getPartitionState(partitionId).getOffset());
        if (changelogCutoffTso == null) {
            return startTso;
        }
        return ChangelogUtils.effectiveStartTso(startTso, changelogCutoffTso,
                startTso != null && getStreamScanType() == BaseTableStream.StreamScanType.MIN_DELTA);
    }

    public Long getStreamDbId() {
        return stream.getDatabase().getId();
    }

    public Long getStreamId() {
        return stream.getId();
    }

    @Override
    public boolean hasDeleteSign() {
        return getDeleteSignColumn() != null;
    }

    @Override
    public boolean getEnableUniqueKeyMergeOnWrite() {
        return baseTable.getEnableUniqueKeyMergeOnWrite();
    }

    @Override
    public Collection<Partition> getPartitions() {
        return baseTable.getPartitions();
    }

    @Override
    public List<Long> selectNonEmptyPartitionIds(Collection<Long> partitionIds) {
        List<Long> nonEmptyIds = Lists.newArrayListWithCapacity(partitionIds.size());
        for (Long partitionId : partitionIds) {
            if (hasUnconsumedData(partitionId)) {
                nonEmptyIds.add(partitionId);
            }
        }
        return nonEmptyIds;
    }

    public List<Column> getChangelogSchema() {
        return baseTable.getChangelogIndexMeta().getSchema();
    }

    public List<Long> filterHistoryPartitionIds(List<Long> partitionIds) {
        return partitionIds.stream()
                .filter(this::hasHistoricalData)
                .collect(Collectors.toList());
    }

    public List<Long> filterIncrementalPartitionIds(List<Long> partitionIds) {
        return partitionIds.stream()
                .filter(partitionId -> !hasHistoricalData(partitionId) && hasUnconsumedData(partitionId))
                .collect(Collectors.toList());
    }

    public OlapTable getBaseTable() {
        return baseTable;
    }

    public BaseTableStream.StreamScanType getStreamScanType() {
        if (keysType == KeysType.DUP_KEYS) {
            return BaseTableStream.StreamScanType.APPEND_ONLY;
        }
        return stream.getStreamScanType();
    }
}
