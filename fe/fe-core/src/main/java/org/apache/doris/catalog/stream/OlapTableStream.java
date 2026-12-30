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
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.UserException;
import org.apache.doris.common.io.Text;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.thrift.TCell;
import org.apache.doris.thrift.TRow;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.gson.annotations.SerializedName;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

public class OlapTableStream extends BaseTableStream {

    @SerializedName("ps")
    private Map<Long, PartitionStreamState> partitionStates = new HashMap<>();

    /** One committed consumption state of a partition. Its fields are persisted and replaced together. */
    public static class PartitionStreamState {
        // Persisted in the format of later versions, which estimate stream rows from the two counts.
        private static final long UNKNOWN_ROW_COUNT = -1;

        private static final PartitionStreamState INITIAL_STATE =
                new PartitionStreamState(null, -1, null, null);

        // TSO of the last consumed change, null if nothing was consumed yet.
        @SerializedName("o")
        private final Long offset;
        @SerializedName("ct")
        private final long consumptionTime;
        // TSO of the initial rows that show_initial_rows still has to return, null once they are consumed.
        @SerializedName("ht")
        private final Long historicalTso;
        // Partition version of the initial rows, set together with historicalTso.
        @SerializedName("hv")
        private final Long historicalVersion;
        @SerializedName("brc")
        private final long baseRowCount = UNKNOWN_ROW_COUNT;
        @SerializedName("crc")
        private final long changelogRowCount = UNKNOWN_ROW_COUNT;

        private PartitionStreamState(Long offset, long consumptionTime, Long historicalTso, Long historicalVersion) {
            this.offset = offset;
            this.consumptionTime = consumptionTime;
            this.historicalTso = historicalTso;
            this.historicalVersion = historicalVersion;
        }

        public static PartitionStreamState initial() {
            return INITIAL_STATE;
        }

        public Long getOffset() {
            return offset;
        }

        public long getConsumptionTime() {
            return consumptionTime;
        }

        public Long getHistoricalTso() {
            return historicalTso;
        }

        public Long getHistoricalVersion() {
            return historicalVersion;
        }

        public PartitionStreamState atOffset(Long nextOffset) {
            return new PartitionStreamState(nextOffset, consumptionTime, null, null);
        }

        public PartitionStreamState atHistory(Long tso, Long version) {
            return new PartitionStreamState(null, consumptionTime, tso, version);
        }

        public PartitionStreamState committedAt(long timestamp) {
            return new PartitionStreamState(offset, timestamp, historicalTso, historicalVersion);
        }

        @Override
        public boolean equals(Object other) {
            if (!(other instanceof PartitionStreamState)) {
                return false;
            }
            PartitionStreamState state = (PartitionStreamState) other;
            return Objects.equals(offset, state.offset) && consumptionTime == state.consumptionTime
                    && Objects.equals(historicalTso, state.historicalTso)
                    && Objects.equals(historicalVersion, state.historicalVersion);
        }

        @Override
        public int hashCode() {
            return Objects.hash(offset, consumptionTime, historicalTso, historicalVersion);
        }
    }

    public PartitionStreamState getPartitionState(long partitionId) {
        return partitionStates.getOrDefault(partitionId, PartitionStreamState.initial());
    }

    // for persist
    public OlapTableStream() {
        super();
    }

    public OlapTableStream(long id, String streamName, TableIf baseTable) {
        super(id, streamName, baseTable);
        Preconditions.checkArgument(baseTable instanceof OlapTable);
    }

    public OlapTableStream(String streamName, TableIf baseTable) {
        this(-1, streamName, baseTable);
    }

    @Override
    public String getTableStreamType() {
        return "OLAP_TABLE_STREAM";
    }

    @Override
    public OlapTable getBaseTableNullable() {
        TableIf baseTable = super.getBaseTableNullable();
        if (baseTable == null || !(baseTable instanceof OlapTable)) {
            return null;
        }
        return (OlapTable) baseTable;
    }

    @Override
    protected List<Column> generateDynamicSchema() {
        OlapTable baseTable = getBaseTableNullable();
        if (baseTable == null) {
            return ImmutableList.of();
        }
        ImmutableList.Builder<Column> builder = ImmutableList.builder();
        // inherit base table's visible columns
        for (Column column : baseTable.getBaseSchema()) {
            if (column.isVisible()) {
                builder.add(column);
            }
        }
        // extra stream columns
        Column sequenceColumn = new Column(Column.STREAM_SEQ_COL, Type.BIGINT);
        sequenceColumn.setIsVisible(false);
        builder.add(sequenceColumn);
        Column changeTypeColumn = new Column(Column.STREAM_CHANGE_TYPE_COL, Type.VARCHAR);
        changeTypeColumn.setIsVisible(false);
        builder.add(changeTypeColumn);
        return builder.build();
    }

    // used for init, should inside base table read lock
    @Override
    public void setProperties(Map<String, String> properties) throws AnalysisException {
        super.setProperties(properties);
        // set offset according to baseTable
        OlapTable baseTable = getBaseTableNullable();
        if (baseTable == null) {
            return;
        }
        if (!showInitialRows) {
            // set partition offset
            baseTable.getPartitions()
                    .forEach(p -> partitionStates.put(p.getId(), PartitionStreamState.initial().atOffset(p.getTso())));
        } else {
            baseTable.getPartitions()
                    .stream()
                    .filter(p -> p.getVisibleVersion() > Partition.PARTITION_INIT_VERSION)
                    .forEach(p -> partitionStates.put(p.getId(),
                            PartitionStreamState.initial().atHistory(p.getTso(), p.getVisibleVersion())));
        }
    }

    public static OlapTableStream read(DataInput in) throws IOException {
        return GsonUtils.GSON.fromJson(Text.readString(in), OlapTableStream.class);
    }

    @Override
    public void write(DataOutput out) throws IOException {
        Text.writeString(out, GsonUtils.GSON.toJson(this));
    }

    @Override
    void fillTableStreamConsumptionInfo(List<TRow> dataBatch) {
        OlapTable table = getBaseTableNullable();
        if (table == null) {
            return;
        }
        if (table.readLockIfExist()) {
            try {
                Map<Long, Partition> id2name = table.getPartitions().stream().collect(Collectors.toMap(
                        p -> p.getId(),
                        p -> p,
                        (oldValue, newValue) -> newValue,
                        HashMap::new
                ));
                for (Map.Entry<Long, Partition> entry : id2name.entrySet()) {
                    TRow trow = new TRow();
                    // DB_NAME
                    trow.addToColumnValue(new TCell().setStringVal(qualifiedDbName));
                    // STREAM_NAME
                    trow.addToColumnValue(new TCell().setStringVal(name));
                    // STREAM_ID
                    trow.addToColumnValue(new TCell().setLongVal(id));
                    // UNIT
                    trow.addToColumnValue(new TCell().setStringVal(entry.getValue().getName()));
                    PartitionStreamState state = getPartitionState(entry.getKey());
                    if (state.getOffset() != null) {
                        // CONSUMPTION_STATUS
                        trow.addToColumnValue(new TCell().setStringVal(String.valueOf(state.getOffset())));
                        // LAG
                        trow.addToColumnValue(new TCell().setStringVal(
                                String.valueOf(entry.getValue().getTso() - state.getOffset())));
                        // LAST_CONSUMPTION_TIME
                        trow.addToColumnValue(new TCell().setLongVal(state.getConsumptionTime()));
                    } else {
                        // CONSUMPTION_STATUS
                        trow.addToColumnValue(new TCell().setStringVal("N/A"));
                        // LAG
                        if (entry.getValue().hasData()) {
                            // for partition with data and no consumption yet, lag is N/A
                            trow.addToColumnValue(new TCell().setStringVal("N/A"));
                        } else {
                            trow.addToColumnValue(new TCell().setStringVal("0"));
                        }
                        // LAST_CONSUMPTION_TIME
                        trow.addToColumnValue(new TCell().setLongVal(-1));
                    }
                    dataBatch.add(trow);
                }
            } finally {
                table.readUnlock();
            }
        }
    }

    public boolean hasData(Partition partition) {
        // if all available visible data has been consumed, return false
        return !Objects.equals(getPartitionState(partition.getId()).getOffset(), partition.getTso())
                && partition.hasData();
    }

    public boolean hasHistoricalData(long partitionId) {
        return getPartitionState(partitionId).getHistoricalTso() != null;
    }

    @Override
    public void unprotectedCheckStreamUpdate(AbstractTableStreamUpdate update)
            throws UserException {
        Preconditions.checkArgument(update instanceof OlapTableStreamUpdate);
        // check valid
        ((OlapTableStreamUpdate) update).checkPartitionOffset(getDBName(), getName(), partitionStates);
    }

    @Override
    public void unprotectedUpdateStreamUpdate(AbstractTableStreamUpdate update, Long ts) {
        ((OlapTableStreamUpdate) update).getPartitionUpdates().forEach((id, partitionUpdate) ->
                partitionStates.put(id, partitionUpdate.getNextState().committedAt(ts)));
    }

    Set<Long> unprotectedCollectStalePartitionOffsetIds(Set<Long> validPartitionIds) {
        Preconditions.checkState(isWriteLockHeldByCurrentThread(),
                "unprotectedCollectStalePartitionOffsetIds must be called with write lock held");
        Set<Long> stalePartitionIds = new HashSet<>(partitionStates.keySet());
        stalePartitionIds.removeAll(validPartitionIds);
        return stalePartitionIds;
    }

    void unprotectedPrunePartitionOffsets(Set<Long> partitionIds) {
        Preconditions.checkState(isWriteLockHeldByCurrentThread(),
                "unprotectedPrunePartitionOffsets must be called with write lock held");
        partitionIds.forEach(partitionStates::remove);
    }
}
