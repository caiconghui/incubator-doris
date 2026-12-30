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

import org.apache.doris.catalog.stream.OlapTableStream.PartitionStreamState;
import org.apache.doris.catalog.stream.OlapTableStreamUpdate.PartitionUpdate;
import org.apache.doris.common.UserException;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.transaction.TransactionCommitFailedException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collections;

public class OlapTableStreamUpdateTest {

    private static OlapTableStreamUpdate update(Long previousOffset, long nextOffset) {
        return new OlapTableStreamUpdate(Collections.singletonMap(1L,
                new PartitionUpdate(previousOffset, PartitionStreamState.initial().atOffset(nextOffset))));
    }

    private static void check(OlapTableStreamUpdate update, PartitionStreamState state) throws UserException {
        update.checkPartitionOffset("test_db", "s1",
                state == null ? Collections.emptyMap() : Collections.singletonMap(1L, state));
    }

    private static void assertConflict(String message, OlapTableStreamUpdate update, PartitionStreamState state) {
        TransactionCommitFailedException exception = Assertions.assertThrows(TransactionCommitFailedException.class,
                () -> check(update, state));
        Assertions.assertTrue(exception.getMessage().contains(message), exception.getMessage());
    }

    @Test
    public void testCheckHistoricalConsume() throws Exception {
        PartitionStreamState history = PartitionStreamState.initial().atHistoricalTso(100L);
        check(update(-100L, 100L), history);
        // The initial rows include the changes made after the stream was created.
        check(update(-100L, 150L), history);
        assertConflict("history offset not consumed", update(-101L, 101L), history);
        // Another transaction consumed the initial rows first.
        assertConflict("target offset already consumed", update(-100L, 100L), history.atOffset(100L));
    }

    @Test
    public void testCheckIncrementalConsume() throws Exception {
        PartitionStreamState consumed = PartitionStreamState.initial().atOffset(100L);
        check(update(100L, 200L), consumed);
        assertConflict("target offset already consumed", update(90L, 200L), consumed);
        assertConflict("previous version missing", update(null, 200L), consumed);
        // The partition was added after the stream was created.
        check(update(null, 200L), null);
    }

    @Test
    public void testPersistedStateFormat() {
        OlapTableStreamUpdate update = update(-100L, 100L);
        String json = GsonUtils.GSON.toJson(update);
        Assertions.assertTrue(json.contains("\"u\":{\"1\":{\"p\":-100,\"n\":{\"o\":100,\"ct\":-1"), json);
        Assertions.assertTrue(json.contains("\"brc\":-1,\"crc\":-1"), json);
        Assertions.assertEquals(update.getPartitionUpdates(),
                GsonUtils.GSON.fromJson(json, OlapTableStreamUpdate.class).getPartitionUpdates());

        PartitionStreamState history = PartitionStreamState.initial().atHistoricalTso(100L).committedAt(7L);
        PartitionStreamState restored = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(history),
                PartitionStreamState.class);
        Assertions.assertEquals(history, restored);
    }
}
