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

package org.apache.doris.binlog;

import org.apache.doris.catalog.BinlogConfig;
import org.apache.doris.common.util.PropertyAnalyzer;

import org.junit.Assert;
import org.junit.Test;

public class BinlogConfigTest {
    @Test
    public void testBinlogConfigEquals() {
        BinlogConfig c1 = new BinlogConfig(true, 10L, 20L, 30L);
        BinlogConfig c2 = new BinlogConfig(true, 10L, 20L, 30L);
        BinlogConfig c3 = new BinlogConfig(true, 10L, 20L, 31L);

        Assert.assertEquals(c1, c2);
        Assert.assertNotEquals(c1, c3);
        Assert.assertNotEquals(c1, "not_binlog");
        Assert.assertEquals(c1, new BinlogConfig(c1));
        Assert.assertEquals(c1, BinlogConfig.fromProperties(c1.toProperties()));
        Assert.assertTrue(c1.isEnableForCCR());
        c1.setEnable(false);
        Assert.assertFalse(c1.isEnableForCCR());
    }

    @Test
    public void testBinlogConfigShowDDL() {
        BinlogConfig ccrCfg = new BinlogConfig(true, 11L, 22L, 33L);
        StringBuilder sb = new StringBuilder();
        ccrCfg.appendToShowCreateTable(sb);
        String out = sb.toString();
        Assert.assertTrue(out.contains("\"" + PropertyAnalyzer.PROPERTIES_BINLOG_ENABLE + "\" = \"true\""));
        Assert.assertTrue(out.contains("\"" + PropertyAnalyzer.PROPERTIES_BINLOG_TTL_SECONDS + "\" = \"11\""));
        Assert.assertTrue(out.contains("\"" + PropertyAnalyzer.PROPERTIES_BINLOG_MAX_BYTES + "\" = \"22\""));
        Assert.assertTrue(out.contains("\"" + PropertyAnalyzer.PROPERTIES_BINLOG_MAX_HISTORY_NUMS
                + "\" = \"33\""));
        // Only the four CCR keys: the format keys belonged to the configuration changelog.* replaced.
        Assert.assertEquals(4, out.split("\"binlog\\.", -1).length - 1);
    }
}
