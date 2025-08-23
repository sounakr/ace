// Copyright 2021-present StarRocks, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package com.starrocks.integration;

import com.starrocks.common.Config;
import com.starrocks.common.FeConstants;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.StmtExecutor;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class BeDelegationIntegrationTest {
    private static ConnectContext connectContext;
    private static StarRocksAssert starRocksAssert;
    private static final String DB_NAME = "test_delegation";

    @ClassRule
    public static TemporaryFolder tempFolder = new TemporaryFolder();

    @BeforeClass
    public static void setUp() throws Exception {
        FeConstants.runningUnitTest = true;
        Config.enableBeDelegation = true;
        UtFrameUtils.createMinStarRocksCluster();
        connectContext = UtFrameUtils.createDefaultCtx();
        starRocksAssert = new StarRocksAssert(connectContext);
        starRocksAssert.withDatabase(DB_NAME);
        String createTable = "CREATE TABLE " + DB_NAME + ".large_table (\n" +
                "    id INT,\n" +
                "    name VARCHAR(50),\n" +
                "    value DOUBLE,\n" +
                "    date_col DATE\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(id)\n" +
                "DISTRIBUTED BY HASH(id) BUCKETS 10\n" +
                "PROPERTIES (\n" +
                "    'replication_num' = '2'\n" +
                ");";
        starRocksAssert.withTable(createTable);
        String insertData = "INSERT INTO " + DB_NAME + ".large_table\n" +
                "SELECT \n" +
                "    item_id as id,\n" +
                "    CONCAT('name_', item_id) as name,\n" +
                "    RAND() * 100 as value,\n" +
                "    DATE_ADD('2024-01-01', INTERVAL item_id DAY) as date_col\n" +
                "FROM (\n" +
                "    SELECT ROW_NUMBER() OVER() as item_id\n" +
                "    FROM (SELECT 1 UNION ALL SELECT 2) t1\n" +
                "    CROSS JOIN (SELECT 1 UNION ALL SELECT 2) t2\n" +
                "    CROSS JOIN (SELECT 1 UNION ALL SELECT 2) t3\n" +
                "    CROSS JOIN (SELECT 1 UNION ALL SELECT 2) t4\n" +
                "    LIMIT 100000\n" +
                ") numbers;";
        StatementBase insertStmt = SqlParser.parse(insertData, connectContext.getSessionVariable()).get(0);
        new StmtExecutor(connectContext, insertStmt).execute();
    }

    @Test
    public void testDelegatedScanExecution() throws Exception {
        connectContext.getSessionVariable().setEnableBeDelegation(true);
        connectContext.getSessionVariable().setDelegateThresholdRows(10000);
        String query = "SELECT COUNT(*), SUM(value) " +
                "FROM " + DB_NAME + ".large_table " +
                "WHERE date_col >= '2024-02-01' AND date_col < '2024-03-01' " +
                "GROUP BY DATE_TRUNC('week', date_col)";
        String plan = starRocksAssert.query(query).explainQuery();
        Assert.assertTrue(plan.contains("BE_DELEGATION"));
        Assert.assertFalse(plan.contains("SCAN REJECTED"));
    }

    @Test
    public void testDelegatedScanWithPredicatePushdown() throws Exception {
        connectContext.getSessionVariable().setEnableBeDelegation(true);
        String query = "SELECT name, AVG(value) " +
                "FROM " + DB_NAME + ".large_table " +
                "WHERE id > 1000 AND id < 5000 " +
                "AND value > 50 " +
                "GROUP BY name " +
                "HAVING AVG(value) > 75";
        String plan = starRocksAssert.query(query).explainQuery();
        Assert.assertTrue(plan.contains("BE_DELEGATION"));
        Assert.assertTrue(plan.contains("PREDICATES"));
        Assert.assertTrue(plan.contains("id > 1000"));
        Assert.assertTrue(plan.contains("id < 5000"));
    }

    @Test
    public void testDelegatedScanWithJoin() throws Exception {
        String createDimTable = "CREATE TABLE " + DB_NAME + ".dim_table (\n" +
                "    id INT,\n" +
                "    category VARCHAR(20)\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(id)\n" +
                "DISTRIBUTED BY HASH(id) BUCKETS 3;";
        starRocksAssert.withTable(createDimTable);
        String insertDimData = "INSERT INTO " + DB_NAME + ".dim_table VALUES\n" +
                "(1, 'A'), (2, 'B'), (3, 'C'), (4, 'D'), (5, 'E');";
        StatementBase insertDimStmt = SqlParser.parse(insertDimData, connectContext.getSessionVariable()).get(0);
        new StmtExecutor(connectContext, insertDimStmt).execute();
        String query = "SELECT d.category, COUNT(*), AVG(l.value) " +
                "FROM " + DB_NAME + ".large_table l " +
                "JOIN " + DB_NAME + ".dim_table d ON l.id % 5 = d.id - 1 " +
                "GROUP BY d.category";
        String plan = starRocksAssert.query(query).explainQuery();
        Assert.assertTrue(plan.contains("BE_DELEGATION"));
        Assert.assertTrue(plan.contains("HASH JOIN"));
    }
} 