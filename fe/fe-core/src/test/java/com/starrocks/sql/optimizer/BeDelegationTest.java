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

package com.starrocks.sql.optimizer;

import com.starrocks.common.Config;
import com.starrocks.common.FeConstants;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.analyzer.Analyzer;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.operator.logical.LogicalOlapScanOperator;
import com.starrocks.sql.optimizer.transformer.LogicalPlan;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

public class BeDelegationTest {
    private static ConnectContext connectContext;
    private static StarRocksAssert starRocksAssert;
    private static final String DB_NAME = "test_be_delegation";

    @BeforeClass
    public static void setUp() throws Exception {
        FeConstants.runningUnitTest = true;
        Config.enableBeDelegation = true;
        UtFrameUtils.createMinStarRocksCluster();
        connectContext = UtFrameUtils.createDefaultCtx();
        starRocksAssert = new StarRocksAssert(connectContext);
        starRocksAssert.withDatabase(DB_NAME).useDatabase(DB_NAME);
        String createTableStmt = "CREATE TABLE test_table (\n" +
                "    id INT,\n" +
                "    name VARCHAR(50),\n" +
                "    value DOUBLE\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(id)\n" +
                "DISTRIBUTED BY HASH(id) BUCKETS 10\n" +
                "PROPERTIES (\n" +
                "    'replication_num' = '1'\n" +
                ");";
        starRocksAssert.withTable(createTableStmt);
    }

    @Test
    public void testBeDelegationBasic() throws Exception {
        connectContext.getSessionVariable().setEnableBeDelegation(true);
        connectContext.getSessionVariable().setDelegateThresholdRows(1000);
        String sql = "SELECT * FROM test_table WHERE id > 1000";
        LogicalOlapScanOperator scanOperator = getScanOperator(sql);
        Assert.assertTrue("BE delegation should be enabled", scanOperator.isBeDelegationEnabled());
    }

    @Test
    public void testBeDelegationThreshold() throws Exception {
        connectContext.getSessionVariable().setEnableBeDelegation(true);
        connectContext.getSessionVariable().setDelegateThresholdRows(1000000000);
        String sql = "SELECT * FROM test_table WHERE id = 1";
        LogicalOlapScanOperator scanOperator = getScanOperator(sql);
        Assert.assertFalse("BE delegation should not be enabled due to high threshold", scanOperator.isBeDelegationEnabled());
    }

    @Test
    public void testBeDelegationDisabled() throws Exception {
        connectContext.getSessionVariable().setEnableBeDelegation(false);
        String sql = "SELECT * FROM test_table";
        LogicalOlapScanOperator scanOperator = getScanOperator(sql);
        Assert.assertFalse("BE delegation should be disabled", scanOperator.isBeDelegationEnabled());
    }

    @Test
    public void testBeDelegationWithHint() throws Exception {
        String sql = "SELECT /*+ BE_DELEGATION_ENABLE */ * FROM test_table";
        LogicalOlapScanOperator scanOperator = getScanOperator(sql);
        Assert.assertTrue("BE delegation should be enabled via hint", scanOperator.isBeDelegationEnabled());
    }

    private LogicalOlapScanOperator getScanOperator(String sql) throws Exception {
        StatementBase stmt = UtFrameUtils.parseStmtWithNewParser(sql, connectContext);
        Analyzer.analyze(stmt, connectContext);
        ColumnRefFactory columnRefFactory = new ColumnRefFactory();
        LogicalPlan logicalPlan = UtFrameUtils.getQueryLogicalPlan(connectContext, columnRefFactory, (QueryStatement) stmt);
        OptExpression optExpr = UtFrameUtils.getQueryOptExpression(connectContext, columnRefFactory, logicalPlan);
        return (LogicalOlapScanOperator) optExpr.getOp();
    }
} 