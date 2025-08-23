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

package com.starrocks.sql.optimizer.rule.transformation;

import com.google.common.collect.Lists;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.operator.OperatorType;
import com.starrocks.sql.optimizer.operator.logical.LogicalDeltaLakeScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalOlapScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalScanOperator;
import com.starrocks.sql.optimizer.operator.pattern.Pattern;
import com.starrocks.sql.optimizer.rule.RuleType;
import com.starrocks.sql.optimizer.statistics.Statistics;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.List;

/**
 * Unified BE delegation rule that handles both OLAP and DeltaLake scan operators.
 * This rule determines whether scan operations should be delegated to Backend Engines (BEs)
 * based on estimated data size and row count thresholds.
 * <p>
 * Delegation is beneficial for large scans as it:
 * - Reduces CN resource usage by offloading scan operations to BEs
 * - Improves parallelism by distributing work across multiple BEs
 * - Leverages BE-local data access for better performance
 */
public class EnableBeDelegationRule extends TransformationRule {
    private static final Logger LOG = LogManager.getLogger(EnableBeDelegationRule.class);
    private static final long DEFAULT_DELEGATE_SIZE_THRESHOLD = 1024 * 1024 * 1024; // 1 GiB

    public EnableBeDelegationRule() {
        // Use PATTERN_SCAN to match all scan operators including OLAP and DeltaLake
        super(RuleType.TF_ENABLE_BE_DELEGATION, Pattern.create(OperatorType.PATTERN_SCAN));
    }

    @Override
    public List<OptExpression> transform(OptExpression input, OptimizerContext context) {
        LogicalScanOperator scanOp = (LogicalScanOperator) input.getOp();

        // Check if delegation is disabled
        if (!context.getSessionVariable().isEnableBeScanDelegate()) {
            return Lists.newArrayList(input);
        }

        // Handle delegation based on specific scan operator type
        if (scanOp instanceof LogicalOlapScanOperator) {
            LogicalOlapScanOperator olapScanOp = (LogicalOlapScanOperator) scanOp;

            // Skip if already processed
            if (olapScanOp.isBeDelegationDecided()) {
                return Lists.newArrayList(input);
            }

            // Mark as processed and determine delegation
            olapScanOp.setBeDelegationDecided(true);
            boolean shouldDelegate = shouldDelegateToBeEngine(input, context);
            olapScanOp.setBeDelegationEnabled(shouldDelegate);
            
            LOG.warn("[BE_DELEGATION_DECISION] OLAP scan delegation decision: " +
                    "table=" + olapScanOp.getTable().getName() + 
                    ", shouldDelegate=" + shouldDelegate +
                    ", estimatedRows=" + input.getStatistics().getOutputRowCount() +
                    ", estimatedBytes=" + (input.getStatistics().getOutputRowCount() * input.getStatistics().getAvgRowSize()));

        } else if (scanOp instanceof LogicalDeltaLakeScanOperator) {
            LogicalDeltaLakeScanOperator deltaLakeScanOp = (LogicalDeltaLakeScanOperator) scanOp;

            // Skip if already processed
            if (deltaLakeScanOp.isBeDelegationDecided()) {
                return Lists.newArrayList(input);
            }

            // Mark as processed and determine delegation
            deltaLakeScanOp.setBeDelegationDecided(true);
            boolean shouldDelegate = shouldDelegateToBeEngine(input, context);
            deltaLakeScanOp.setBeDelegationEnabled(shouldDelegate);
        }
        // Other scan types that don't support delegation are ignored

        return Lists.newArrayList(input);
    }

    /**
     * Unified delegation decision logic that works for all scan operator types.
     *
     * @param input   The scan operation expression
     * @param context Optimizer context containing session variables
     * @return true if this scan should be delegated to BE engines
     */
    private boolean shouldDelegateToBeEngine(OptExpression input, OptimizerContext context) {
        // Get delegation thresholds from session variables
        long delegateThresholdRows = context.getSessionVariable().getDelegateThresholdRows();

        // Get statistics from the input expression
        // Note: Using input.getStatistics() works for both OLAP and DeltaLake scans
        Statistics stats = input.getStatistics();
        double estimatedRows = stats.getOutputRowCount();
        double avgRowSize = stats.getAvgRowSize();

        // Validate statistics - skip delegation if invalid
        if (estimatedRows <= 0 || avgRowSize <= 0) {
            return false;
        }

        double estimatedBytes = estimatedRows * avgRowSize;

        // Delegate if either row count or data size exceeds thresholds
        boolean shouldDelegate = estimatedRows > delegateThresholdRows ||
                estimatedBytes > DEFAULT_DELEGATE_SIZE_THRESHOLD;
        
        LOG.warn("[BE_DELEGATION_THRESHOLD_CHECK] Delegation check: " +
                "estimatedRows=" + estimatedRows + " vs threshold=" + delegateThresholdRows +
                ", estimatedBytes=" + estimatedBytes + " vs threshold=" + DEFAULT_DELEGATE_SIZE_THRESHOLD +
                ", decision=" + shouldDelegate);
        
        return shouldDelegate;
    }

}