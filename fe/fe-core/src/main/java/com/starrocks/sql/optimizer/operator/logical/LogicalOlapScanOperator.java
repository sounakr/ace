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

package com.starrocks.sql.optimizer.operator.logical;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Table;
import com.starrocks.common.VectorSearchOptions;
import com.starrocks.planner.DelegateScanNode;
import com.starrocks.planner.OlapScanNode;
import com.starrocks.planner.ScanNode;
import com.starrocks.sql.ast.PartitionNames;
import com.starrocks.sql.optimizer.base.DistributionSpec;
import com.starrocks.sql.optimizer.operator.Operator;
import com.starrocks.sql.optimizer.operator.OperatorType;
import com.starrocks.sql.optimizer.operator.OperatorVisitor;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;

import java.util.List;
import java.util.Map;
import java.util.Objects;

public final class LogicalOlapScanOperator extends LogicalScanOperator {
    private DistributionSpec distributionSpec;
    private long selectedIndexId;
    private List<Long> selectedPartitionId;
    private PartitionNames partitionNames;
    private boolean hasTableHints;
    private List<Long> selectedTabletId;
    private List<Long> hintsTabletIds;
    private List<Long> hintsReplicaIds;
    private ScanNode scanNode;

    private List<ScalarOperator> prunedPartitionPredicates;
    private boolean usePkIndex;

    // record if this 174
    // scan is derived from SplitScanORToUnionRule
    private boolean fromSplitOR;

    private long gtid = 0;

    private VectorSearchOptions vectorSearchOptions = new VectorSearchOptions();

    private boolean beDelegationEnabled = false;
    private boolean beDelegationDecided = false;

    // Only for UT
    public LogicalOlapScanOperator(Table table) {
        this(table, Maps.newHashMap(), Maps.newHashMap(), null, Operator.DEFAULT_LIMIT, null);
    }

    public LogicalOlapScanOperator(
            Table table,
            Map<ColumnRefOperator, Column> colRefToColumnMetaMap,
            Map<Column, ColumnRefOperator> columnMetaToColRefMap,
            DistributionSpec distributionSpec,
            long limit,
            ScalarOperator predicate) {
        this(table, colRefToColumnMetaMap, columnMetaToColRefMap, distributionSpec, limit, predicate,
                ((OlapTable) table).getBaseIndexId(),
                null,
                null,
                false,
                Lists.newArrayList(),
                Lists.newArrayList(),
                Lists.newArrayList(),
                false);
    }

    public LogicalOlapScanOperator(
            Table table,
            Map<ColumnRefOperator, Column> colRefToColumnMetaMap,
            Map<Column, ColumnRefOperator> columnMetaToColRefMap,
            DistributionSpec distributionSpec,
            long limit,
            ScalarOperator predicate,
            long selectedIndexId,
            List<Long> selectedPartitionId,
            PartitionNames partitionNames,
            boolean hasTableHints,
            List<Long> selectedTabletId,
            List<Long> hintsTabletIds,
            List<Long> hintsReplicaIds,
            boolean usePkIndex) {
        super(OperatorType.LOGICAL_OLAP_SCAN, table, colRefToColumnMetaMap, columnMetaToColRefMap, limit, predicate,
                null);

        Preconditions.checkState(table instanceof OlapTable);
        this.distributionSpec = distributionSpec;
        this.selectedIndexId = selectedIndexId;
        this.selectedPartitionId = selectedPartitionId;
        this.partitionNames = partitionNames;
        this.hasTableHints = hasTableHints;
        this.selectedTabletId = selectedTabletId;
        this.hintsTabletIds = hintsTabletIds;
        this.hintsReplicaIds = hintsReplicaIds;
        this.prunedPartitionPredicates = Lists.newArrayList();
        this.usePkIndex = usePkIndex;
        this.beDelegationDecided = false;
        this.beDelegationEnabled = false;
    }

    private LogicalOlapScanOperator() {
        super(OperatorType.LOGICAL_OLAP_SCAN);
        this.prunedPartitionPredicates = ImmutableList.of();
    }

    private LogicalOlapScanOperator(LogicalOlapScanOperator other) {
        super(OperatorType.LOGICAL_OLAP_SCAN);
        this.distributionSpec = other.distributionSpec;
        this.selectedIndexId = other.selectedIndexId;
        this.selectedPartitionId = other.selectedPartitionId != null ? 
            ImmutableList.copyOf(other.selectedPartitionId) : null;
        this.partitionNames = other.partitionNames;
        this.hasTableHints = other.hasTableHints;
        this.selectedTabletId = other.selectedTabletId != null ? 
            ImmutableList.copyOf(other.selectedTabletId) : null;
        this.hintsTabletIds = other.hintsTabletIds != null ? 
            ImmutableList.copyOf(other.hintsTabletIds) : null;
        this.hintsReplicaIds = other.hintsReplicaIds != null ? 
            ImmutableList.copyOf(other.hintsReplicaIds) : null;
        this.prunedPartitionPredicates = other.prunedPartitionPredicates != null ? 
            ImmutableList.copyOf(other.prunedPartitionPredicates) : ImmutableList.of();
        this.usePkIndex = other.usePkIndex;
        this.beDelegationDecided = other.beDelegationDecided;
        this.beDelegationEnabled = other.beDelegationEnabled;
        this.gtid = other.gtid;
        this.fromSplitOR = other.fromSplitOR;
        this.vectorSearchOptions = new VectorSearchOptions();
        if (other.vectorSearchOptions != null) {
            this.vectorSearchOptions.copyFrom(other.vectorSearchOptions);
        }
        this.limit = other.limit;
        
        // Handle scan node copying
        if (other.scanNode instanceof DelegateScanNode) {
            DelegateScanNode otherDelegate = (DelegateScanNode) other.scanNode;
            // Use specific constructor based on wrapped node type
            ScanNode wrappedNode = otherDelegate.getWrappedScanNode();
            if (wrappedNode instanceof OlapScanNode) {
                this.scanNode = new DelegateScanNode(
                    otherDelegate.getId(),
                    (OlapScanNode) wrappedNode,
                    "DELEGATE SCAN"
                );
            } else {
                // Fallback for other scan node types
                this.scanNode = otherDelegate;
            }
        } else if (other.scanNode instanceof OlapScanNode) {
            OlapScanNode otherScan = (OlapScanNode) other.scanNode;
            this.scanNode = otherScan.copy();
            // Ensure BE delegation flag is copied
            if (this.scanNode instanceof OlapScanNode) {
                ((OlapScanNode) this.scanNode).setBeDelegationEnabled(this.beDelegationEnabled);
            }
        } else {
            this.scanNode = other.scanNode;
        }
    }

    @Override
    public LogicalOlapScanOperator clone() {
        return new LogicalOlapScanOperator(this);
    }

    public DistributionSpec getDistributionSpec() {
        return distributionSpec;
    }

    public long getSelectedIndexId() {
        return selectedIndexId;
    }

    public List<Long> getSelectedPartitionId() {
        return selectedPartitionId;
    }

    public PartitionNames getPartitionNames() {
        return partitionNames;
    }

    public List<Long> getSelectedTabletId() {
        return selectedTabletId;
    }

    public long getGtid() {
        return gtid;
    }

    /**
     * Get the OlapScanNode or DelegateScanNode from this operator.
     * @return
     */
    public ScanNode getScanNode() {
        return scanNode;
    }

    /**
     * Get OlapScanNode, unwrapping DelegateScanNode if necessary
     */
    public OlapScanNode getOlapScanNode() {
        if (scanNode instanceof DelegateScanNode) {
            return ((DelegateScanNode) scanNode).getWrappedOlapScanNode();
        }
        return (OlapScanNode) scanNode;
    }

    /**
     * Create a new LogicalOlapScanOperator with the given scan node
     */
    public LogicalOperator withScanNode(ScanNode newScanNode) {
        LogicalOlapScanOperator copy = (LogicalOlapScanOperator) this.clone();
        copy.scanNode = newScanNode;
        return copy;
    }


    @Override
    public boolean isEmptyOutputRows() {
        return selectedTabletId == null || selectedTabletId.isEmpty() ||
                selectedPartitionId == null || selectedPartitionId.isEmpty();
    }

    public List<Long> getHintsTabletIds() {
        return hintsTabletIds;
    }

    public List<Long> getHintsReplicaIds() {
        return hintsReplicaIds;
    }

    public boolean hasTableHints() {
        return hasTableHints;
    }

    public boolean isUsePkIndex() {
        return usePkIndex;
    }

    public List<ScalarOperator> getPrunedPartitionPredicates() {
        return prunedPartitionPredicates;
    }

    public boolean isFromSplitOR() {
        return fromSplitOR;
    }

    public VectorSearchOptions getVectorSearchOptions() {
        return vectorSearchOptions;
    }

    public void setVectorSearchOptions(VectorSearchOptions vectorSearchOptions) {
        this.vectorSearchOptions = vectorSearchOptions;
    }

    public boolean isBeDelegationEnabled() {
        return beDelegationEnabled;
    }

    public void setBeDelegationEnabled(boolean beDelegationEnabled) {
        this.beDelegationEnabled = beDelegationEnabled;
    }

    public boolean isBeDelegationDecided() {
        return beDelegationDecided;
    }

    public void setBeDelegationDecided(boolean beDelegationDecided) {
        this.beDelegationDecided = beDelegationDecided;
    }

    public com.starrocks.sql.optimizer.statistics.Statistics getStatistics() {
        // Use the Statistics builder to construct a default statistics object.
        return com.starrocks.sql.optimizer.statistics.Statistics.builder()
                .setOutputRowCount(1.0)
                .build();
    }


    @Override
    public <R, C> R accept(OperatorVisitor<R, C> visitor, C context) {
        return visitor.visitLogicalOlapScan(this, context);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }

        if (!super.equals(o)) {
            return false;
        }

        LogicalOlapScanOperator that = (LogicalOlapScanOperator) o;
        return selectedIndexId == that.selectedIndexId &&
                gtid == that.gtid &&
                Objects.equals(distributionSpec, that.distributionSpec) &&
                Objects.equals(selectedPartitionId, that.selectedPartitionId) &&
                Objects.equals(partitionNames, that.partitionNames) &&
                Objects.equals(selectedTabletId, that.selectedTabletId) &&
                Objects.equals(hintsTabletIds, that.hintsTabletIds) &&
                Objects.equals(hintsReplicaIds, that.hintsReplicaIds);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), selectedIndexId, gtid, selectedPartitionId,
                selectedTabletId, hintsTabletIds, hintsReplicaIds);
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder
            extends LogicalScanOperator.Builder<LogicalOlapScanOperator, LogicalOlapScanOperator.Builder> {
        private boolean beDelegationEnabled = false;
        private boolean beDelegationDecided = false;

        @Override
        protected LogicalOlapScanOperator newInstance() {
            return new LogicalOlapScanOperator();
        }

        @Override
        public Builder withOperator(LogicalOlapScanOperator scanOperator) {
            super.withOperator(scanOperator);

            builder.distributionSpec = scanOperator.distributionSpec;
            builder.selectedIndexId = scanOperator.selectedIndexId;
            builder.gtid = scanOperator.gtid;
            builder.selectedPartitionId = scanOperator.selectedPartitionId;
            builder.partitionNames = scanOperator.partitionNames;
            builder.hasTableHints = scanOperator.hasTableHints;
            builder.selectedTabletId = scanOperator.selectedTabletId;
            builder.hintsTabletIds = scanOperator.hintsTabletIds;
            builder.hintsReplicaIds = scanOperator.hintsReplicaIds;
            builder.prunedPartitionPredicates = scanOperator.prunedPartitionPredicates;
            builder.usePkIndex = scanOperator.usePkIndex;
            builder.fromSplitOR = scanOperator.fromSplitOR;
            builder.vectorSearchOptions = scanOperator.vectorSearchOptions;
            builder.beDelegationEnabled = scanOperator.beDelegationEnabled;
            builder.beDelegationDecided = scanOperator.beDelegationDecided;
            return this;
        }

        public Builder setSelectedIndexId(long selectedIndexId) {
            builder.selectedIndexId = selectedIndexId;
            return this;
        }

        public Builder setGtid(long gtid) {
            builder.gtid = gtid;
            return this;
        }

        public Builder setSelectedTabletId(List<Long> selectedTabletId) {
            builder.selectedTabletId = ImmutableList.copyOf(selectedTabletId);
            return this;
        }

        public Builder setSelectedPartitionId(List<Long> selectedPartitionId) {
            if (selectedPartitionId == null) {
                builder.selectedPartitionId = null;
            } else {
                builder.selectedPartitionId = ImmutableList.copyOf(selectedPartitionId);
            }
            return this;
        }

        public Builder setPrunedPartitionPredicates(List<ScalarOperator> prunedPartitionPredicates) {
            builder.prunedPartitionPredicates = ImmutableList.copyOf(prunedPartitionPredicates);
            return this;
        }

        public Builder setDistributionSpec(DistributionSpec distributionSpec) {
            builder.distributionSpec = distributionSpec;
            return this;
        }

        public Builder setPartitionNames(PartitionNames partitionNames) {
            builder.partitionNames = partitionNames;
            return this;
        }

        public Builder setHintsTabletIds(List<Long> hintsTabletIds) {
            builder.hintsTabletIds = ImmutableList.copyOf(hintsTabletIds);
            return this;
        }

        public Builder setHintsReplicaIds(List<Long> hintsReplicaIds) {
            builder.hintsReplicaIds = ImmutableList.copyOf(hintsReplicaIds);
            return this;
        }

        public Builder setHasTableHints(boolean hasTableHints) {
            builder.hasTableHints = hasTableHints;
            return this;
        }

        public Builder setFromSplitOR(boolean fromSplitOR) {
            builder.fromSplitOR = fromSplitOR;
            return this;
        }

        public Builder setUsePkIndex(boolean usePkIndex) {
            builder.usePkIndex = usePkIndex;
            return this;
        }

        public boolean isBeDelegationEnabled() {
            return beDelegationEnabled;
        }

        public Builder setBeDelegationEnabled(boolean beDelegationEnabled) {
            this.beDelegationEnabled = beDelegationEnabled;
            return this;
        }

    }
}
