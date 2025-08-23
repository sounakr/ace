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

package com.starrocks.planner;

import com.google.common.base.MoreObjects;
import com.google.common.base.Preconditions;
import com.starrocks.analysis.SlotDescriptor;
import com.starrocks.analysis.TupleDescriptor;
import com.starrocks.catalog.DeltaLakeTable;
import com.starrocks.catalog.Type;
import com.starrocks.common.UserException;
import com.starrocks.connector.CatalogConnector;
import com.starrocks.connector.ConnectorMetadatRequestContext;
import com.starrocks.connector.GetRemoteFilesParams;
import com.starrocks.connector.RemoteFileInfoDefaultSource;
import com.starrocks.connector.RemoteFileInfoSource;
import com.starrocks.connector.TableVersionRange;
import com.starrocks.connector.delta.DeltaConnectorScanRangeSource;
import com.starrocks.connector.delta.DeltaUtils;
import com.starrocks.credential.CloudConfiguration;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.plan.HDFSScanNodePredicates;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.thrift.THdfsScanNode;
import com.starrocks.thrift.THdfsScanRange;
import com.starrocks.thrift.TPlanNode;
import com.starrocks.thrift.TPlanNodeType;
import com.starrocks.thrift.TScanRangeLocations;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.internal.SnapshotImpl;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.ArrayList;
import com.google.common.collect.Maps;
import com.google.common.collect.Lists;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.system.Backend;
import com.starrocks.system.SystemInfoService;

public class DeltaLakeScanNode extends ScanNode {
    private static final Logger LOG = LogManager.getLogger(DeltaLakeScanNode.class);
    private final DeltaLakeTable deltaLakeTable;
    private final HDFSScanNodePredicates scanNodePredicates = new HDFSScanNodePredicates();
    private CloudConfiguration cloudConfiguration = null;
    private DeltaConnectorScanRangeSource scanRangeSource = null;
    private int selectedPartitionCount = -1;
    
    // BE delegation fields (same pattern as OlapScanNode)
    private boolean beDelegationEnabled = false;
    private Map<String, TNetworkAddress> fileToOwnerBeMapping = Maps.newHashMap();
    private String delegationExplainInfo = null;
    
    // Cache for scan ranges to avoid consuming the source multiple times
    private List<TScanRangeLocations> cachedScanRanges = null;

    public DeltaLakeScanNode(PlanNodeId id, TupleDescriptor desc, String planNodeName) {
        super(id, desc, planNodeName);
        deltaLakeTable = (DeltaLakeTable) desc.getTable();
        setupCloudCredential();
    }

    public HDFSScanNodePredicates getScanNodePredicates() {
        return scanNodePredicates;
    }

    public DeltaLakeTable getDeltaLakeTable() {
        return deltaLakeTable;
    }

    private void setupCloudCredential() {
        String catalog = deltaLakeTable.getCatalogName();
        if (catalog == null) {
            return;
        }
        CatalogConnector connector = GlobalStateMgr.getCurrentState().getConnectorMgr().getConnector(catalog);
        Preconditions.checkState(connector != null,
                String.format("connector of catalog %s should not be null", catalog));
        cloudConfiguration = connector.getMetadata().getCloudConfiguration();
        Preconditions.checkState(cloudConfiguration != null,
                String.format("cloudConfiguration of catalog %s should not be null", catalog));
    }

    @Override
    protected String debugString() {
        MoreObjects.ToStringHelper helper = MoreObjects.toStringHelper(this);
        helper.addValue(super.debugString());
        helper.addValue("deltaLakeTable=" + deltaLakeTable.getName());
        return helper.toString();
    }

    @Override
    public List<TScanRangeLocations> getScanRangeLocations(long maxScanRangeLength) {
        
        // If we have cached scan ranges, return them (avoiding consuming the source multiple times)
        if (cachedScanRanges != null) {
            
            // Log first few cached scan ranges for debugging
            for (int i = 0; i < Math.min(3, cachedScanRanges.size()); i++) {
                TScanRangeLocations loc = cachedScanRanges.get(i);
                if (loc.getScan_range().isSetHdfs_scan_range()) {
                    THdfsScanRange hdfs = loc.getScan_range().getHdfs_scan_range();
                }
            }
            
            return new ArrayList<>(cachedScanRanges);  // Return a copy
        }
        
        // First time - get from source and cache
        
        List<TScanRangeLocations> result;
        if (maxScanRangeLength == 0) {
            result = scanRangeSource.getAllOutputs();
        } else {
            result = scanRangeSource.getOutputs((int) maxScanRangeLength);
        }
        
        // Cache the results
        cachedScanRanges = new ArrayList<>(result);
        
        // Log first few scan ranges retrieved
        for (int i = 0; i < Math.min(3, result.size()); i++) {
            TScanRangeLocations loc = result.get(i);
            if (loc.getScan_range().isSetHdfs_scan_range()) {
                THdfsScanRange hdfs = loc.getScan_range().getHdfs_scan_range();
            }
        }
        
        // CRITICAL FIX: Build file-to-BE mapping here if BE delegation is enabled
        // This ensures the mapping is built when we actually have scan ranges available
        if (beDelegationEnabled && fileToOwnerBeMapping.isEmpty() && !cachedScanRanges.isEmpty()) {
            buildFileToOwnerBeMappingInternal();
        }
        
        return result;
    }

    /**
     * Get scan ranges specifically for delegation setup.
     * This method safely retrieves and caches scan ranges for building file-to-BE mappings.
     */
    private List<TScanRangeLocations> getScanRangeLocationsForDelegation() {
        
        // If already cached, return immediately
        if (cachedScanRanges != null) {
            return cachedScanRanges;
        }
        
        // Otherwise, retrieve them normally (this will cache them)
        return getScanRangeLocations(500); // Use default maxScanRangeLength
    }

    @Override
    public boolean hasMoreScanRanges() {
        return scanRangeSource.hasMoreOutput();
    }

    public void setupScanRangeSource(ScalarOperator predicate, List<String> fieldNames, boolean enableIncrementalScanRanges)
            throws UserException {
        
        // Clear cache when setting up new scan range source
        cachedScanRanges = null;
        
        SnapshotImpl snapshot = (SnapshotImpl) deltaLakeTable.getDeltaSnapshot();
        DeltaUtils.checkProtocolAndMetadata(snapshot.getProtocol(), snapshot.getMetadata());
        Engine engine = deltaLakeTable.getDeltaEngine();
        long snapshotId = snapshot.getVersion(engine);

        GetRemoteFilesParams params =
                GetRemoteFilesParams.newBuilder().setTableVersionRange(TableVersionRange.withEnd(Optional.of(snapshotId)))
                        .setPredicate(predicate).setFieldNames(fieldNames).build();
        RemoteFileInfoSource remoteFileInfoSource = null;
        if (enableIncrementalScanRanges) {
            remoteFileInfoSource = GlobalStateMgr.getCurrentState().getMetadataMgr().getRemoteFilesAsync(deltaLakeTable, params);
        } else {
            remoteFileInfoSource = new RemoteFileInfoDefaultSource(
                    GlobalStateMgr.getCurrentState().getMetadataMgr().getRemoteFiles(deltaLakeTable, params));
        }
        scanRangeSource = new DeltaConnectorScanRangeSource(deltaLakeTable, remoteFileInfoSource);
    }

    @Override
    protected String getNodeExplainString(String prefix, TExplainLevel detailLevel) {
        StringBuilder output = new StringBuilder();

        output.append(prefix).append("TABLE: ").append(deltaLakeTable.getName()).append("\n");

        if (null != sortColumn) {
            output.append(prefix).append("SORT COLUMN: ").append(sortColumn).append("\n");
        }
        if (!scanNodePredicates.getPartitionConjuncts().isEmpty()) {
            output.append(prefix).append("PARTITION PREDICATES: ").append(
                    getExplainString(scanNodePredicates.getPartitionConjuncts())).append("\n");
        }
        if (!scanNodePredicates.getNonPartitionConjuncts().isEmpty()) {
            output.append(prefix).append("NON-PARTITION PREDICATES: ").append(
                    getExplainString(scanNodePredicates.getNonPartitionConjuncts())).append("\n");
        }
        if (!scanNodePredicates.getNoEvalPartitionConjuncts().isEmpty()) {
            output.append(prefix).append("NO EVAL-PARTITION PREDICATES: ").append(
                    getExplainString(scanNodePredicates.getNoEvalPartitionConjuncts())).append("\n");
        }
        if (!scanNodePredicates.getMinMaxConjuncts().isEmpty()) {
            output.append(prefix).append("MIN/MAX PREDICATES: ").append(
                    getExplainString(scanNodePredicates.getMinMaxConjuncts())).append("\n");
        }

        output.append(prefix).append(String.format("cardinality=%s", cardinality));
        output.append("\n");

        output.append(prefix).append(String.format("avgRowSize=%s", avgRowSize));
        output.append("\n");

        if (detailLevel == TExplainLevel.VERBOSE) {
            HdfsScanNode.appendDataCacheOptionsInExplain(output, prefix, dataCacheOptions);

            for (SlotDescriptor slotDescriptor : desc.getSlots()) {
                Type type = slotDescriptor.getOriginType();
                if (type.isComplexType()) {
                    output.append(prefix)
                            .append(String.format("Pruned type: %d <-> [%s]\n", slotDescriptor.getId().asInt(), type));
                }
            }

            List<String> partitionNames = GlobalStateMgr.getCurrentState().getMetadataMgr().listPartitionNames(
                    deltaLakeTable.getCatalogName(), deltaLakeTable.getCatalogDBName(), deltaLakeTable.getCatalogTableName(),
                    ConnectorMetadatRequestContext.DEFAULT);

            if (selectedPartitionCount == -1) {
                if (scanRangeSource != null) {
                    // we have to consume all scan ranges to know how many partition been selected.
                    while (scanRangeSource.hasMoreOutput()) {
                        scanRangeSource.getOutputs(1000);
                    }
                    selectedPartitionCount = scanRangeSource.selectedPartitionCount();
                } else {
                    selectedPartitionCount = 0;
                }
            }

            output.append(prefix).append(
                    String.format("partitions=%s/%s", selectedPartitionCount,
                            partitionNames.size() == 0 ? 1 : partitionNames.size()));
            output.append("\n");
        }

        return output.toString();
    }

    // BE delegation methods (same pattern as OlapScanNode)
    public boolean isBeDelegationEnabled() {
        return beDelegationEnabled;
    }

    public void setBeDelegationEnabled(boolean beDelegationEnabled) {
        this.beDelegationEnabled = beDelegationEnabled;
    }

    public Map<String, TNetworkAddress> getFileToOwnerBeMapping() {
        return fileToOwnerBeMapping;
    }

    public void setFileToOwnerBeMapping(Map<String, TNetworkAddress> fileToOwnerBeMapping) {
        this.fileToOwnerBeMapping = fileToOwnerBeMapping;
    }

    /**
     * Builds the file-to-owner BE mapping based on scan range locations.
     * This identifies which BE should process each DeltaLake file based on load balancing.
     */
    public void buildFileToOwnerBeMapping() {
        if (!beDelegationEnabled) {
            return;
        }

        fileToOwnerBeMapping.clear();

        // Get available backends from the cluster
        SystemInfoService systemInfoService = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
        List<Backend> availableBackends = new ArrayList<>();
        
        // Get all alive backends that can be used for delegation
        for (Backend backend : systemInfoService.getIdToBackend().values()) {
            if (backend.isAlive() && !backend.isDecommissioned()) {
                availableBackends.add(backend);
            }
        }
        
        if (availableBackends.isEmpty()) {
            LOG.warn("No available backends for DeltaLake delegation!");
            return;
        }
        
        LOG.info("Found {} available backends for DeltaLake delegation", availableBackends.size());

        // CRITICAL FIX for delegation: When called from PlanFragmentBuilder for delegation setup,
        // we MUST build the mapping immediately, not defer it. The DelegateScanNode constructor
        // needs the mapping to be available right after this call.
        if (scanRangeSource == null) {
            return;
        }
        
        
        // Force retrieval and caching of scan ranges so we can build the mapping immediately
        try {
            // This will populate cachedScanRanges if not already done
            List<TScanRangeLocations> scanRanges = getScanRangeLocationsForDelegation();
            if (scanRanges != null && !scanRanges.isEmpty()) {
                buildFileToOwnerBeMappingInternal();
            } else {
            }
        } catch (Exception e) {
        }
    }
    
    /**
     * Internal method to build file-to-BE mapping using cached scan ranges.
     * This avoids consuming the scan range source multiple times.
     */
    private void buildFileToOwnerBeMappingInternal() {
        if (!beDelegationEnabled || cachedScanRanges == null || cachedScanRanges.isEmpty()) {
            return;
        }

        fileToOwnerBeMapping.clear();

        // Get available backends from the cluster
        SystemInfoService systemInfoService = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
        List<Backend> availableBackends = new ArrayList<>();
        
        // Get all alive backends that can be used for delegation
        for (Backend backend : systemInfoService.getIdToBackend().values()) {
            if (backend.isAlive() && !backend.isDecommissioned()) {
                availableBackends.add(backend);
            }
        }
        
        if (availableBackends.isEmpty()) {
            LOG.warn("No available backends for DeltaLake delegation!");
            return;
        }
        

        // Use cached scan ranges instead of consuming the source
        List<TScanRangeLocations> scanRanges = cachedScanRanges;
        int beIndex = 0;
        
        
        for (TScanRangeLocations scanRangeLocation : scanRanges) {
            if (scanRangeLocation.scan_range.hdfs_scan_range != null) {
                String filePath = scanRangeLocation.scan_range.hdfs_scan_range.full_path;
                if (filePath == null || filePath.isEmpty()) {
                    filePath = scanRangeLocation.scan_range.hdfs_scan_range.relative_path;
                }
                
                // Skip if this file is already assigned
                if (filePath != null && !fileToOwnerBeMapping.containsKey(filePath)) {
                    // Round-robin assignment across available backends
                    Backend selectedBackend = availableBackends.get(beIndex % availableBackends.size());
                    TNetworkAddress beAddress = selectedBackend.getAddress();
                    
                    fileToOwnerBeMapping.put(filePath, beAddress);
                    
                    beIndex++;
                }
            }
        }
        
    }

    @Override
    protected void toThrift(TPlanNode msg) {
        
        msg.node_type = TPlanNodeType.HDFS_SCAN_NODE;
        THdfsScanNode tHdfsScanNode = new THdfsScanNode();
        tHdfsScanNode.setTuple_id(desc.getId().asInt());
        msg.hdfs_scan_node = tHdfsScanNode;

        if (deltaLakeTable != null) {
            msg.hdfs_scan_node.setTable_name(deltaLakeTable.getName());
        }

        HdfsScanNode.setScanOptimizeOptionToThrift(tHdfsScanNode, this);
        HdfsScanNode.setCloudConfigurationToThrift(tHdfsScanNode, cloudConfiguration);
        HdfsScanNode.setMinMaxConjunctsToThrift(tHdfsScanNode, this, this.getScanNodePredicates());
        HdfsScanNode.setPartitionConjunctsToThrift(tHdfsScanNode, this, this.getScanNodePredicates());
        HdfsScanNode.setDataCacheOptionsToThrift(tHdfsScanNode, dataCacheOptions);
        
        // Set BE delegation flag if enabled
        if (beDelegationEnabled) {
            tHdfsScanNode.setBe_delegation_enabled(true);
        } else {
        }
        
    }

    @Override
    public boolean canUseRuntimeAdaptiveDop() {
        return true;
    }
}
