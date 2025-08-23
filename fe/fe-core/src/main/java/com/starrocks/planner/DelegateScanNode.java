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

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.starrocks.analysis.TupleDescriptor;
import com.starrocks.analysis.TupleId;
import com.starrocks.analysis.SlotDescriptor;
import com.starrocks.analysis.Expr;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.DeltaLakeTable;
import com.starrocks.connector.CatalogConnector;
import com.starrocks.credential.CloudConfiguration;
import com.starrocks.sql.plan.HDFSScanNodePredicates;
import com.starrocks.common.UserException;
import com.starrocks.thrift.*;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.system.SystemInfoService;
import com.starrocks.system.Backend;
import com.starrocks.system.ComputeNode;
import com.starrocks.server.RunMode;
import com.starrocks.thrift.TScanRangeLocation;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.thrift.TException;
import org.apache.thrift.TSerializer;
import org.apache.thrift.protocol.TBinaryProtocol;

import java.util.*;

/**
 * DelegateScanNode wraps scan nodes and handles BE delegation.
 * It runs on the CN side and coordinates sending scan requests to BEs.
 * Supports both tablet-level (OLAP) and file-level (DeltaLake) delegation.
 * Supports both shared and shared-nothing storage architectures.
 */
public class DelegateScanNode extends ScanNode {
    private static final Logger LOG = LogManager.getLogger(DelegateScanNode.class);

    // Delegation types supported
    public enum DelegationType {
        TABLET_LEVEL,    // OlapScanNode delegation (tablet-based)
        DELTALAKE_FILE   // DeltaLakeScanNode delegation (file-based, complete functionality transfer)
    }

    // The wrapped scan node that will be serialized and sent to BEs
    private final ScanNode wrappedScanNode;
    private final DelegationType delegationType;

    // Legacy tablet-specific mappings (for TABLET_LEVEL delegation and backward compatibility)
    private Map<Long, TNetworkAddress> tabletToOwnerBeMapping = Maps.newHashMap();
    private Map<Long, TNetworkAddress> tabletToOwnerBeBrpcMapping = Maps.newHashMap();

    // Generic data unit mappings (for both TABLET_LEVEL and DELTALAKE_FILE delegation)
    // For TABLET_LEVEL: contains string(tablet_id) -> BE mappings
    // For DELTALAKE_FILE: contains file_path -> BE mappings
    private Map<String, TNetworkAddress> dataUnitToOwnerBeMapping = Maps.newHashMap();
    private Map<String, TNetworkAddress> dataUnitToOwnerBeBrpcMapping = Maps.newHashMap();

    // Cache info for shared storage
    private Map<Long, Map<TNetworkAddress, Float>> tabletCacheStats = Maps.newHashMap();

    // BE load stats for load balancing
    private Map<TNetworkAddress, Float> beLoadStats = Maps.newHashMap();

    // FE-assigned backend_id mapping: hostname -> backend_id  
    // This preserves the FE-assigned backend_id for each BE hostname for delegation
    private Map<String, Long> beHostnameToBackendId = Maps.newHashMap();

    // Whether this table uses shared storage
    private final boolean isSharedStorage;

    // Serialized fragment parameters for delegation (set during scheduling phase)
    private byte[] serializedFragmentParams = null;

    // DeltaLake-specific context for complete BE delegation
    private TDeltaLakeTableContext deltaLakeContext = null;

    // Constructor for OlapScanNode delegation (backward compatibility)
    public DelegateScanNode(PlanNodeId id, OlapScanNode wrappedNode, String planNodeName) {
        super(id, wrappedNode.getDesc(), planNodeName);
        this.wrappedScanNode = wrappedNode;
        this.delegationType = DelegationType.TABLET_LEVEL;
        this.isSharedStorage = wrappedNode.getOlapTable().isCloudNativeTableOrMaterializedView();

        LOG.warn("[DELEGATE_SCAN_NODE_CREATED] Created DelegateScanNode for OlapScanNode: " +
                "id=" + id + ", table=" + wrappedNode.getOlapTable().getName() + 
                ", isSharedStorage=" + this.isSharedStorage);

        // DelegateScanNode should NOT inherit filters from wrapped scan node!
        // The filters should remain in the wrapped scan node and be sent to BE during delegation.
        // DelegateScanNode is just a coordination/routing node, not a filtering node.
    }

    // Constructor for DeltaLakeScanNode delegation (complete functionality transfer)
    public DelegateScanNode(PlanNodeId id, DeltaLakeScanNode wrappedNode, String planNodeName) {
        super(id, wrappedNode.getDesc(), planNodeName);
        this.wrappedScanNode = wrappedNode;
        this.delegationType = DelegationType.DELTALAKE_FILE;
        this.isSharedStorage = true; // DeltaLake is always external shared storage


        // LAZY EXTRACTION: Don't extract mappings in constructor anymore
        // The mappings will be extracted later when needed (in toThrift or getScanRangeLocations)
        // This solves the timing issue where mappings aren't ready yet during construction
        LOG.warn("[DELEGATE_DELTALAKE_FE] DelegateScanNode CONSTRUCTOR completed - using LAZY mapping extraction");
    }

    /**
     * Lazily extract file-to-BE mappings from DeltaLakeScanNode when needed.
     * This solves the timing issue where mappings aren't ready during constructor.
     */
    private void ensureDeltaLakeMappingsExtracted() {
        if (delegationType != DelegationType.DELTALAKE_FILE) {
            return;
        }

        // Check if we've already extracted mappings
        if (!dataUnitToOwnerBeMapping.isEmpty()) {
            return; // Already extracted
        }

        DeltaLakeScanNode deltaNode = (DeltaLakeScanNode) wrappedScanNode;
        Map<String, TNetworkAddress> fileMapping = deltaNode.getFileToOwnerBeMapping();

        LOG.warn("[DELEGATE_DELTALAKE_FE] Lazy extraction: checking fileMapping from wrapped node: {} mappings",
                fileMapping != null ? fileMapping.size() : "NULL");
        
        if (fileMapping != null && !fileMapping.isEmpty()) {
            dataUnitToOwnerBeMapping.putAll(fileMapping);
            LOG.warn("[DELEGATE_DELTALAKE_FE] Lazy extraction: extracted {} file-to-BE mappings",
                    fileMapping.size());
            
            // CRITICAL: Build BRPC mappings and backend ID mappings for CN-BE communication
            SystemInfoService infoService = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
            for (Map.Entry<String, TNetworkAddress> entry : fileMapping.entrySet()) {
                String file = entry.getKey();
                TNetworkAddress thriftAddr = entry.getValue();

                
                // Find the backend and get its BRPC address
                Backend backend = infoService.getBackendWithBePort(thriftAddr.hostname, thriftAddr.port);
                if (backend == null && RunMode.isSharedDataMode()) {
                    // In shared data mode, check compute nodes if backend lookup fails
                    ComputeNode cn = infoService.getComputeNodeWithBePort(thriftAddr.hostname, thriftAddr.port);
                    if (cn instanceof Backend) {
                        backend = (Backend) cn;
                    }
                }

                if (backend != null) {
                    TNetworkAddress brpcAddr = backend.getBrpcAddress();
                    dataUnitToOwnerBeBrpcMapping.put(file, brpcAddr);
                    
                    // Store backend ID mapping - use hostname only for consistency with OLAP delegation
                    beHostnameToBackendId.put(thriftAddr.hostname, backend.getId());

                } else {
                    LOG.error("[DELEGATE_DELTALAKE_FE] Cannot find backend/compute node for {}:{}, " +
                            "BRPC mapping will be missing!", thriftAddr.hostname, thriftAddr.port);
                }
            }
        } else {
            LOG.error("[DELEGATE_DELTALAKE_FE] Lazy extraction: No file-to-BE mappings found in DeltaLakeScanNode!");
        }

        LOG.warn("[DELEGATE_DELTALAKE_FE] Lazy extraction completed: " +
                "dataUnitToOwnerBeMapping={}, dataUnitToOwnerBeBrpcMapping={}, beHostnameToBackendId={}",
                dataUnitToOwnerBeMapping.size(),
                dataUnitToOwnerBeBrpcMapping.size(),
                beHostnameToBackendId.size());

    }

    // Generic constructor for future scan node types
    public DelegateScanNode(PlanNodeId id, ScanNode wrappedNode, String planNodeName, DelegationType delegationType) {
        super(id, wrappedNode.getDesc(), planNodeName);
        this.wrappedScanNode = wrappedNode;
        this.delegationType = delegationType;

        if (delegationType == DelegationType.TABLET_LEVEL && wrappedNode instanceof OlapScanNode) {
            this.isSharedStorage = ((OlapScanNode) wrappedNode).getOlapTable().isCloudNativeTableOrMaterializedView();
        } else {
            this.isSharedStorage = true; // External storage is always shared
        }
    }

    public void initFromThrift(TPlanNode tnode) throws UserException {
        if (tnode.isSetDelegate_scan_node()) {
            TDelegateScanNode delegateNode = tnode.getDelegate_scan_node();
            // Initialize tablet-to-BE mapping
            tabletToOwnerBeMapping.putAll(delegateNode.getTablet_to_be_map());

            // Initialize cache stats if available
            if (delegateNode.isSetTablet_cache_stats()) {
                for (Map.Entry<Long, Map<TNetworkAddress, Double>> entry :
                        delegateNode.getTablet_cache_stats().entrySet()) {
                    Map<TNetworkAddress, Float> inner = Maps.newHashMap();
                    for (Map.Entry<TNetworkAddress, Double> innerEntry : entry.getValue().entrySet()) {
                        inner.put(innerEntry.getKey(), innerEntry.getValue().floatValue());
                    }
                    tabletCacheStats.put(entry.getKey(), inner);
                }
            }

            // Initialize BE load stats
            if (delegateNode.isSetBe_load_stats()) {
                Map<TNetworkAddress, Double> loadStats = Maps.newHashMap();
                for (Map.Entry<TNetworkAddress, Double> entry : delegateNode.getBe_load_stats().entrySet()) {
                    beLoadStats.put(entry.getKey(), entry.getValue().floatValue());
                }
            }
        }
    }

    @Override
    protected void toThrift(TPlanNode msg) {
        
        msg.node_type = TPlanNodeType.DELEGATE_SCAN_NODE;
        msg.delegate_scan_node = new TDelegateScanNode();

        // Set serialized fragment parameters if available
        // Note: This is populated during the scheduling phase when TExecPlanFragmentParams is available
        if (serializedFragmentParams != null) {
            msg.delegate_scan_node.setSerialized_fragment_params(serializedFragmentParams);
            // Log successful serialization for debugging
        } else {
            // Log missing serialization for debugging
        }
        // If not set, the BE will handle this case (likely return an error or skip delegation)

        // Add tablet-to-BE mapping
        msg.delegate_scan_node.setTablet_to_be_map(tabletToOwnerBeMapping);

        // CRITICAL: Add BRPC mapping for proper BE-to-BE delegation communication
        if (!tabletToOwnerBeBrpcMapping.isEmpty()) {
            msg.delegate_scan_node.setTablet_to_be_brpc_map(tabletToOwnerBeBrpcMapping);
        } else {
        }

        // Add cache stats for shared storage
        if (!tabletCacheStats.isEmpty()) {
            Map<Long, Map<TNetworkAddress, Double>> cacheStats = Maps.newHashMap();
            for (Map.Entry<Long, Map<TNetworkAddress, Float>> entry : tabletCacheStats.entrySet()) {
                Map<TNetworkAddress, Double> inner = Maps.newHashMap();
                for (Map.Entry<TNetworkAddress, Float> innerEntry : entry.getValue().entrySet()) {
                    inner.put(innerEntry.getKey(), Double.valueOf(innerEntry.getValue()));
                }
                cacheStats.put(entry.getKey(), inner);
            }
            msg.delegate_scan_node.setTablet_cache_stats(cacheStats);
        }

        // Add BE load stats
        if (!beLoadStats.isEmpty()) {
            Map<TNetworkAddress, Double> loadStats = Maps.newHashMap();
            for (Map.Entry<TNetworkAddress, Float> entry : beLoadStats.entrySet()) {
                loadStats.put(entry.getKey(), Double.valueOf(entry.getValue()));
            }
            msg.delegate_scan_node.setBe_load_stats(loadStats);
        }

        // Set storage type
        msg.delegate_scan_node.setIs_shared_storage(isSharedStorage);

        // Set delegation granularity and type
        if (delegationType == DelegationType.DELTALAKE_FILE) {
            // LAZY EXTRACTION: Extract mappings now if not already done
            ensureDeltaLakeMappingsExtracted();

            msg.delegate_scan_node.setDelegation_granularity(TDelegationGranularity.FILE_LEVEL);
            msg.delegate_scan_node.setIs_delta_lake_delegation(true);

            // Add DeltaLake-specific context if available
            if (deltaLakeContext != null) {
                msg.delegate_scan_node.setDelta_lake_context(deltaLakeContext);
            }

            // Add generic data unit mappings for file-level delegation
            if (!dataUnitToOwnerBeMapping.isEmpty()) {
                msg.delegate_scan_node.setData_unit_to_be_map(dataUnitToOwnerBeMapping);
                msg.delegate_scan_node.setData_unit_to_be_brpc_map(dataUnitToOwnerBeBrpcMapping);
                
                if (dataUnitToOwnerBeBrpcMapping.isEmpty()) {
                }
                
                // Debug: Log sample mappings (first 3)
                int count = 0;
                for (Map.Entry<String, TNetworkAddress> entry : dataUnitToOwnerBeMapping.entrySet()) {
                    if (count++ < 3) {
                    }
                }
                count = 0;
                for (Map.Entry<String, TNetworkAddress> entry : dataUnitToOwnerBeBrpcMapping.entrySet()) {
                    if (count++ < 3) {
                    }
                }
            } else {
            }
        } else {
            msg.delegate_scan_node.setDelegation_granularity(TDelegationGranularity.TABLET_LEVEL);
            msg.delegate_scan_node.setIs_delta_lake_delegation(false);

            // Convert tablet mappings to generic mappings for consistency
            if (!tabletToOwnerBeMapping.isEmpty()) {
                Map<String, TNetworkAddress> genericMapping = Maps.newHashMap();
                Map<String, TNetworkAddress> genericBrpcMapping = Maps.newHashMap();
                for (Map.Entry<Long, TNetworkAddress> entry : tabletToOwnerBeMapping.entrySet()) {
                    String tabletIdStr = String.valueOf(entry.getKey());
                    genericMapping.put(tabletIdStr, entry.getValue());

                    TNetworkAddress brpcAddr = tabletToOwnerBeBrpcMapping.get(entry.getKey());
                    if (brpcAddr != null) {
                        genericBrpcMapping.put(tabletIdStr, brpcAddr);
                    }
                }
                msg.delegate_scan_node.setData_unit_to_be_map(genericMapping);
                msg.delegate_scan_node.setData_unit_to_be_brpc_map(genericBrpcMapping);
            }
        }

        // CRITICAL: Add FE-assigned backend_id mapping for CN delegation
        if (!beHostnameToBackendId.isEmpty()) {
            msg.delegate_scan_node.setBe_hostname_to_backend_id(beHostnameToBackendId);
            // Log first few mappings
            int count = 0;
            for (Map.Entry<String, Long> entry : beHostnameToBackendId.entrySet()) {
                if (count++ < 3) {
                }
            }
        } else {
        }
        
        // Add DeltaLake-specific fields needed by CN
        if (delegationType == DelegationType.DELTALAKE_FILE && wrappedScanNode instanceof DeltaLakeScanNode) {
            DeltaLakeScanNode deltaLakeNode = (DeltaLakeScanNode) wrappedScanNode;
            
            // Set delegation enabled flag
            msg.delegate_scan_node.setBe_delegation_enabled(deltaLakeNode.isBeDelegationEnabled());
            
            // Set tuple ID
            msg.delegate_scan_node.setTuple_id(deltaLakeNode.getDesc().getId().asInt());
            
            // Set table name
            msg.delegate_scan_node.setTable_name(deltaLakeNode.getDeltaLakeTable().getName());
            
            // Extract scan node configuration by creating temporary thrift
            TPlanNode tempNode = new TPlanNode();
            deltaLakeNode.toThrift(tempNode);
            
            if (tempNode.isSetHdfs_scan_node()) {
                THdfsScanNode hdfsNode = tempNode.getHdfs_scan_node();
                
                // Set cloud configuration if available
                if (hdfsNode.isSetCloud_configuration()) {
                    msg.delegate_scan_node.setCloud_configuration(hdfsNode.getCloud_configuration());
                }
                
                // Set predicates
                if (hdfsNode.isSetMin_max_conjuncts()) {
                    msg.delegate_scan_node.setMin_max_conjuncts(hdfsNode.getMin_max_conjuncts());
                }
                
                if (hdfsNode.isSetPartition_conjuncts()) {
                    msg.delegate_scan_node.setPartition_conjuncts(hdfsNode.getPartition_conjuncts());
                }
                
                // Set data cache options
                if (hdfsNode.isSetDatacache_options()) {
                    msg.delegate_scan_node.setDatacache_options(hdfsNode.getDatacache_options());
                }

            }
        }

    }

    @Override
    public List<TScanRangeLocations> getScanRangeLocations(long maxScanRangeLength) {
        if (delegationType == DelegationType.DELTALAKE_FILE) {
            // LAZY EXTRACTION: Ensure mappings are extracted before processing scan ranges
            ensureDeltaLakeMappingsExtracted();

            // CRITICAL FIX: For DeltaLake delegation, we need to return actual scan ranges
            // so the scheduler can assign work to CNs
            List<TScanRangeLocations> ranges = wrappedScanNode.getScanRangeLocations(maxScanRangeLength);
            return buildDeltaLakeFileDelegation(ranges);
        }
        
        // For OlapScanNode (shared-nothing), continue with the existing flow
        List<TScanRangeLocations> ranges = wrappedScanNode.getScanRangeLocations(maxScanRangeLength);
        return buildTabletDelegation(ranges);
    }

    /**
     * Build delegation for tablet-level scanning (OlapScanNode)
     */
    private List<TScanRangeLocations> buildTabletDelegation(List<TScanRangeLocations> ranges) {
        LOG.warn("[CN_BE_DISTRIBUTION] Starting tablet delegation for {} scan ranges", ranges.size());
        
        List<TScanRangeLocations> delegatedRanges = Lists.newArrayList();
        Map<TNetworkAddress, List<Long>> beToTablets = Maps.newHashMap();
        
        for (TScanRangeLocations range : ranges) {
            if (range.scan_range.isSetInternal_scan_range()) {
                long tabletId = range.scan_range.internal_scan_range.tablet_id;
                
                LOG.warn("[CN_BE_DISTRIBUTION] Processing tablet {} with {} candidate locations", 
                        tabletId, range.locations.size());
                for (TScanRangeLocation loc : range.locations) {
                    LOG.warn("[CN_BE_DISTRIBUTION]   - Candidate BE: {}:{}", 
                            loc.server.hostname, loc.server.port);
                }
                
                TNetworkAddress targetBe = selectTargetBeForTablet(tabletId, range.locations);

                if (targetBe != null) {
                    // Track distribution
                    beToTablets.computeIfAbsent(targetBe, k -> Lists.newArrayList()).add(tabletId);
                    
                    // Route this range to selected BE and preserve FE-assigned backend_id
                    TScanRangeLocation newLocation = new TScanRangeLocation(targetBe);

                    // CRITICAL FIX: Preserve backend_id from original scan range location
                    // Find the original location that matches this targetBe and extract its backend_id
                    SystemInfoService systemInfo = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
                    Backend backend = systemInfo.getBackendWithBePort(targetBe.hostname, targetBe.port);
                    if (backend != null) {
                        newLocation.setBackend_id(backend.getId());
                        LOG.warn("[CN_BE_DISTRIBUTION] Tablet {} -> BE {}:{} (backend_id={})",
                                tabletId, targetBe.hostname, targetBe.port, backend.getId());
                    } else {
                        LOG.warn("[CN_BE_DISTRIBUTION] Could not find backend for {}:{}, backend_id will be unset",
                                targetBe.hostname, targetBe.port);
                    }

                    range.locations.clear();
                    range.locations.add(newLocation);
                    delegatedRanges.add(range);
                }
            }
        }
        
        // Log distribution summary
        LOG.warn("[CN_BE_DISTRIBUTION] Tablet distribution summary:");
        for (Map.Entry<TNetworkAddress, List<Long>> entry : beToTablets.entrySet()) {
            LOG.warn("[CN_BE_DISTRIBUTION]   BE {}:{} -> {} tablets: {}", 
                    entry.getKey().hostname, entry.getKey().port, 
                    entry.getValue().size(), entry.getValue());
        }
        
        return delegatedRanges;
    }

    /**
     * Build delegation for file-level scanning (DeltaLakeScanNode)
     */
    private List<TScanRangeLocations> buildDeltaLakeFileDelegation(List<TScanRangeLocations> ranges) {
        
        List<TScanRangeLocations> delegatedRanges = Lists.newArrayList();
        Map<TNetworkAddress, List<String>> beToFiles = Maps.newHashMap();
        Map<TNetworkAddress, Long> beToBytes = Maps.newHashMap();

        // Build file-to-BE assignment mapping if not already done
        if (dataUnitToOwnerBeMapping.isEmpty()) {
            buildDeltaLakeFileToBeMapping(ranges);
        }

        // Log the BE mapping summary

        for (TScanRangeLocations range : ranges) {
            if (range.scan_range.isSetHdfs_scan_range()) {
                String filePath = range.scan_range.hdfs_scan_range.full_path;
                if (filePath == null) {
                    // Try relative path
                    filePath = range.scan_range.hdfs_scan_range.relative_path;
                }

                // Log file details
                long fileSize = range.scan_range.hdfs_scan_range.file_length;

                TNetworkAddress targetBe = dataUnitToOwnerBeMapping.get(filePath);
                if (targetBe == null) {
                    // Fallback to load-based selection
                    targetBe = selectLeastLoadedBe(range.locations);
                }

                if (targetBe != null) {
                    // Track distribution
                    beToFiles.computeIfAbsent(targetBe, k -> Lists.newArrayList()).add(filePath);
                    beToBytes.merge(targetBe, fileSize, Long::sum);
                    
                    // Route this file to selected BE
                    TScanRangeLocation newLocation = new TScanRangeLocation(targetBe);
                    
                    // CRITICAL FIX: Set backend_id for DeltaLake delegation
                    SystemInfoService systemInfo = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
                    Backend backend = systemInfo.getBackendWithBePort(targetBe.hostname, targetBe.port);
                    if (backend != null) {
                        newLocation.setBackend_id(backend.getId());
                        // Also populate the hostname to backend_id mapping
                        this.beHostnameToBackendId.put(targetBe.hostname, backend.getId());
                    } else {
                    }
                    
                    range.locations.clear();
                    range.locations.add(newLocation);
                    delegatedRanges.add(range);
                } else {
                }
            }
        }

        // Log distribution summary
        for (Map.Entry<TNetworkAddress, List<String>> entry : beToFiles.entrySet()) {
            TNetworkAddress be = entry.getKey();
            List<String> files = entry.getValue();
            Long totalBytes = beToBytes.get(be);
            // Log first few files for debugging
            for (int i = 0; i < Math.min(3, files.size()); i++) {
            }
            if (files.size() > 3) {
            }
        }


        return delegatedRanges;
    }

    /**
     * Build file-to-BE assignment mapping for DeltaLake delegation
     * This implements a load-balanced distribution strategy for CN-to-BE delegation
     */
    private void buildDeltaLakeFileToBeMapping(List<TScanRangeLocations> ranges) {
        
        // Collect all available BEs from scan range locations
        Set<TNetworkAddress> availableBes = Sets.newHashSet();
        Map<TNetworkAddress, Long> beLoadBytes = Maps.newHashMap();
        List<String> allFiles = Lists.newArrayList();
        
        for (TScanRangeLocations range : ranges) {
            if (range.scan_range.isSetHdfs_scan_range()) {
                String filePath = range.scan_range.hdfs_scan_range.full_path;
                if (filePath == null) {
                    filePath = range.scan_range.hdfs_scan_range.relative_path;
                }
                if (filePath != null) {
                    allFiles.add(filePath);
                }
                
                // Collect all candidate BEs
                for (TScanRangeLocation location : range.locations) {
                    if (location.server != null && !location.server.hostname.equals("-1")) {
                        availableBes.add(location.server);
                        beLoadBytes.putIfAbsent(location.server, 0L);
                    }
                }
            }
        }

        for (TNetworkAddress be : availableBes) {
        }
        
        // If no valid BEs available, log error and return
        if (availableBes.isEmpty()) {
            return;
        }
        
        // Convert to list for round-robin assignment
        List<TNetworkAddress> beList = Lists.newArrayList(availableBes);
        int beIndex = 0;
        
        // Assign files to BEs using round-robin with load tracking
        for (TScanRangeLocations range : ranges) {
            if (range.scan_range.isSetHdfs_scan_range()) {
                String filePath = range.scan_range.hdfs_scan_range.full_path;
                if (filePath == null) {
                    filePath = range.scan_range.hdfs_scan_range.relative_path;
                }
                long fileSize = range.scan_range.hdfs_scan_range.file_length;

                if (filePath != null && !dataUnitToOwnerBeMapping.containsKey(filePath)) {
                    // Select BE using round-robin
                    TNetworkAddress selectedBe = beList.get(beIndex % beList.size());
                    beIndex++;
                    
                    dataUnitToOwnerBeMapping.put(filePath, selectedBe);
                    beLoadBytes.merge(selectedBe, fileSize, Long::sum);

                    // Build BRPC mapping and backend_id mapping
                    SystemInfoService systemInfo = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
                    Backend backend = systemInfo.getBackendWithBePort(selectedBe.hostname, selectedBe.port);
                    if (backend != null) {
                        TNetworkAddress brpcAddr = backend.getBrpcAddress();
                        if (brpcAddr != null) {
                            dataUnitToOwnerBeBrpcMapping.put(filePath, brpcAddr);
                        }
                        
                        // CRITICAL: Populate backend_id mapping
                        this.beHostnameToBackendId.put(selectedBe.hostname, backend.getId());
                    } else {
                    }
                }
            }
        }

        // Log load distribution
        for (Map.Entry<TNetworkAddress, Long> entry : beLoadBytes.entrySet()) {
            TNetworkAddress be = entry.getKey();
            long bytes = entry.getValue();
            long fileCount = dataUnitToOwnerBeMapping.values().stream()
                    .filter(addr -> addr.equals(be)).count();
        }

    }

    /**
     * Select best BE for a DeltaLake file based on various strategies
     */
    private TNetworkAddress selectBestBeForFile(String filePath, List<TScanRangeLocation> candidateBes) {
        if (candidateBes.isEmpty()) {
            return null;
        }

        // DeltaLake file assignment strategies:
        // 1. Load balancing (default)
        // 2. Cache awareness (if cache stats available)
        // 3. Round-robin for even distribution

        // For now, use simple round-robin based on file path hash
        int beIndex = Math.abs(filePath.hashCode()) % candidateBes.size();
        return candidateBes.get(beIndex).server;
    }

    /**
     * Select target BE for a tablet based on storage type and various factors
     */
    private TNetworkAddress selectTargetBeForTablet(long tabletId, List<TScanRangeLocation> candidates) {
        LOG.warn("[CN_BE_DISTRIBUTION] Selecting BE for tablet {} from {} candidates", 
                tabletId, candidates.size());
        
        // First check pre-computed mapping
        TNetworkAddress ownerBe = tabletToOwnerBeMapping.get(tabletId);
        if (ownerBe != null) {
            LOG.warn("[CN_BE_DISTRIBUTION] Using pre-computed mapping for tablet {} -> BE {}:{}", 
                    tabletId, ownerBe.hostname, ownerBe.port);
            return ownerBe;
        }

        TNetworkAddress selected;
        if (isSharedStorage) {
            LOG.warn("[CN_BE_DISTRIBUTION] Using shared storage selection for tablet {}", tabletId);
            selected = selectBeForSharedStorage(tabletId, candidates);
        } else {
            LOG.warn("[CN_BE_DISTRIBUTION] Using shared-nothing selection for tablet {}", tabletId);
            selected = selectBeForSharedNothing(tabletId, candidates);
        }
        
        if (selected != null) {
            LOG.warn("[CN_BE_DISTRIBUTION] Selected BE {}:{} for tablet {}", 
                    selected.hostname, selected.port, tabletId);
        } else {
            LOG.warn("[CN_BE_DISTRIBUTION] No BE selected for tablet {}", tabletId);
        }
        
        return selected;
    }

    /**
     * Select BE for shared storage based on cache status and load
     */
    private TNetworkAddress selectBeForSharedStorage(long tabletId,
                                                     List<TScanRangeLocation> candidates) {
        Map<TNetworkAddress, Float> cacheStats = tabletCacheStats.get(tabletId);
        if (cacheStats == null || cacheStats.isEmpty()) {
            // No cache info, use load-based selection
            return selectLeastLoadedBe(candidates);
        }

        // Find BE with best cache hit ratio
        TNetworkAddress bestBe = null;
        float bestScore = -1;

        for (TScanRangeLocation loc : candidates) {
            Float cacheScore = cacheStats.get(loc.server);
            Float loadScore = beLoadStats.get(loc.server);

            if (cacheScore == null || loadScore == null) {
                continue;
            }

            // Combine cache and load scores
            float score = (cacheScore * 0.7f) + ((1 - loadScore) * 0.3f);
            if (score > bestScore) {
                bestScore = score;
                bestBe = loc.server;
            }
        }

        return bestBe != null ? bestBe : selectLeastLoadedBe(candidates);
    }

    /**
     * Select BE for shared-nothing storage based on data locality and load
     */
    private TNetworkAddress selectBeForSharedNothing(long tabletId,
                                                     List<TScanRangeLocation> candidates) {
        // In shared-nothing, prefer the BE that owns the data
        for (TScanRangeLocation loc : candidates) {
            if (isTabletLocal(tabletId, loc.server)) {
                return loc.server;
            }
        }

        // Fallback to load-based selection if no local copy found
        return selectLeastLoadedBe(candidates);
    }

    /**
     * Select least loaded BE from candidates
     */
    private TNetworkAddress selectLeastLoadedBe(List<TScanRangeLocation> candidates) {
        TNetworkAddress leastLoadedBe = null;
        float minLoad = Float.MAX_VALUE;

        for (TScanRangeLocation loc : candidates) {
            Float load = beLoadStats.get(loc.server);
            if (load != null && load < minLoad) {
                minLoad = load;
                leastLoadedBe = loc.server;
            }
        }

        return leastLoadedBe != null ? leastLoadedBe :
                !candidates.isEmpty() ? candidates.get(0).server : null;
    }

    /**
     * Check if tablet is local to BE in shared-nothing mode
     */
    private boolean isTabletLocal(long tabletId, TNetworkAddress be) {
        SystemInfoService infoService =
                GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
        Backend backend = infoService.getBackendWithBePort(be.hostname, be.port);
        if (backend == null) {
            return false;
        }

        // Check if tablet is on this BE's local disk
        return backend.hasTablet(tabletId);
    }

    public void setTabletToOwnerBeMapping(Map<Long, TNetworkAddress> mapping) {
        this.tabletToOwnerBeMapping = mapping;

        // CRITICAL: Also create BRPC mapping by converting Thrift addresses to BRPC addresses
        this.tabletToOwnerBeBrpcMapping.clear();
        this.beHostnameToBackendId.clear();
        SystemInfoService infoService = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();

        for (Map.Entry<Long, TNetworkAddress> entry : mapping.entrySet()) {
            Long tabletId = entry.getKey();
            TNetworkAddress thriftAddr = entry.getValue();

            // Find the backend using the thrift address and get its BRPC address
            Backend backend = infoService.getBackendWithBePort(thriftAddr.hostname, thriftAddr.port);
            if (backend != null) {
                TNetworkAddress brpcAddr = backend.getBrpcAddress();
                this.tabletToOwnerBeBrpcMapping.put(tabletId, brpcAddr);

                // CRITICAL: Store FE-assigned backend_id for this hostname
                this.beHostnameToBackendId.put(thriftAddr.hostname, backend.getId());

                LOG.warn("[FE_BACKEND_ID_ASSIGNMENT_DEBUG] FE assigning tablet to BE: tablet_id={} backend_id={} hostname={} thrift_port={} brpc_port={}",
                        tabletId, backend.getId(), thriftAddr.hostname, thriftAddr.port, brpcAddr.port);
            } else {
            }
        }
    }

    public Map<Long, TNetworkAddress> getTabletToOwnerBeMapping() {
        return tabletToOwnerBeMapping;
    }

    /**
     * Get BRPC address for a given Thrift BE address
     */
    private TNetworkAddress getBrpcAddressForBe(TNetworkAddress thriftAddr) {
        SystemInfoService infoService = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
        Backend backend = infoService.getBackendWithBePort(thriftAddr.hostname, thriftAddr.port);
        return backend != null ? backend.getBrpcAddress() : null;
    }

    /**
     * Build complete DeltaLake table context for BE delegation
     */
    private TDeltaLakeTableContext buildDeltaLakeTableContext(DeltaLakeScanNode deltaNode) throws UserException {
        try {
            DeltaLakeTable deltaTable = deltaNode.getDeltaLakeTable();
            TDeltaLakeTableContext context = new TDeltaLakeTableContext();

            // Table identification
            context.setTable_name(deltaTable.getName());
            context.setTable_location(deltaTable.getTableLocation());
            context.setCatalog_name(deltaTable.getCatalogName());

            // Delta Lake snapshot information
            io.delta.kernel.internal.SnapshotImpl snapshot =
                    (io.delta.kernel.internal.SnapshotImpl) deltaTable.getDeltaSnapshot();
            context.setSnapshot_version(snapshot.getVersion(deltaTable.getDeltaEngine()));
            context.setProtocol_min_reader_version(snapshot.getProtocol().getMinReaderVersion());
            context.setProtocol_min_writer_version(snapshot.getProtocol().getMinWriterVersion());
            context.setTable_schema_json(snapshot.getMetadata().getSchemaString());

            // Partition information
            List<String> partitionColumns = deltaTable.getPartitionColumnNames();
            if (partitionColumns != null && !partitionColumns.isEmpty()) {
                context.setPartition_columns(partitionColumns);

                // Build partition column types
                List<TTypeDesc> partitionTypes = Lists.newArrayList();
                for (String columnName : partitionColumns) {
                    // Find column type from table schema
                    SlotDescriptor slotDesc = findSlotDescriptorByName(deltaNode.getDesc(), columnName);
                    if (slotDesc != null) {
                        partitionTypes.add(slotDesc.getType().toThrift());
                    }
                }
                context.setPartition_column_types(partitionTypes);
            }

            // Cloud configuration
            CloudConfiguration cloudConfig = getCloudConfigurationFromConnector(deltaTable);
            if (cloudConfig != null) {
                TCloudConfiguration tCloudConfig = new TCloudConfiguration();
                cloudConfig.toThrift(tCloudConfig);
                context.setCloud_configuration(tCloudConfig);
            }

            // Predicate context
            HDFSScanNodePredicates predicates = deltaNode.getScanNodePredicates();
            if (predicates != null) {
                context.setPartition_predicates(serializeExpressions(predicates.getPartitionConjuncts()));
                context.setNon_partition_predicates(serializeExpressions(predicates.getNonPartitionConjuncts()));
                context.setMin_max_predicates(serializeExpressions(predicates.getMinMaxConjuncts()));
            }

            // Scan configuration
            context.setEnable_incremental_scan(false); // Default for now
            context.setRemote_file_format("PARQUET"); // DeltaLake uses Parquet

            // DeltaLake features
            context.setEnable_deletion_vectors(true); // Enable DeltaLake 2.0+ features
            context.setEnable_column_mapping(false); // Default for now


            return context;

        } catch (Exception e) {
            throw new UserException("Failed to build DeltaLake context: " + e.getMessage());
        }
    }

    /**
     * Get cloud configuration from catalog connector
     */
    private CloudConfiguration getCloudConfigurationFromConnector(DeltaLakeTable deltaTable) {
        String catalog = deltaTable.getCatalogName();
        if (catalog == null) {
            return null;
        }

        CatalogConnector connector = GlobalStateMgr.getCurrentState().getConnectorMgr().getConnector(catalog);
        if (connector == null) {
            return null;
        }

        return connector.getMetadata().getCloudConfiguration();
    }

    /**
     * Find slot descriptor by column name
     */
    private SlotDescriptor findSlotDescriptorByName(TupleDescriptor tupleDesc, String columnName) {
        for (SlotDescriptor slotDesc : tupleDesc.getSlots()) {
            if (slotDesc.getColumn() != null && columnName.equals(slotDesc.getColumn().getName())) {
                return slotDesc;
            }
        }
        return null;
    }

    /**
     * Serialize expressions to thrift format
     */
    private List<TExpr> serializeExpressions(List<Expr> expressions) {
        if (expressions == null || expressions.isEmpty()) {
            return Lists.newArrayList();
        }

        List<TExpr> serializedExprs = Lists.newArrayList();
        for (Expr expr : expressions) {
            serializedExprs.add(expr.treeToThrift());
        }
        return serializedExprs;
    }

    public Map<Long, TNetworkAddress> getTabletToOwnerBeBrpcMapping() {
        return tabletToOwnerBeBrpcMapping;
    }

    public void setTabletCacheStats(Map<Long, Map<TNetworkAddress, Float>> stats) {
        this.tabletCacheStats = stats;
    }

    public void setBeLoadStats(Map<TNetworkAddress, Float> stats) {
        this.beLoadStats = stats;
    }

    public Map<String, Long> getBeHostnameToBackendId() {
        return beHostnameToBackendId;
    }

    public ScanNode getWrappedScanNode() {
        return wrappedScanNode;
    }

    public OlapScanNode getWrappedOlapScanNode() {
        if (delegationType == DelegationType.TABLET_LEVEL && wrappedScanNode instanceof OlapScanNode) {
            return (OlapScanNode) wrappedScanNode;
        }
        return null;
    }

    public DeltaLakeScanNode getWrappedDeltaLakeScanNode() {
        if (delegationType == DelegationType.DELTALAKE_FILE && wrappedScanNode instanceof DeltaLakeScanNode) {
            return (DeltaLakeScanNode) wrappedScanNode;
        }
        return null;
    }

    /**
     * Set the serialized fragment parameters for delegation.
     * This should be called during the scheduling phase when TExecPlanFragmentParams is available.
     * <p>
     * APPROACH: Create a clean fragment containing only the wrapped OlapScanNode data
     * that BEs can execute directly, rather than trying to modify the existing fragment.
     */
    public void setSerializedFragmentParams(TExecPlanFragmentParams fragmentParams) throws UserException {
        if (delegationType == DelegationType.DELTALAKE_FILE) {
            setSerializedFragmentParamsForDeltaLake(fragmentParams);
        } else {
            setSerializedFragmentParamsForTablet(fragmentParams);
        }
    }

    /**
     * Set serialized fragment parameters for DeltaLake delegation (complete functionality transfer)
     */
    private void setSerializedFragmentParamsForDeltaLake(TExecPlanFragmentParams fragmentParams) throws UserException {
        try {
            // CRITICAL: Build complete DeltaLake context for BE processing
            if (wrappedScanNode instanceof DeltaLakeScanNode) {
                DeltaLakeScanNode deltaNode = (DeltaLakeScanNode) wrappedScanNode;
                this.deltaLakeContext = buildDeltaLakeTableContext(deltaNode);

            }

            // Create fragment params with DeltaLake scan node data
            TExecPlanFragmentParams deltaFragmentParams = new TExecPlanFragmentParams();

            // Copy all execution context from original fragment
            deltaFragmentParams.setProtocol_version(fragmentParams.getProtocol_version());

            // CRITICAL FIX: Never use cached descriptor tables for delegation
            // Remote BEs don't have access to the originating BE's query context, so always serialize the full descriptor table
            // This prevents "Query terminates prematurely" errors when remote BEs try to access cached descriptor tables
            TDescriptorTable descTable = fragmentParams.getDesc_tbl();
            // descTable.setIs_cached(false);
            deltaFragmentParams.setDesc_tbl(descTable);
            deltaFragmentParams.setParams(new TPlanFragmentExecParams(fragmentParams.getParams()));
            deltaFragmentParams.setCoord(fragmentParams.getCoord());
            deltaFragmentParams.setQuery_globals(fragmentParams.getQuery_globals());

            // Copy and enhance query options
            if (fragmentParams.isSetQuery_options()) {
                TQueryOptions copyOptions = fragmentParams.getQuery_options().deepCopy();

                // Resolve AUTO compression for BE execution
                if (copyOptions.isSetTransmission_compression_type() &&
                        copyOptions.getTransmission_compression_type() == TCompressionType.AUTO) {
                    copyOptions.setTransmission_compression_type(TCompressionType.LZ4);
                }

                deltaFragmentParams.setQuery_options(copyOptions);
            }

            // CRITICAL FIX: Copy scan ranges for DeltaLake delegation
            // The scan ranges contain the file paths that need to be scanned
            if (fragmentParams.getParams().isSetPer_node_scan_ranges()) {
                deltaFragmentParams.getParams().setPer_node_scan_ranges(
                    fragmentParams.getParams().getPer_node_scan_ranges());

                // Enhanced logging to trace scan range details
                Map<Integer, List<TScanRangeParams>> scanRangeMap = fragmentParams.getParams().getPer_node_scan_ranges();
                LOG.warn("[DELEGATE_SCAN_RANGE] Total nodes with scan ranges: {}", scanRangeMap.size());

                for (Map.Entry<Integer, List<TScanRangeParams>> entry : scanRangeMap.entrySet()) {
                    int nodeId = entry.getKey();
                    List<TScanRangeParams> ranges = entry.getValue();
                    LOG.warn("[DELEGATE_SCAN_RANGE] Node {} has {} scan ranges", nodeId, ranges.size());

                    // Log first few scan ranges for debugging
                    for (int i = 0; i < Math.min(3, ranges.size()); i++) {
                        TScanRangeParams range = ranges.get(i);
                        if (range.getScan_range().isSetHdfs_scan_range()) {
                            THdfsScanRange hdfs = range.getScan_range().getHdfs_scan_range();
                            LOG.warn("[DELEGATE_SCAN_RANGE] Node {} Range[{}]: file={}, offset={}, length={}",
                                    nodeId, i,
                                    hdfs.isSetFull_path() ? hdfs.getFull_path() : hdfs.getRelative_path(),
                                    hdfs.getOffset(), hdfs.getLength());
                        }
                    }
                }

                LOG.warn("[DELEGATE_SCAN_RANGE] Scan ranges for wrapped node {}: {} ranges",
                        wrappedScanNode.getId().asInt(),
                        scanRangeMap.get(wrappedScanNode.getId().asInt()) != null ?
                        scanRangeMap.get(wrappedScanNode.getId().asInt()).size() : 0);
            } else {
                LOG.warn("[DELEGATE_SCAN_RANGE] WARNING: No scan ranges in original fragment params!");
            }

            // Ensure pipeline execution is enabled
            if (!deltaFragmentParams.isSetIs_pipeline() || !deltaFragmentParams.isIs_pipeline()) {
                deltaFragmentParams.setIs_pipeline(true);
            }

            // Create the fragment with DeltaLakeScanNode instead of DelegateScanNode
            TPlanFragment deltaFragment = new TPlanFragment(fragmentParams.getFragment());
            TPlan deltaPlan = new TPlan();

            // Create the DeltaLakeScanNode plan node using the wrapped node's data
            TPlanNode deltaPlanNode = new TPlanNode();
            wrappedScanNode.toThrift(deltaPlanNode);

            // CRITICAL: Use DelegateScanNode's ID for scan range matching
            deltaPlanNode.setNode_id(getId().asInt());

            // Serialize conjuncts from wrapped DeltaLakeScanNode
            List<Expr> wrappedConjuncts = wrappedScanNode.getConjuncts();
            if (wrappedConjuncts != null && !wrappedConjuncts.isEmpty()) {
                for (Expr e : wrappedConjuncts) {
                    deltaPlanNode.addToConjuncts(e.treeToThrift());
                }
                LOG.info("[DELEGATE_DELTALAKE_FE] Serialized {} conjuncts from DeltaLakeScanNode",
                        wrappedConjuncts.size());
            }

            // CRITICAL FIX: DeltaLakeScanNode.toThrift() ONLY sets node-specific fields!
            // We must manually set ALL required TPlanNode fields from the wrapped DeltaLakeScanNode

            // Set all required TPlanNode fields from wrapped node
            deltaPlanNode.setNum_children(wrappedScanNode.getChildren().size());
            deltaPlanNode.setLimit(wrappedScanNode.getLimit());

            // Set tuple IDs from wrapped node
            for (TupleId tid : wrappedScanNode.getTupleIds()) {
                deltaPlanNode.addToRow_tuples(tid.asInt());
                deltaPlanNode.addToNullable_tuples(wrappedScanNode.getNullableTupleIds().contains(tid));
            }

            // Set compact_data flag
            deltaPlanNode.setCompact_data(false);  // Scan nodes typically don't use compact data

            // Set up the plan with DeltaLakeScanNode
            List<TPlanNode> nodes = Lists.newArrayList(deltaPlanNode);
            deltaPlan.setNodes(nodes);
            deltaFragment.setPlan(deltaPlan);
            deltaFragmentParams.setFragment(deltaFragment);

            // Serialize the complete DeltaLake fragment
            TSerializer serializer = new TSerializer(new TBinaryProtocol.Factory());
            this.serializedFragmentParams = serializer.serialize(deltaFragmentParams);


        } catch (Exception e) {
            LOG.error("[DELEGATE_DELTALAKE_FE] Failed to serialize DeltaLake fragment for node {}: {}",
                    getId(), e.getMessage());
            throw new UserException("Failed to serialize DeltaLake fragment parameters: " + e.getMessage());
        }
    }

    /**
     * Set serialized fragment parameters for tablet delegation (existing logic)
     */
    private void setSerializedFragmentParamsForTablet(TExecPlanFragmentParams fragmentParams) throws UserException {
        try {
            // DEBUG: Log incoming fragment structure
            if (fragmentParams.getFragment().isSetOutput_sink()) {
            }
            for (int i = 0; i < Math.min(3, fragmentParams.getFragment().getPlan().getNodes().size()); i++) {
                TPlanNode node = fragmentParams.getFragment().getPlan().getNodes().get(i);
            }
            
            // Create a new fragment params structure with OlapScanNode data
            TExecPlanFragmentParams olapFragmentParams = new TExecPlanFragmentParams();

            // Copy all the execution context from the original fragment
            olapFragmentParams.setProtocol_version(fragmentParams.getProtocol_version());

            // TARGETED FIX: Ensure DelegateScanNode gets proper descriptor table
            // Check if the provided descriptor table has table descriptors
            TDescriptorTable descTable = fragmentParams.getDesc_tbl();
            boolean needsTableDescriptor = false;

            if (descTable.getTupleDescriptors().isEmpty()) {
                // Empty descriptor table - need to create everything
                descTable = createDescriptorTableForOlapScan();
            } else {
                // Check if table descriptors are missing
                if (descTable.getTableDescriptors() == null || descTable.getTableDescriptors().isEmpty()) {
                    needsTableDescriptor = true;
                } else {
                }
            }

            // Add table descriptor if missing
            if (needsTableDescriptor) {
                TupleDescriptor tupleDesc = wrappedScanNode.getDesc();
                if (tupleDesc.getTable() != null) {
                    TTableDescriptor tTableDesc = tupleDesc.getTable().toThrift(Lists.newArrayList());
                    if (descTable.getTableDescriptors() == null) {
                        descTable.setTableDescriptors(Lists.newArrayList());
                    }
                    descTable.getTableDescriptors().add(tTableDesc);
                } else {
                }
            }
            // CRITICAL FIX: Never use cached descriptor tables for delegation
            // Remote BEs don't have access to the originating BE's query context, so always serialize the full descriptor table
            // This prevents "Query terminates prematurely" errors when remote BEs try to access cached descriptor tables
            // descTable.setIs_cached(false);
            olapFragmentParams.setDesc_tbl(descTable);

            olapFragmentParams.setParams(new TPlanFragmentExecParams(fragmentParams.getParams()));
            olapFragmentParams.setCoord(fragmentParams.getCoord());
            olapFragmentParams.setQuery_globals(fragmentParams.getQuery_globals());
            // FIX: Properly copy query options preserving __isset flags
            TQueryOptions originalOptions = fragmentParams.getQuery_options();
            if (originalOptions != null) {
                // CRITICAL: Use deepCopy() method which preserves __isset flags
                TQueryOptions copyOptions = originalOptions.deepCopy();

                // CRITICAL FIX: Resolve AUTO compression to concrete type for BE execution
                // The BE's DataStreamSender::prepare() can't handle AUTO compression type,
                // so we need to resolve it to a concrete type here in the FE
                if (copyOptions.isSetTransmission_compression_type() &&
                        copyOptions.getTransmission_compression_type() == TCompressionType.AUTO) {
                    // Resolve AUTO to LZ4 which is fast and efficient for data transmission
                    copyOptions.setTransmission_compression_type(TCompressionType.LZ4);
                }

                // Log compression settings for debugging

                olapFragmentParams.setQuery_options(copyOptions);
            } else {
                olapFragmentParams.setQuery_options(originalOptions);
            }

            // Keep scan ranges as-is since we're using the DelegateScanNode's ID for the OlapScanNode
            // The scan ranges are already assigned to the correct ID (DelegateScanNode's ID)

            // Copy other important fields
            if (fragmentParams.isSetBackend_num()) {
                olapFragmentParams.setBackend_num(fragmentParams.getBackend_num());
            }
            if (fragmentParams.isSetIs_pipeline()) {
                olapFragmentParams.setIs_pipeline(fragmentParams.isIs_pipeline());
            }
            if (fragmentParams.isSetPipeline_dop()) {
                olapFragmentParams.setPipeline_dop(fragmentParams.getPipeline_dop());
            }

            // CRITICAL FIX: Ensure pipeline execution is ALWAYS enabled for delegated fragments
            // The BE must receive this with pipeline=true to use pipeline execution model
            // Traditional execution mode will cause "tablet not found" errors during delegation
            if (!olapFragmentParams.isSetIs_pipeline() || !olapFragmentParams.isIs_pipeline()) {
                olapFragmentParams.setIs_pipeline(true);
            }

            // CRITICAL FIX: Ensure exchange performance flags are set for delegation
            // These are required for proper DataStreamSender operation
            if (!olapFragmentParams.getParams().isSetEnable_exchange_pass_through()) {
                olapFragmentParams.getParams().setEnable_exchange_pass_through(true);
            }
            if (!olapFragmentParams.getParams().isSetEnable_exchange_perf()) {
                olapFragmentParams.getParams().setEnable_exchange_perf(true);
            }
            if (!olapFragmentParams.getParams().isSetSend_query_statistics_with_every_batch()) {
                olapFragmentParams.getParams().setSend_query_statistics_with_every_batch(false);
            }

            // Create the fragment with OlapScanNode instead of DelegateScanNode
            // CRITICAL FIX: Copy the entire original fragment to preserve all required fields (partition, etc.)
            TPlanFragment olapFragment = new TPlanFragment(fragmentParams.getFragment());
            TPlan olapPlan = new TPlan();

            // Create the OlapScanNode plan node using the wrapped node's exact data
            TPlanNode olapPlanNode = new TPlanNode();
            wrappedScanNode.toThrift(olapPlanNode);

            // CRITICAL: The OlapScanNode must use the DelegateScanNode's ID for scan range matching
            // Scan ranges are assigned to DelegateScanNode ID, so the BE must receive the same ID
            olapPlanNode.setNode_id(getId().asInt());

            // CRITICAL FIX: OlapScanNode.toThrift() only handles node-specific fields, but doesn't call
            // the parent PlanNode.treeToThriftHelper() that serializes conjuncts. We need to manually
            // serialize the conjuncts from the wrapped OlapScanNode here.
            List<Expr> wrappedConjuncts = wrappedScanNode.getConjuncts();
            if (wrappedConjuncts != null && !wrappedConjuncts.isEmpty()) {
                // Serialize conjuncts the same way PlanNode.treeToThriftHelper() does at lines 522-524
                for (Expr e : wrappedConjuncts) {
                    olapPlanNode.addToConjuncts(e.treeToThrift());
                }
                for (int i = 0; i < wrappedConjuncts.size(); i++) {
                }
            } else {
            }

            // CRITICAL FIX: OlapScanNode.toThrift() ONLY sets node-specific fields!
            // It does NOT set the required TPlanNode fields that are normally set by PlanNode.treeToThriftHelper()
            // We must manually set ALL required fields from the wrapped OlapScanNode

            // Set all required TPlanNode fields from wrapped node
            olapPlanNode.setNum_children(wrappedScanNode.getChildren().size());
            olapPlanNode.setLimit(wrappedScanNode.getLimit());

            // Set tuple IDs from wrapped node
            for (TupleId tid : wrappedScanNode.getTupleIds()) {
                olapPlanNode.addToRow_tuples(tid.asInt());
                olapPlanNode.addToNullable_tuples(wrappedScanNode.getNullableTupleIds().contains(tid));
            }

            // The conjuncts were already serialized above (lines 916-929)
            // The wrappedScanNode.toThrift() call set all OlapScanNode-specific fields

            // Set compact_data flag
            olapPlanNode.setCompact_data(false);  // Scan nodes typically don't use compact data

            // DO NOT copy filter-related fields - they should come from the wrapped OlapScanNode!
            // The wrappedScanNode.toThrift() has already properly serialized:
            // - conjuncts (WHERE clause predicates)
            // - pruned partition predicates
            // - runtime filters
            // - column filters
            // - all other OlapScanNode-specific optimizations

            // Final verification - check if conjuncts are properly set in the serialized node
            if (olapPlanNode.isSetConjuncts()) {
                for (int i = 0; i < olapPlanNode.getConjuncts().size(); i++) {
                }
            } else {
            }


            // Set up the plan with just the OlapScanNode (replace the DelegateScanNode)
            List<TPlanNode> nodes = Lists.newArrayList(olapPlanNode);
            olapPlan.setNodes(nodes);

            // Replace only the plan in the copied fragment, preserving all other fields
            olapFragment.setPlan(olapPlan);
            
            // CRITICAL DEBUG: Log the output_sink situation
            if (fragmentParams.getFragment().isSetOutput_sink()) {
                if (fragmentParams.getFragment().getOutput_sink().isSetStream_sink()) {
                }
            }
            // Fragment idx field removed - not available in this thrift version

            // Set the fragment
            olapFragmentParams.setFragment(olapFragment);

            // Serialize the clean OlapScanNode fragment
            TSerializer serializer = new TSerializer(new TBinaryProtocol.Factory());

            this.serializedFragmentParams = serializer.serialize(olapFragmentParams);


        } catch (TException e) {
            throw new UserException("Failed to serialize fragment parameters for delegation: " + e.getMessage());
        }
    }

    /**
     * Set the serialized fragment parameters directly from byte array.
     */
    public void setSerializedFragmentParams(byte[] serializedParams) {
        this.serializedFragmentParams = serializedParams;
    }

    /**
     * Create a proper descriptor table for OlapScanNode execution.
     * This is needed when the original descriptor table is empty (stage 2 optimization).
     */
    private TDescriptorTable createDescriptorTableForOlapScan() throws UserException {
        try {
            TDescriptorTable descTable = new TDescriptorTable();

            // Get the tuple descriptor from the wrapped OlapScanNode
            TupleDescriptor tupleDesc = wrappedScanNode.getDesc();

            // Convert to Thrift format
            TTupleDescriptor tTupleDesc = tupleDesc.toThrift();

            // Create lists for descriptors
            List<TTupleDescriptor> tupleDescriptors = Lists.newArrayList(tTupleDesc);
            List<TSlotDescriptor> slotDescriptors = Lists.newArrayList();
            List<TTableDescriptor> tableDescriptors = Lists.newArrayList();

            // Add all slot descriptors from the tuple
            for (SlotDescriptor slotDesc : tupleDesc.getSlots()) {
                slotDescriptors.add(slotDesc.toThrift());
            }

            // CRITICAL FIX: Add table descriptor (this was missing!)
            // The BE expects table descriptors to be present for tuple_desc->table_desc()->name() calls
            if (tupleDesc.getTable() != null) {
                TTableDescriptor tTableDesc = tupleDesc.getTable().toThrift(Lists.newArrayList());
                tableDescriptors.add(tTableDesc);
            } else {
            }

            // Set up the descriptor table
            descTable.setTupleDescriptors(tupleDescriptors);
            descTable.setSlotDescriptors(slotDescriptors);
            descTable.setTableDescriptors(tableDescriptors); // ADD THIS!
            // descTable.setIs_cachedIsSet(false);  // Force BE to always create new descriptor table for delegation


            return descTable;

        } catch (Exception e) {
            throw new UserException("Failed to create descriptor table for OlapScanNode: " + e.getMessage());
        }
    }

    @Override
    protected String getNodeExplainString(String prefix, TExplainLevel detailLevel) {
        StringBuilder output = new StringBuilder();

        // Show that this is a delegated scan
        output.append(prefix).append("DELEGATED SCAN\n");

        // Show the wrapped scan node's details
        output.append(prefix).append("WRAPPED SCAN:\n");
        output.append(wrappedScanNode.getNodeExplainString(prefix + "  ", detailLevel));

        // Show delegation-specific information
        if (detailLevel == TExplainLevel.VERBOSE) {
            output.append(prefix).append("DELEGATION INFO:\n");
            output.append(prefix).append("  Storage Type: ").append(isSharedStorage ? "Shared" : "Shared-Nothing").append("\n");
            output.append(prefix).append("  Tablet Count: ").append(tabletToOwnerBeMapping.size()).append("\n");

            // Show BE load stats if available
            if (!beLoadStats.isEmpty()) {
                output.append(prefix).append("  BE Load Stats:\n");
                for (Map.Entry<TNetworkAddress, Float> entry : beLoadStats.entrySet()) {
                    output.append(prefix).append("    ").append(entry.getKey().hostname)
                            .append(":").append(entry.getKey().port)
                            .append(": ").append(String.format("%.2f", entry.getValue()))
                            .append("\n");
                }
            }
        }

        return output.toString();
    }
}
