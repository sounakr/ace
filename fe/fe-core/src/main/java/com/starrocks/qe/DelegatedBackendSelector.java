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

package com.starrocks.qe;

import com.starrocks.common.UserException;
import com.starrocks.planner.DelegateScanNode;
import com.starrocks.planner.ScanNode;
import com.starrocks.qe.scheduler.WorkerProvider;
import com.starrocks.system.ComputeNode;
import com.starrocks.thrift.TScanRangeLocations;
import com.starrocks.thrift.TScanRangeParams;

import java.util.List;

/**
 * Backend selector for DelegateScanNode that ensures:
 * 1. Fragment instances are created on CN workers (for delegation coordination)
 * 2. Scan ranges are properly mapped for BE execution
 */
public class DelegatedBackendSelector implements BackendSelector {
    private final DelegateScanNode scanNode;
    private final List<TScanRangeLocations> locations;
    private final FragmentScanRangeAssignment assignment;
    private final WorkerProvider workerProvider;

    public DelegatedBackendSelector(ScanNode scanNode,
                                    List<TScanRangeLocations> locations,
                                    FragmentScanRangeAssignment assignment,
                                    WorkerProvider workerProvider) {
        this.scanNode = (DelegateScanNode) scanNode;
        this.locations = locations;
        this.assignment = assignment;
        this.workerProvider = workerProvider;
    }

    @Override
    public void computeScanRangeAssignment() throws UserException {
        if (locations.isEmpty()) {
            return;
        }

        org.apache.logging.log4j.LogManager.getLogger(DelegatedBackendSelector.class)
                .warn("[DELEGATE_SCAN_SCHEDULER_TEMP] DelegatedBackendSelector.computeScanRangeAssignment called");
        org.apache.logging.log4j.LogManager.getLogger(DelegatedBackendSelector.class)
                .warn("[DELEGATE_SCAN_SCHEDULER_TEMP] - scanNode: " + scanNode.getClass().getSimpleName() +
                        " id=" + scanNode.getId());
        org.apache.logging.log4j.LogManager.getLogger(DelegatedBackendSelector.class)
                .warn("[DELEGATE_SCAN_SCHEDULER_TEMP] - locations count: " + locations.size());

        // For DelegateScanNode, we assign scan ranges to CN workers
        // The CN will coordinate with BEs for actual data scanning

        // CRITICAL FIX: Get ALL available CN workers for proper distribution
        java.util.List<Long> cnWorkerIds = new java.util.ArrayList<>();
        java.util.List<ComputeNode> allWorkers = new java.util.ArrayList<>(workerProvider.getAllWorkers());
        
        org.apache.logging.log4j.LogManager.getLogger(DelegatedBackendSelector.class)
                .warn("[DELEGATE_CN_DEBUG] Total workers available: {}", allWorkers.size());
        
        for (ComputeNode node : allWorkers) {
            org.apache.logging.log4j.LogManager.getLogger(DelegatedBackendSelector.class)
                    .warn("[DELEGATE_CN_DEBUG] Worker: id={}, host={}, port={}, isSetStoragePath={}", 
                          node.getId(), node.getHost(), node.getBePort(), 
                          node.isSetStoragePath());
            
            if (!node.isSetStoragePath()) { // CN nodes don't have storage paths
                cnWorkerIds.add(node.getId());
                org.apache.logging.log4j.LogManager.getLogger(DelegatedBackendSelector.class)
                        .warn("[DELEGATE_CN_DEBUG] Added CN worker: id={}", node.getId());
            }
        }

        if (cnWorkerIds.isEmpty()) {
            org.apache.logging.log4j.LogManager.getLogger(DelegatedBackendSelector.class)
                    .error("[DELEGATE_CN_DEBUG] ERROR: No CN workers found! This will cause delegation to fail.");
            
            // CRITICAL FIX: In shared data mode, CNs might have storage paths set
            // Check using SystemInfoService to properly identify CNs
            org.apache.logging.log4j.LogManager.getLogger(DelegatedBackendSelector.class)
                    .warn("[DELEGATE_CN_DEBUG] No CNs found by storage path. Checking SystemInfoService...");
            
            try {
                com.starrocks.system.SystemInfoService systemInfo = 
                        com.starrocks.server.GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
                
                // Get compute nodes directly from SystemInfoService
                java.util.List<com.starrocks.system.ComputeNode> computeNodes = 
                        systemInfo.getComputeNodes();
                
                org.apache.logging.log4j.LogManager.getLogger(DelegatedBackendSelector.class)
                        .warn("[DELEGATE_CN_DEBUG] Found {} compute nodes from SystemInfoService", 
                              computeNodes.size());
                
                for (com.starrocks.system.ComputeNode cn : computeNodes) {
                    if (cn.isAlive()) {
                        cnWorkerIds.add(cn.getId());
                        org.apache.logging.log4j.LogManager.getLogger(DelegatedBackendSelector.class)
                                .warn("[DELEGATE_CN_DEBUG] Added CN from SystemInfoService: id={}, host={}", 
                                      cn.getId(), cn.getHost());
                    }
                }
            } catch (Exception e) {
                org.apache.logging.log4j.LogManager.getLogger(DelegatedBackendSelector.class)
                        .error("[DELEGATE_CN_DEBUG] Failed to get CNs from SystemInfoService", e);
            }
            
            // Fallback: Use ID range heuristic
            if (cnWorkerIds.isEmpty()) {
                for (ComputeNode node : allWorkers) {
                    if (node.getId() >= 1000000) { // Typical CN IDs are > 1M
                        cnWorkerIds.add(node.getId());
                        org.apache.logging.log4j.LogManager.getLogger(DelegatedBackendSelector.class)
                                .warn("[DELEGATE_CN_DEBUG] Found potential CN by ID range: id={}", node.getId());
                    }
                }
            }
            
            if (cnWorkerIds.isEmpty()) {
                throw new UserException("No available CN workers for delegation - " + 
                        "checked storage path, SystemInfoService, and ID range");
            }
        }

        org.apache.logging.log4j.LogManager.getLogger(DelegatedBackendSelector.class)
                .warn("[DELEGATE_SCAN_CN_DISTRIBUTION] Found " + cnWorkerIds.size() + " available CNs: " + cnWorkerIds);

        // CRITICAL FIX: Distribute scan ranges round-robin among available CNs
        int cnIndex = 0;
        java.util.Map<Long, Integer> cnToRangeCount = new java.util.HashMap<>();
        
        for (TScanRangeLocations range : locations) {
            // Select CN in round-robin fashion
            long selectedCnId = cnWorkerIds.get(cnIndex % cnWorkerIds.size());
            ComputeNode selectedCn = workerProvider.getWorkerById(selectedCnId);
            
            // Track assignment count per CN
            cnToRangeCount.put(selectedCnId, cnToRangeCount.getOrDefault(selectedCnId, 0) + 1);
            
            // Create scan range params
            TScanRangeParams params = new TScanRangeParams();
            params.setScan_range(range.scan_range);
            assignment.put(selectedCnId, scanNode.getId().asInt(), params);
            
            org.apache.logging.log4j.LogManager.getLogger(DelegatedBackendSelector.class)
                    .debug("[DELEGATE_SCAN_CN_DISTRIBUTION] Assigned range to CN " + selectedCnId + 
                           " (" + selectedCn.getHost() + ")");
            
            cnIndex++;
        }

        // Log distribution summary
        org.apache.logging.log4j.LogManager.getLogger(DelegatedBackendSelector.class)
                .warn("[DELEGATE_SCAN_CN_DISTRIBUTION] Scan range distribution summary:");
        for (java.util.Map.Entry<Long, Integer> entry : cnToRangeCount.entrySet()) {
            ComputeNode cn = workerProvider.getWorkerById(entry.getKey());
            org.apache.logging.log4j.LogManager.getLogger(DelegatedBackendSelector.class)
                    .warn("[DELEGATE_SCAN_CN_DISTRIBUTION]   CN " + entry.getKey() + 
                          " (" + cn.getHost() + "): " + entry.getValue() + " ranges");
        }
        
        org.apache.logging.log4j.LogManager.getLogger(DelegatedBackendSelector.class)
                .warn("[DELEGATE_SCAN_CN_DISTRIBUTION] Total " + locations.size() + 
                      " scan ranges distributed across " + cnWorkerIds.size() + " CNs");
    }
}
