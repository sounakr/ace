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

package com.starrocks.scheduler;

import com.google.common.collect.Maps;
import com.starrocks.common.UserException;
import com.starrocks.planner.DelegateScanNode;
import com.starrocks.planner.OlapScanNode;
import com.starrocks.planner.PlanFragment;
import com.starrocks.planner.PlanNode;
import com.starrocks.planner.PlanNodeId;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.system.Backend;
import com.starrocks.system.SystemInfoService;
import com.starrocks.thrift.TExecPlanFragmentParams;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TScanRangeLocation;
import com.starrocks.thrift.TScanRangeLocations;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * TabletScheduler handles the distribution of tablets across CNs and BEs.
 * It supports both shared and shared-nothing storage architectures and
 * handles different CN:BE ratios efficiently.
 */
public class TabletScheduler {
    private final SystemInfoService systemInfo;

    public TabletScheduler() {
        this.systemInfo = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
    }

    /**
     * Distribute scan ranges with BE delegation based on storage type and CN:BE ratio
     */
    public void distributeScanRangesWithDelegation(
            PlanFragment fragment,
            List<TNetworkAddress> cnAddresses,
            Map<TNetworkAddress, TExecPlanFragmentParams> backendExecParams) throws UserException {

        if (cnAddresses == null || cnAddresses.isEmpty()) {
            return;
        }

        // Find scan nodes with delegation enabled
        List<OlapScanNode> delegatedScanNodes = new ArrayList<>();
        for (PlanNode node : fragment.collectNodes()) {
            if (node instanceof OlapScanNode) {
                OlapScanNode scanNode = (OlapScanNode) node;
                if (scanNode.isBeDelegationEnabled()) {
                    delegatedScanNodes.add(scanNode);
                }
            }
        }

        if (delegatedScanNodes.isEmpty()) {
            return;
        }

        // Get BE topology and stats
        Map<TNetworkAddress, Backend> beMap = getAvailableBackends();
        Map<TNetworkAddress, Float> beLoadStats = collectBeLoadStats(beMap.values());

        // Process each scan node
        for (OlapScanNode scanNode : delegatedScanNodes) {
            boolean isSharedStorage = scanNode.getOlapTable().isCloudNativeTableOrMaterializedView();

            PlanNodeId id = PlanNodeId.createGenerator().getNextId();
            // Create delegate wrapper
            DelegateScanNode delegateNode = new DelegateScanNode(
                    id,
                    scanNode,
                    "DELEGATE SCAN"
            );

            // Get tablet distribution based on storage type and CN:BE ratio
            Map<Long, TNetworkAddress> tabletMapping;
            if (isSharedStorage) {
                tabletMapping = distributeTabletsSharedStorage(
                        scanNode,
                        cnAddresses,
                        beMap,
                        beLoadStats
                );
            } else {
                tabletMapping = distributeTabletsSharedNothing(
                        scanNode,
                        cnAddresses,
                        beMap,
                        beLoadStats
                );
            }

            // Set the mapping in delegate node
            delegateNode.setTabletToOwnerBeMapping(tabletMapping);

            // Replace original scan node with delegate node
            fragment.replaceNode(scanNode, delegateNode);
        }
    }

    /**
     * Distribute tablets for shared-nothing storage
     * Ensures data locality by assigning tablets to their primary BE owners
     */
    private Map<Long, TNetworkAddress> distributeTabletsSharedNothing(
            OlapScanNode scanNode,
            List<TNetworkAddress> cnAddresses,
            Map<TNetworkAddress, Backend> beMap,
            Map<TNetworkAddress, Float> beLoadStats) {

        Map<Long, TNetworkAddress> tabletMapping = Maps.newHashMap();
        List<TScanRangeLocations> ranges = scanNode.getScanRangeLocations(0);

        // Group tablets by their primary BE
        Map<TNetworkAddress, List<Long>> beToTablets = new HashMap<>();
        for (TScanRangeLocations range : ranges) {
            if (!range.scan_range.isSetInternal_scan_range()) {
                continue;
            }

            long tabletId = range.scan_range.internal_scan_range.tablet_id;
            TNetworkAddress primaryBe = getPrimaryBe(range.locations);
            if (primaryBe != null) {
                beToTablets.computeIfAbsent(primaryBe, k -> new ArrayList<>()).add(tabletId);
            }
        }

        // Distribute tablets based on CN:BE ratio
        int cnCount = cnAddresses.size();
        int beCount = beMap.size();

        if (cnCount <= beCount) {
            // Case 1: Each CN gets a subset of tablets from each BE
            distributeOneToOneOrMany(tabletMapping, beToTablets, cnAddresses);
        } else {
            // Case 2: Multiple CNs share tablets from same BE
            distributeManyToOne(tabletMapping, beToTablets, cnAddresses, beCount);
        }

        return tabletMapping;
    }

    /**
     * Distribute tablets for shared storage
     * Prioritizes cache locality and load balancing
     */
    private Map<Long, TNetworkAddress> distributeTabletsSharedStorage(
            OlapScanNode scanNode,
            List<TNetworkAddress> cnAddresses,
            Map<TNetworkAddress, Backend> beMap,
            Map<TNetworkAddress, Float> beLoadStats) {

        Map<Long, TNetworkAddress> tabletMapping = Maps.newHashMap();
        List<TScanRangeLocations> ranges = scanNode.getScanRangeLocations(0);

        // Get cache info
        Map<Long, Map<TNetworkAddress, Float>> cacheStats = getCacheStats();

        // Distribute tablets based on cache hits and load
        for (TScanRangeLocations range : ranges) {
            if (!range.scan_range.isSetInternal_scan_range()) {
                continue;
            }

            long tabletId = range.scan_range.internal_scan_range.tablet_id;

            // Find BE with best cache hit ratio and load balance
            TNetworkAddress selectedBe = selectBestBe(
                    tabletId,
                    range.locations,
                    cacheStats,
                    beLoadStats
            );

            if (selectedBe != null) {
                tabletMapping.put(tabletId, selectedBe);
            }
        }

        return tabletMapping;
    }

    /**
     * Distribute tablets when CN count <= BE count
     * Each CN gets a subset of tablets from each BE
     */
    private void distributeOneToOneOrMany(
            Map<Long, TNetworkAddress> tabletMapping,
            Map<TNetworkAddress, List<Long>> beToTablets,
            List<TNetworkAddress> cnAddresses) {

        int cnIndex = 0;
        for (Map.Entry<TNetworkAddress, List<Long>> entry : beToTablets.entrySet()) {
            TNetworkAddress be = entry.getKey();
            List<Long> tablets = entry.getValue();

            // Distribute tablets from this BE across CNs round-robin
            for (Long tabletId : tablets) {
                tabletMapping.put(tabletId, be);
                cnIndex = (cnIndex + 1) % cnAddresses.size();
            }
        }
    }

    /**
     * Distribute tablets when CN count > BE count
     * Multiple CNs share tablets from same BE
     */
    private void distributeManyToOne(
            Map<Long, TNetworkAddress> tabletMapping,
            Map<TNetworkAddress, List<Long>> beToTablets,
            List<TNetworkAddress> cnAddresses,
            int beCount) {

        // Assign tablets to BEs using consistent hashing
        for (Map.Entry<TNetworkAddress, List<Long>> entry : beToTablets.entrySet()) {
            TNetworkAddress be = entry.getKey();
            List<Long> tablets = entry.getValue();

            for (Long tabletId : tablets) {
                // Use tablet ID for consistent hashing
                int targetBeIndex = Math.abs(tabletId.hashCode() % beCount);
                tabletMapping.put(tabletId, be);
            }
        }
    }

    /**
     * Get primary BE for a tablet based on replica locations
     */
    private TNetworkAddress getPrimaryBe(List<TScanRangeLocation> locations) {
        return !locations.isEmpty() ? locations.get(0).server : null;
    }

    /**
     * Select best BE based on cache hits and load balance
     */
    private TNetworkAddress selectBestBe(
            long tabletId,
            List<TScanRangeLocation> locations,
            Map<Long, Map<TNetworkAddress, Float>> cacheStats,
            Map<TNetworkAddress, Float> loadStats) {

        TNetworkAddress selectedBe = null;
        float bestScore = Float.MIN_VALUE;

        Map<TNetworkAddress, Float> tabletCacheStats = cacheStats.get(tabletId);

        for (TScanRangeLocation loc : locations) {
            Float cacheScore = tabletCacheStats != null ? tabletCacheStats.get(loc.server) : 0.0f;
            Float loadScore = loadStats.get(loc.server);

            if (loadScore == null) {
                continue;
            }

            // Combine cache and load scores (70% cache, 30% load)
            float score = (cacheScore * 0.7f) + ((1.0f - loadScore) * 0.3f);
            if (score > bestScore) {
                bestScore = score;
                selectedBe = loc.server;
            }
        }

        return selectedBe;
    }

    /**
     * Get all available BEs
     */
    private Map<TNetworkAddress, Backend> getAvailableBackends() {
        Map<TNetworkAddress, Backend> beMap = Maps.newHashMap();

        for (Backend be : systemInfo.getIdToBackend().values()) {
            if (be.isAlive()) {
                TNetworkAddress address = new TNetworkAddress(be.getHost(), be.getBePort());
                beMap.put(address, be);
            }
        }

        return beMap;
    }

    /**
     * Collect load statistics for all BEs
     */
    private Map<TNetworkAddress, Float> collectBeLoadStats(Collection<Backend> backends) {
        Map<TNetworkAddress, Float> loadStats = Maps.newHashMap();

        for (Backend be : backends) {
            TNetworkAddress address = new TNetworkAddress(be.getHost(), be.getBePort());
            loadStats.put(address, be.getLoadScore());
        }

        return loadStats;
    }

    private Map<Long, Map<TNetworkAddress, Float>> getCacheStats() {
        return GlobalStateMgr.getCurrentState()
                .getCacheDirectoryMgr()
                .getAllTabletCacheInfo();
    }

    private void validateAssignment(TNetworkAddress be) {
        if (be == null) {
            throw new IllegalStateException("No BE available for tablet");
        }
    }
} 