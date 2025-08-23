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

package com.starrocks.server;

import com.starrocks.thrift.TNetworkAddress;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Manages cache information for tablets across BEs.
 * This helps make intelligent routing decisions by tracking which BEs have data cached.
 */
public class CacheDirectoryMgr {
    private static final Logger LOG = LogManager.getLogger(CacheDirectoryMgr.class);

    // Cache TTL - entries older than this are considered stale
    private static final long CACHE_TTL_MS = 3 * 60 * 60 * 1000L; // 3 hours

    // Maps tabletId -> (beAddress -> heat)
    private final Map<Long, Map<TNetworkAddress, Float>> tabletToBeCacheMap = new ConcurrentHashMap<>();

    // Maps beId -> TNetworkAddress for quick lookups
    private final Map<Long, TNetworkAddress> beAddressMap = new ConcurrentHashMap<>();

    // Maps (tabletId, beAddress) -> last update timestamp
    private final Map<CacheKey, Long> lastUpdateMap = new ConcurrentHashMap<>();

    private final ReadWriteLock rwLock = new ReentrantReadWriteLock();

    /**
     * Update cache entry when BE reports its cache contents
     */
    public void updateCacheEntry(long tabletId, long beId, TNetworkAddress beAddress, float heat) {
        rwLock.writeLock().lock();
        try {
            Map<TNetworkAddress, Float> beHeatMap = tabletToBeCacheMap.computeIfAbsent(
                    tabletId, k -> new ConcurrentHashMap<>());
            beHeatMap.put(beAddress, heat);
            beAddressMap.put(beId, beAddress);
            lastUpdateMap.put(new CacheKey(tabletId, beAddress), System.currentTimeMillis());
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    /**
     * Get all tablet cache information for routing decisions
     */
    public Map<Long, Map<TNetworkAddress, Float>> getAllTabletCacheInfo() {
        cleanup(); // Remove stale entries
        rwLock.readLock().lock();
        try {
            // Return a copy to avoid concurrent modification
            Map<Long, Map<TNetworkAddress, Float>> result = new ConcurrentHashMap<>();
            for (Map.Entry<Long, Map<TNetworkAddress, Float>> entry : tabletToBeCacheMap.entrySet()) {
                result.put(entry.getKey(), new ConcurrentHashMap<>(entry.getValue()));
            }
            return result;
        } finally {
            rwLock.readLock().unlock();
        }
    }

    /**
     * Get cache heat score for a specific tablet on a BE
     */
    public float getTabletHeatScore(long tabletId, TNetworkAddress beAddress) {
        rwLock.readLock().lock();
        try {
            Map<TNetworkAddress, Float> beHeatMap = tabletToBeCacheMap.get(tabletId);
            if (beHeatMap == null) {
                return 0.0f;
            }
            Float heat = beHeatMap.get(beAddress);
            if (heat == null) {
                return 0.0f;
            }

            // Check if entry is stale
            CacheKey key = new CacheKey(tabletId, beAddress);
            Long lastUpdate = lastUpdateMap.get(key);
            if (lastUpdate == null || System.currentTimeMillis() - lastUpdate > CACHE_TTL_MS) {
                return 0.0f;
            }

            return heat;
        } finally {
            rwLock.readLock().unlock();
        }
    }

    /**
     * Remove stale cache entries
     */
    private void cleanup() {
        rwLock.writeLock().lock();
        try {
            long now = System.currentTimeMillis();
            lastUpdateMap.entrySet().removeIf(entry ->
                    now - entry.getValue() > CACHE_TTL_MS);

            // Remove stale entries from tablet cache map
            for (Map.Entry<Long, Map<TNetworkAddress, Float>> entry : tabletToBeCacheMap.entrySet()) {
                entry.getValue().entrySet().removeIf(beEntry -> {
                    CacheKey key = new CacheKey(entry.getKey(), beEntry.getKey());
                    return !lastUpdateMap.containsKey(key);
                });
            }

            // Remove empty tablet entries
            tabletToBeCacheMap.entrySet().removeIf(entry -> entry.getValue().isEmpty());

        } finally {
            rwLock.writeLock().unlock();
        }
    }

    /**
     * Key class for cache entry lookups
     */
    private static class CacheKey {
        private final long tabletId;
        private final TNetworkAddress beAddress;

        public CacheKey(long tabletId, TNetworkAddress beAddress) {
            this.tabletId = tabletId;
            this.beAddress = beAddress;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            CacheKey cacheKey = (CacheKey) o;
            return tabletId == cacheKey.tabletId && beAddress.equals(cacheKey.beAddress);
        }

        @Override
        public int hashCode() {
            return 31 * Long.hashCode(tabletId) + beAddress.hashCode();
        }
    }
} 