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

#pragma once

#include <atomic>
#include <condition_variable>
#include <mutex>
#include <queue>
#include <unordered_map>
#include <unordered_set>

#include "column/column_access_path.h"
#include "exec/pipeline/context_with_dependency.h"
#include "exec/pipeline/scan/balanced_chunk_buffer.h"
#include "gen_cpp/Types_types.h"
#include "runtime/data_stream_recvr.h"
#include "util/phmap/phmap_fwd_decl.h"

namespace starrocks {

class DelegateScanNode;
class RuntimeFilterProbeCollector;

namespace pipeline {

class DelegateScanContext;
using DelegateScanContextPtr = std::shared_ptr<DelegateScanContext>;
class DelegateScanContextFactory;
using DelegateScanContextFactoryPtr = std::shared_ptr<DelegateScanContextFactory>;

// DelegateScanContext: Manages delegation state and result aggregation for one pipeline driver
class DelegateScanContext final : public ContextWithDependency {
public:
    explicit DelegateScanContext(DelegateScanNode* scan_node, int32_t dop, bool shared_scan,
                                BalancedChunkBuffer& chunk_buffer, int32_t driver_sequence)
            : _scan_node(scan_node),
              _dop(dop),
              _driver_sequence(driver_sequence),
              _chunk_buffer(chunk_buffer),
              _shared_scan(shared_scan) {}
    ~DelegateScanContext() override = default;

    Status prepare(RuntimeState* state);
    void close(RuntimeState* state) override;

    void set_prepare_finished() { _is_prepare_finished.store(true, std::memory_order_release); }
    bool is_prepare_finished() const { return _is_prepare_finished.load(std::memory_order_acquire); }

    // Delegation state management
    Status parse_conjuncts(RuntimeState* state, const std::vector<ExprContext*>& runtime_in_filters,
                          RuntimeFilterProbeCollector* runtime_bloom_filters, int32_t driver_sequence);

    DelegateScanNode* scan_node() const { return _scan_node; }
    const std::vector<ExprContext*>& not_push_down_conjuncts() const { return _not_push_down_conjuncts; }
    BalancedChunkBuffer& get_chunk_buffer() { return _chunk_buffer; }

    // BE delegation state tracking
    void register_be_target(const TNetworkAddress& be_addr, const std::vector<int64_t>& tablet_ids);
    void update_be_status(const TNetworkAddress& be_addr, bool success, const std::string& error_msg = "");
    bool are_all_bes_finished() const;
    bool has_delegation_errors() const;
    std::string get_delegation_error_summary() const;

    // Result collection
    void add_result_chunk(ChunkPtr chunk, const TNetworkAddress& source_be);
    ChunkPtr get_next_result_chunk();
    bool has_more_results() const;
    void mark_results_finished();

    // Shared scan states (simplified for delegation)
    bool is_shared_scan() const { return _shared_scan; }
    void attach_shared_input(int32_t operator_seq, int32_t source_index);
    void detach_shared_input(int32_t operator_seq, int32_t source_index);
    bool has_active_input() const;

    // Column access information (delegated from scan node)
    const std::vector<ColumnAccessPathPtr>* column_access_paths() const;

    int32_t driver_sequence() const { return _driver_sequence; }

private:
    DelegateScanNode* _scan_node;
    int32_t _dop;
    int32_t _driver_sequence;

    // Delegation state
    enum class BEStatus { PENDING, IN_PROGRESS, SUCCESS, FAILED };
    struct BEDelegationInfo {
        BEStatus status = BEStatus::PENDING;
        std::vector<int64_t> tablet_ids;
        std::string error_msg;
        int64_t chunks_received = 0;
    };
    std::unordered_map<TNetworkAddress, BEDelegationInfo> _be_delegation_states;
    mutable std::mutex _delegation_state_mutex;

    // Filter conditions (simplified for delegation)
    std::vector<ExprContext*> _conjunct_ctxs;
    std::vector<ExprContext*> _not_push_down_conjuncts;

    // Result collection
    std::queue<ChunkPtr> _result_chunks;
    std::atomic<bool> _results_finished{false};
    mutable std::mutex _result_mutex;

    // For shared_scan mechanism
    using ActiveInputKey = std::pair<int32_t, int32_t>;
    using ActiveInputSet = phmap::parallel_flat_hash_set<
            ActiveInputKey, typename phmap::Hash<ActiveInputKey>, typename phmap::EqualTo<ActiveInputKey>,
            typename std::allocator<ActiveInputKey>, NUM_LOCK_SHARD_LOG, std::mutex, true>;
    BalancedChunkBuffer& _chunk_buffer;
    ActiveInputSet _active_inputs;
    bool _shared_scan;

    std::atomic<bool> _is_prepare_finished{false};
};

// DelegateScanContextFactory: Creates and manages DelegateScanContext instances
class DelegateScanContextFactory {
public:
    DelegateScanContextFactory(DelegateScanNode* scan_node, int32_t dop, bool shared_morsel_queue, bool shared_scan,
                              ChunkBufferLimiterPtr chunk_buffer_limiter);
    ~DelegateScanContextFactory() = default;

    DelegateScanContextPtr get_or_create(int32_t driver_sequence);
    void close(RuntimeState* state);

private:
    DelegateScanNode* _scan_node;
    int32_t _dop;
    bool _shared_morsel_queue;
    bool _shared_scan;
    
    // Shared buffer for result aggregation across all drivers
    BalancedChunkBuffer _chunk_buffer;
    
    // Contexts per driver (or shared context if _shared_scan is true)
    std::vector<DelegateScanContextPtr> _contexts;
    std::mutex _contexts_mutex;
};

} // namespace pipeline
} // namespace starrocks