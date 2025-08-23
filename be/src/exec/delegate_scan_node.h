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

#include <memory>
#include <map>
#include <vector>
#include <atomic>
#include <unordered_set>
#include <chrono>

#include "exec/scan_node.h"
#include "exec/pipeline/pipeline_fwd.h"
#include "gen_cpp/PlanNodes_types.h"
#include "gen_cpp/Types_types.h"
#include "gen_cpp/InternalService_types.h"
#include "gen_cpp/DataSinks_types.h"
#include "runtime/data_stream_recvr.h"
#include "util/brpc_stub_cache.h"

namespace starrocks {

class RuntimeState;
class Chunk;

// DelegateScanNode: RPC coordination node that delegates scan operations to BEs
// 
// ARCHITECTURAL NOTE:
// This node runs on CN and coordinates delegation to BEs. It is NOT a traditional scan node:
// - Traditional scan nodes: Read data directly from storage in pipeline operators
// - DelegateScanNode: Coordinates RPC calls to BEs, collects remote results
//
// SUPPORTED DELEGATION TYPES:
// - TABLET_LEVEL: OlapScanNode delegation (tablet-based)
// - FILE_LEVEL: DeltaLakeScanNode delegation (file-based, complete functionality transfer)
//
// EXECUTION MODEL:
// 1. prepare(): Sets up BE mappings and DataStreamRecvr for result collection
// 2. open(): Sends scan node fragments (OLAP/DeltaLake) to BEs via exec_plan_fragment RPC
// 3. get_next(): Collects results from BEs via DataStreamRecvr
// 4. decompose_to_pipeline(): Returns placeholder operator to satisfy framework
//
// The pipeline framework forces us to implement decompose_to_pipeline(), but
// DelegateScanNode is fundamentally a coordination node, not a pipeline operator.
// We return a placeholder EmptySetOperator to satisfy the framework requirements.
class DelegateScanNode final : public ScanNode {
public:
    DelegateScanNode(ObjectPool* pool, const TPlanNode& tnode, const DescriptorTbl& descs);
    ~DelegateScanNode() override = default;

    Status init(const TPlanNode& tnode, RuntimeState* state) override;
    Status prepare(RuntimeState* state) override;
    Status open(RuntimeState* state) override;
    Status get_next(RuntimeState* state, ChunkPtr* chunk, bool* eos) override;
    void close(RuntimeState* state) override;

    Status set_scan_ranges(const std::vector<TScanRangeParams>& scan_ranges) override;

    // Pipeline support
    pipeline::OpFactories decompose_to_pipeline(pipeline::PipelineBuilderContext* context) override;

    void debug_string(int indentation_level, std::stringstream* out) const override {
        *out << "DelegateScanNode(delegation_enabled=" << _delegation_enabled << ")";
    }
    
    // Getters for pipeline implementation
    const std::map<int64_t, TNetworkAddress>& get_tablet_to_be_map() const { return _tablet_to_be_map; }
    const std::map<int64_t, TNetworkAddress>& get_tablet_to_be_brpc_map() const { return _tablet_to_be_brpc_map; }
    const std::map<TNetworkAddress, std::vector<int64_t>>& get_be_brpc_to_tablets() const { return _be_brpc_to_tablets; }
    const TExecPlanFragmentParams& get_wrapped_fragment_params() const { return _wrapped_fragment_params; }
    std::shared_ptr<DataStreamRecvr> get_stream_recvr() const { return _stream_recvr; }
    
    // Fragment parameter management (for FE integration)
    void set_fragment_params(const TExecPlanFragmentParams& params) { _wrapped_fragment_params = params; }
    bool has_valid_fragment_params() const { return _wrapped_fragment_params.__isset.fragment; }
    
    // Pipeline-specific methods
    int estimated_max_concurrent_chunks() const;

private:
    // Delegation configuration from thrift node
    bool _delegation_enabled = false;
    bool _is_shared_storage = false;
    TBeAssignStrategy::type _assignment_strategy = TBeAssignStrategy::AUTO;
    
    // Enhanced delegation support
    TDelegationGranularity::type _delegation_granularity = TDelegationGranularity::TABLET_LEVEL;
    bool _is_delta_lake_delegation = false;
    
    // Legacy tablet-specific mappings (for TABLET_LEVEL delegation and backward compatibility)
    std::map<int64_t, TNetworkAddress> _tablet_to_be_map;
    std::map<int64_t, TNetworkAddress> _tablet_to_be_brpc_map;
    std::map<TNetworkAddress, std::vector<int64_t>> _be_to_tablets;
    std::map<TNetworkAddress, std::vector<int64_t>> _be_brpc_to_tablets;
    
    // Generic data unit mappings (for both TABLET_LEVEL and FILE_LEVEL delegation)
    std::map<std::string, TNetworkAddress> _data_unit_to_be_map;      // tablet_id or file_path -> BE
    std::map<std::string, TNetworkAddress> _data_unit_to_be_brpc_map; // BRPC addresses
    std::map<TNetworkAddress, std::vector<std::string>> _be_to_data_units;
    std::map<TNetworkAddress, std::vector<std::string>> _be_brpc_to_data_units;
    
    // DeltaLake-specific delegation context
    TDeltaLakeTableContext _delta_lake_context;
    
    // FE-assigned backend_id mapping: hostname -> backend_id
    std::map<std::string, int64_t> _be_hostname_to_backend_id;
    
    // RPC client infrastructure
    BrpcStubCache* _stub_cache = nullptr;
    
    // Result collection infrastructure (similar to ExchangeNode)
    std::shared_ptr<DataStreamRecvr> _stream_recvr = nullptr;
    int _num_be_senders = 0;  // Number of BEs we're delegating to
    
    // Temporary chunk for receiving from DataStreamRecvr
    std::unique_ptr<Chunk> _input_chunk;
    
    // Legacy chunk buffering (will be replaced by DataStreamRecvr)
    std::vector<ChunkPtr> _buffered_chunks;
    std::atomic<bool> _scanning_finished{false};
    std::atomic<size_t> _current_chunk_index{0};
    
    // Scan ranges assigned to this node
    std::vector<TScanRangeParams> _scan_ranges;
    
    // Original wrapped scan node configuration
    TDelegateScanNode _delegate_scan_node;
    
    // Unwrapped complete fragment parameters for delegation to BEs
    TExecPlanFragmentParams _wrapped_fragment_params;
    
    // Runtime metrics for profiling (marked as TEMP for easy removal)
    RuntimeProfile::Counter* _delegation_timer = nullptr;
    RuntimeProfile::Counter* _be_mapping_timer = nullptr;
    RuntimeProfile::Counter* _result_setup_timer = nullptr;
    RuntimeProfile::Counter* _fragment_preparation_timer = nullptr;
    RuntimeProfile::Counter* _rpc_total_timer = nullptr;
    RuntimeProfile::Counter* _first_chunk_timer = nullptr;
    RuntimeProfile::Counter* _num_delegated_bes = nullptr;
    RuntimeProfile::Counter* _num_delegated_tablets = nullptr;
    RuntimeProfile::Counter* _total_chunks_received = nullptr;
    RuntimeProfile::Counter* _total_bytes_received = nullptr;
    
    // Internal tracking for metrics
    std::atomic<int64_t> _chunks_received_count{0};
    std::atomic<int64_t> _bytes_received_total{0};
    std::chrono::time_point<std::chrono::high_resolution_clock> _first_chunk_start_time;
    
    // Helper methods
    Status _parse_delegate_scan_node(const TPlanNode& tnode);
    Status _prepare_be_mapping();
    Status _execute_delegate_scan(RuntimeState* state);
    
    // Legacy tablet-level delegation methods
    Status _send_scan_request_to_be(const TNetworkAddress& be_addr, 
                                   const std::vector<int64_t>& tablet_ids, 
                                   RuntimeState* state);
    Status _filter_scan_ranges_for_be(TExecPlanFragmentParams& fragment_params,
                                     const std::vector<int64_t>& tablet_ids);
    
    // Generic delegation methods (support both tablet and file-level)
    Status _send_scan_request_to_be_generic(const TNetworkAddress& be_addr,
                                           const std::vector<std::string>& data_units,
                                           RuntimeState* state);
    Status _filter_scan_ranges_for_be_generic(TExecPlanFragmentParams& fragment_params,
                                             const std::vector<std::string>& data_units);
    
    // DeltaLake-specific delegation methods
    Status _initialize_delta_lake_delegation();
    Status _process_delta_lake_context();
    std::string _extract_data_unit_id(const TScanRangeParams& scan_range);
    
    Status _setup_result_receiver(RuntimeState* state);
    Status _configure_result_destination(TExecPlanFragmentParams& fragment_params, RuntimeState* state);
};

} // namespace starrocks