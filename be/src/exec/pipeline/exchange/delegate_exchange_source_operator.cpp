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

#include "exec/pipeline/exchange/delegate_exchange_source_operator.h"

#include <memory>
#include <unordered_set>
#include <chrono>
#include <iomanip>
#include <thread>
#include <random>
#include <atomic>

#include "column/chunk.h"
#include "common/config.h"
#include "glog/logging.h"
#include "runtime/data_stream_mgr.h"
#include "runtime/exec_env.h"
#include "runtime/fragment_mgr.h"
#include "runtime/runtime_state.h"
#include "service/backend_options.h"
#include "util/uid_util.h"
#include "util/thrift_util.h"
#include "util/fragment_rpc_client.h"

namespace starrocks::pipeline {

DelegateExchangeSourceOperator::DelegateExchangeSourceOperator(
        OperatorFactory* factory, int32_t id, int32_t plan_node_id, int32_t driver_sequence, 
        int32_t num_senders, const RowDescriptor& row_desc,
        const std::map<int64_t, TNetworkAddress>& tablet_to_be_map,
        const TExecPlanFragmentParams& wrapped_fragment_params,
        const std::map<std::string, int64_t>& be_hostname_to_backend_id)
        : SourceOperator(factory, id, "delegate_exchange_source", plan_node_id, false, driver_sequence),
          _plan_node_id(plan_node_id),
          _num_senders(num_senders),
          _row_desc(row_desc),
          _tablet_to_be_map(tablet_to_be_map),
          _wrapped_fragment_params(wrapped_fragment_params),
          _be_hostname_to_backend_id(be_hostname_to_backend_id) {
    
    // Group tablets by BE for efficient batch operations
    for (const auto& [tablet_id, be_addr] : _tablet_to_be_map) {
        _be_to_tablets[be_addr].push_back(tablet_id);
    }
    
    LOG(INFO) << "[DELEGATE_EXCHANGE_TEMP] Created operator - plan_node_id=" << _plan_node_id
              << " num_senders=" << _num_senders << " be_targets=" << _be_to_tablets.size()
              << " total_tablets=" << _tablet_to_be_map.size()
              << " driver_sequence=" << driver_sequence;
}

Status DelegateExchangeSourceOperator::prepare(RuntimeState* state) {
    RETURN_IF_ERROR(SourceOperator::prepare(state));
    
    // Initialize BRPC stub cache for proper BE communication (following DataStreamSender pattern)
    _brpc_stub_cache = state->exec_env()->brpc_stub_cache();
    if (_brpc_stub_cache == nullptr) {
        return Status::InternalError("BrpcStubCache not available in ExecEnv");
    }
    
    // Initialize DataStreamRecvr early, similar to ExchangeSourceOperator pattern
    RETURN_IF_ERROR(_prepare_delegation(state));
    
    LOG(WARNING) << "[DELEGATE_RECEIVER_PREPARE] CN DataStreamRecvr prepared:"
              << " query_id=" << print_id(state->query_id())
              << " fragment_instance_id=" << print_id(state->fragment_instance_id())
              << " plan_node_id=" << _plan_node_id
              << " num_senders=" << _num_senders
              << " driver_sequence=" << _driver_sequence
              << " thread_id=" << std::this_thread::get_id()
              << " stream_recvr=" << (_stream_recvr ? "Created" : "NULL")
              << " brpc_stub_cache=" << (_brpc_stub_cache ? "OK" : "NULL");
              
    return Status::OK();
}

bool DelegateExchangeSourceOperator::has_output() const {
    if (_stream_recvr == nullptr) {
        LOG(WARNING) << "[DELEGATE_RECEIVER_HAS_OUTPUT] stream_recvr is NULL";
        return false;
    }
    
    if (!_delegation_executed.load()) {
        LOG(WARNING) << "[DELEGATE_RECEIVER_HAS_OUTPUT] delegation not executed yet, returning true";
        return true;  // We need to execute delegation on first pull_chunk
    }
    
    // Check if stream receiver has data available
    bool has_data = _stream_recvr->has_output_for_pipeline(_driver_sequence);
    bool is_finished = _is_finished.load();
    
    LOG(WARNING) << "[DELEGATE_RECEIVER_HAS_OUTPUT] Check output:"
                 << " driver_sequence=" << _driver_sequence
                 << " has_data=" << has_data
                 << " is_finished=" << is_finished
                 << " stream_recvr_finished=" << (_stream_recvr ? _stream_recvr->is_finished() : true)
                 << " thread_id=" << std::this_thread::get_id();
    
    return has_data && !is_finished;
}

bool DelegateExchangeSourceOperator::is_finished() const {
    if (_is_finished.load()) {
        return true;
    }
    
    // If delegation hasn't been executed yet, we're not finished
    if (!_delegation_executed.load()) {
        return false;
    }
    
    // If stream receiver is available, check if it's finished
    if (_stream_recvr != nullptr) {
        return _stream_recvr->is_finished();
    }
    
    // If no stream receiver, we're finished
    return true;
}

Status DelegateExchangeSourceOperator::set_finished(RuntimeState* state) {
    _is_finished.store(true);
    return Status::OK();
}

StatusOr<ChunkPtr> DelegateExchangeSourceOperator::pull_chunk(RuntimeState* state) {
    // Execute delegation on first pull_chunk call
    if (!_delegation_executed.load()) {
        LOG(WARNING) << "[DELEGATE_RECEIVER_PULL] First pull_chunk - starting delegation:"
                  << " query_id=" << print_id(state->query_id())
                  << " fragment_instance_id=" << print_id(state->fragment_instance_id())
                  << " driver_sequence=" << _driver_sequence
                  << " thread_id=" << std::this_thread::get_id();
        
        auto delegation_start = std::chrono::high_resolution_clock::now();
        RETURN_IF_ERROR(_execute_delegation(state));
        auto delegation_end = std::chrono::high_resolution_clock::now();
        auto delegation_duration_us = std::chrono::duration_cast<std::chrono::microseconds>(delegation_end - delegation_start).count();
        
        _delegation_executed.store(true);
        LOG(WARNING) << "[DELEGATE_RECEIVER_PULL] Delegation completed:"
                     << " duration_us=" << delegation_duration_us
                     << " stream_recvr=" << (_stream_recvr ? "Ready" : "NULL")
                     << " thread_id=" << std::this_thread::get_id();
    }
    
    if (_stream_recvr == nullptr) {
        LOG(ERROR) << "[DELEGATE_RECEIVER_PULL] stream_recvr is NULL, finishing";
        _is_finished.store(true);
        return nullptr;
    }
    
    LOG(WARNING) << "[DELEGATE_RECEIVER_PULL] Attempting to get chunk:"
                 << " driver_sequence=" << _driver_sequence
                 << " has_output=" << _stream_recvr->has_output_for_pipeline(_driver_sequence)
                 << " recvr_finished=" << _stream_recvr->is_finished()
                 << " thread_id=" << std::this_thread::get_id();
    
    // Get chunk from DataStreamRecvr using pipeline-specific method (similar to ExchangeSourceOperator)
    auto chunk = std::make_unique<Chunk>();
    Status get_status = _stream_recvr->get_chunk_for_pipeline(&chunk, _driver_sequence);
    
    if (!get_status.ok()) {
        LOG(ERROR) << "[DELEGATE_RECEIVER_PULL] get_chunk_for_pipeline failed: " << get_status.to_string();
        return get_status;
    }
    
    if (chunk != nullptr && chunk->num_rows() > 0) {
        LOG(WARNING) << "[DELEGATE_RECEIVER_DATA] CN received chunk from BE:"
                     << " rows=" << chunk->num_rows() 
                     << " size=" << chunk->memory_usage() << " bytes"
                     << " driver_sequence=" << _driver_sequence
                     << " thread_id=" << std::this_thread::get_id();
        return std::move(chunk);
    } else {
        // No chunk received
        bool recvr_finished = _stream_recvr->is_finished();
        LOG(WARNING) << "[DELEGATE_RECEIVER_PULL] No chunk received:"
                     << " chunk=" << (chunk ? "empty" : "null")
                     << " recvr_finished=" << recvr_finished
                     << " driver_sequence=" << _driver_sequence
                     << " thread_id=" << std::this_thread::get_id();
        
        if (recvr_finished) {
            _is_finished.store(true);
            LOG(WARNING) << "[DELEGATE_RECEIVER_COMPLETE] CN marking as finished - all data received";
        }
        return nullptr;
    }
}

Status DelegateExchangeSourceOperator::_prepare_delegation(RuntimeState* state) {
    if (_be_to_tablets.empty()) {
        LOG(INFO) << "[DELEGATE_EXCHANGE] No BE targets for delegation";
        _is_finished.store(true);
        return Status::OK();
    }
    
    // Set up DataStreamRecvr to collect results from delegated BEs
    LOG(WARNING) << "[DELEGATE_RECEIVER_CREATE] Creating DataStreamRecvr with params:"
                 << " fragment_instance_id=" << print_id(state->fragment_instance_id())
                 << " dest_node_id=" << _plan_node_id
                 << " num_senders=" << _num_senders
                 << " buffer_size=" << config::exchg_node_buffer_size_bytes
                 << " is_merging=false"
                 << " is_pipeline=true"
                 << " degree_of_parallelism=1"
                 << " keep_order=false"
                 << " thread_id=" << std::this_thread::get_id();
    
    _stream_recvr = state->exec_env()->stream_mgr()->create_recvr(
        state,
        _row_desc,                                  // Row descriptor for results
        state->fragment_instance_id(),              // Fragment instance ID (CN)
        _plan_node_id,                             // Plan node ID
        _num_senders,                              // Number of sender BEs
        config::exchg_node_buffer_size_bytes,      // Buffer size
        false,                                      // Not merging
        nullptr,                                    // No sub-plan query statistics
        true,                                       // CRITICAL: Enable pipeline mode
        1,                                          // Single receiver (degree of parallelism)
        false                                       // Not a broadcast (keep_order)
    );
    
    if (_stream_recvr == nullptr) {
        LOG(ERROR) << "[DELEGATE_RECEIVER_CREATE] Failed to create DataStreamRecvr";
        return Status::InternalError("Failed to create DataStreamRecvr for BE delegation results");
    }
    
    // CRITICAL: Bind profile to initialize metrics (exactly like ExchangeSourceOperator)
    _stream_recvr->bind_profile(_driver_sequence, _unique_metrics);
    
    LOG(WARNING) << "[DELEGATE_RECEIVER_CREATE] DataStreamRecvr created successfully:"
                 << " expecting " << _num_senders << " senders"
                 << " fragment_instance_id=" << print_id(state->fragment_instance_id())
                 << " plan_node_id=" << _plan_node_id
                 << " driver_sequence=" << _driver_sequence
                 << " thread_id=" << std::this_thread::get_id();
              
    return Status::OK();
}

Status DelegateExchangeSourceOperator::_execute_delegation(RuntimeState* state) {
    auto start_time = std::chrono::high_resolution_clock::now();
    
    // Track CN delegation execution start
    
    LOG(INFO) << "[DELEGATE_EXCHANGE_TEMP] Executing delegation to " << _be_to_tablets.size() << " BEs";
    
    // Send fragment to each target BE and measure timing
    // CRITICAL FIX: Preserve original FE-assigned backend numbers from scan range locations
    size_t be_index = 0;
    static std::atomic<int> debug_call_counter{0};
    
    for (const auto& [be_addr, tablet_ids] : _be_to_tablets) {
        auto be_start = std::chrono::high_resolution_clock::now();
        
        // Extract backend_id from original scan range locations (FE-assigned)
        int backend_num = _extract_backend_id_for_be(be_addr, tablet_ids);
        
        // DEBUG: Log backend number assignment
        LOG(WARNING) << "[BACKEND_NUM_ASSIGNMENT_DEBUG] CN assigning backend_num: "
                     << "target_be=" << be_addr.hostname << ":" << be_addr.port
                     << " assigned_backend_num=" << backend_num
                     << " tablet_count=" << tablet_ids.size()
                     << " call_sequence=" << ++debug_call_counter
                     << " be_index=" << be_index
                     << " thread_id=" << std::this_thread::get_id()
                     << " timestamp=" << std::chrono::duration_cast<std::chrono::milliseconds>(
                            std::chrono::system_clock::now().time_since_epoch()).count();
        
        LOG(INFO) << "[DELEGATE_EXCHANGE_TEMP] Delegating to BE " << (++be_index) << "/" << _be_to_tablets.size()
                  << ": " << be_addr.hostname << ":" << be_addr.port
                  << " | PreservedBackendID=" << backend_num;
        
        RETURN_IF_ERROR(_send_fragment_to_be_brpc(be_addr, tablet_ids, backend_num, state));
        
        auto be_end = std::chrono::high_resolution_clock::now();
        auto be_duration_us = std::chrono::duration_cast<std::chrono::microseconds>(be_end - be_start).count();
        LOG(INFO) << "[DELEGATE_EXCHANGE_TEMP] BE " << be_index << " delegation completed in " << be_duration_us << "us";
    }
    
    auto end_time = std::chrono::high_resolution_clock::now();
    auto total_duration_us = std::chrono::duration_cast<std::chrono::microseconds>(end_time - start_time).count();
    LOG(INFO) << "[DELEGATE_EXCHANGE_TEMP] All delegations completed - total_time=" << total_duration_us << "us"
              << " avg_per_be=" << (total_duration_us / _be_to_tablets.size()) << "us";
    return Status::OK();
}

int DelegateExchangeSourceOperator::_extract_backend_id_for_be(const TNetworkAddress& be_addr, 
                                                               const std::vector<int64_t>& tablet_ids) {
    
    // CRITICAL: FE sends mapping with "hostname:port" as key, so we need to construct the full key
    // Try both hostname:port and just hostname for compatibility
    std::string full_key = be_addr.hostname + ":" + std::to_string(be_addr.port);
    
    // First try with full hostname:port key
    auto it = _be_hostname_to_backend_id.find(full_key);
    if (it != _be_hostname_to_backend_id.end()) {
        int backend_id = it->second;
        return backend_id;
    }
    
    // Fallback: try just hostname
    it = _be_hostname_to_backend_id.find(be_addr.hostname);
    if (it != _be_hostname_to_backend_id.end()) {
        int backend_id = it->second;
        return backend_id;
    }
    
    return 0;
}

Status DelegateExchangeSourceOperator::_send_fragment_to_be_brpc(const TNetworkAddress& brpc_addr,
                                                               const std::vector<int64_t>& tablet_ids,
                                                               int backend_num,
                                                               RuntimeState* state) {
    LOG(INFO) << "[DELEGATE_EXCHANGE_BRPC] >>>>>> Starting BRPC fragment delegation to BE " << brpc_addr.hostname 
              << ":" << brpc_addr.port << " for " << tablet_ids.size() << " tablets";
    
    // CRITICAL: Verify this is a BRPC address (port 8060) not Thrift address (port 9060)
    if (brpc_addr.port == 9060) {
        LOG(ERROR) << "[DELEGATE_EXCHANGE_BRPC] ERROR: Received Thrift port " << brpc_addr.port 
                   << " instead of BRPC port! BRPC communication will fail!";
        return Status::InternalError("Cannot use Thrift port for BRPC communication");
    }
    
    // Get BRPC stub using the exact pattern from DataStreamSender
    std::shared_ptr<PInternalService_RecoverableStub> brpc_stub = _brpc_stub_cache->get_stub(brpc_addr);
    if (UNLIKELY(brpc_stub == nullptr)) {
        auto msg = fmt::format("The brpc stub of {}:{} is null.", brpc_addr.hostname, brpc_addr.port);
        LOG(WARNING) << "[DELEGATE_EXCHANGE_BRPC] " << msg;
        return Status::InternalError(msg);
    }
    
    LOG(INFO) << "[DELEGATE_EXCHANGE_BRPC] Successfully obtained BRPC stub for " << brpc_addr.hostname << ":" << brpc_addr.port;
    
    // Create a copy of fragment params for this specific BE
    TExecPlanFragmentParams be_fragment_params = _wrapped_fragment_params;
    
    // CRITICAL FIX: Set pipeline_dop for the delegated fragment
    // Without this, the BE creates 0 pipeline drivers and no execution happens
    be_fragment_params.__isset.pipeline_dop = true;
    be_fragment_params.pipeline_dop = 1;  // Set appropriate DOP for BE execution
    LOG(WARNING) << "[DELEGATE] Setting pipeline_dop=" << be_fragment_params.pipeline_dop 
                 << " for delegation to BE " << brpc_addr.hostname << ":" << brpc_addr.port;
    
    // CRITICAL: Ensure scan ranges are properly copied for HDFS/DeltaLake scans
    if (_wrapped_fragment_params.__isset.params && 
        !_wrapped_fragment_params.params.per_node_scan_ranges.empty()) {
        be_fragment_params.__isset.params = true;
        // Copy the scan ranges map
        be_fragment_params.params.per_node_scan_ranges = _wrapped_fragment_params.params.per_node_scan_ranges;
        LOG(WARNING) << "[DELEGATE_SCAN_RANGES_COPY] Ensuring scan ranges are copied:"
                     << " total_nodes=" << _wrapped_fragment_params.params.per_node_scan_ranges.size()
                     << " scan_node_id=" << _plan_node_id;
        for (const auto& [node_id, ranges] : _wrapped_fragment_params.params.per_node_scan_ranges) {
            LOG(WARNING) << "[DELEGATE_SCAN_RANGES_COPY] Node " << node_id << " has " << ranges.size() << " scan ranges";
        }
    }
    
    // CRITICAL FIX: Generate unique fragment instance ID for each BE
    // This prevents "Fragment has been registered" errors when same fragment is sent to multiple BEs
    TUniqueId original_instance_id = be_fragment_params.params.fragment_instance_id;
    TUniqueId unique_instance_id;
    
    // Keep the high part to maintain query association
    unique_instance_id.hi = original_instance_id.hi;
    
    // Generate a truly unique low part using multiple factors
    // This ensures each driver generates a different ID even for the same BE
    static std::atomic<uint64_t> global_counter{0};
    uint64_t counter = global_counter.fetch_add(1);
    
    // Combine driver sequence, counter, and timestamp for uniqueness
    auto now = std::chrono::high_resolution_clock::now();
    auto timestamp = std::chrono::duration_cast<std::chrono::nanoseconds>(now.time_since_epoch()).count();
    
    // Mix the values to create unique lo
    unique_instance_id.lo = original_instance_id.lo + 
                           (static_cast<int64_t>(_driver_sequence) << 32) +
                           (static_cast<int64_t>(counter & 0xFFFF) << 16) +
                           (timestamp & 0xFFFF);
    
    be_fragment_params.params.__set_fragment_instance_id(unique_instance_id);
    
    // CRITICAL FIX: Set unique backend number for this BE
    be_fragment_params.__set_backend_num(backend_num);
    
    // CRITICAL FIX: Bypass descriptor table caching for BE delegation
    // Remote BEs don't have access to CN's descriptor table cache, so force them to create new ones
    if (be_fragment_params.__isset.desc_tbl) {
        be_fragment_params.desc_tbl.__set_is_cached(false);
        be_fragment_params.desc_tbl.__isset.is_cached = false;
    }
    
    LOG(WARNING) << "[FRAGMENT_ID_GENERATION_DEBUG] CN generating fragment ID: "
                 << "target_be=" << brpc_addr.hostname << ":" << brpc_addr.port
                 << " backend_num=" << backend_num
                 << " original_hi=" << original_instance_id.hi 
                 << " original_lo=" << original_instance_id.lo
                 << " unique_hi=" << unique_instance_id.hi
                 << " unique_lo=" << unique_instance_id.lo
                 << " thread_id=" << std::this_thread::get_id()
                 << " timestamp=" << std::chrono::duration_cast<std::chrono::milliseconds>(
                        std::chrono::system_clock::now().time_since_epoch()).count();
    
    // CRITICAL DEBUG: Verify we're using the correct fragment with predicates
    LOG(INFO) << "[DELEGATE_EXCHANGE_DEBUG] Using wrapped fragment params:";
    if (!be_fragment_params.fragment.plan.nodes.empty()) {
        const auto& first_node = be_fragment_params.fragment.plan.nodes[0];
        LOG(INFO) << "[DELEGATE_EXCHANGE_DEBUG] - Node type: " << first_node.node_type;
        if (first_node.__isset.conjuncts) {
            LOG(INFO) << "[DELEGATE_EXCHANGE_DEBUG] - Has " << first_node.conjuncts.size() << " conjuncts";
            for (size_t i = 0; i < first_node.conjuncts.size(); i++) {
                LOG(INFO) << "[DELEGATE_EXCHANGE_DEBUG] - Conjunct " << i << ": " << apache::thrift::ThriftDebugString(first_node.conjuncts[i]);
            }
        } else {
            LOG(WARNING) << "[DELEGATE_EXCHANGE_DEBUG] - WARNING: No conjuncts in fragment!";
        }
    } else {
        LOG(WARNING) << "[DELEGATE_EXCHANGE_DEBUG] - WARNING: Empty fragment plan!";
    }
    
    // Filter scan ranges to only include tablets owned by this BE
    RETURN_IF_ERROR(_filter_scan_ranges_for_be(be_fragment_params, tablet_ids));
    
    // Configure fragment to send results back to CN instead of original sink
    RETURN_IF_ERROR(_configure_result_destination(be_fragment_params, state));
    
    // Convert TExecPlanFragmentParams to protobuf for BRPC
    PExecPlanFragmentRequest brpc_request;
    // NOTE: We need to implement the conversion from Thrift to Protobuf
    // For now, let's use the existing FragmentRpcClient but with verified BRPC address
    // TODO: Implement direct protobuf conversion for better performance
    
    
    // TEMPORARY: Use FragmentRpcClient with verified BRPC address
    // This still has the conversion overhead but ensures we're using the correct port
    Status exec_st = FragmentRpcClient::exec_plan_fragment(brpc_addr, be_fragment_params, state);
    if (!exec_st.ok()) {
        LOG(ERROR) << "[DELEGATE_EXCHANGE_BRPC] BRPC delegation FAILED to " << brpc_addr.hostname << ":" << brpc_addr.port
                   << " error: " << exec_st.to_string();
        return Status::InternalError("Failed to execute fragment on BE " + brpc_addr.hostname + 
                                    ":" + std::to_string(brpc_addr.port) + ": " + exec_st.to_string());
    }
    
    LOG(INFO) << "[DELEGATE_EXCHANGE_BRPC] <<<<<< Successfully delegated fragment via BRPC to BE " << brpc_addr.hostname;
    return Status::OK();
}

Status DelegateExchangeSourceOperator::_filter_scan_ranges_for_be(
        TExecPlanFragmentParams& fragment_params, const std::vector<int64_t>& tablet_ids) {
    
    // Convert tablet_ids to a set for fast lookup
    std::unordered_set<int64_t> target_tablets(tablet_ids.begin(), tablet_ids.end());
    
    // Find the scan node ID from the plan
    if (fragment_params.fragment.plan.nodes.empty()) {
        return Status::InternalError("Fragment plan is empty");
    }
    
    // CRITICAL FIX: In a delegated fragment, we need to find the actual scan node
    // (HDFS_SCAN_NODE), not the DelegateScanNode which might be the first node
    TPlanNodeId scan_node_id = -1;
    
    // Log all nodes for debugging
    LOG(WARNING) << "[DELEGATE_FILTER_DEBUG] Fragment has " << fragment_params.fragment.plan.nodes.size() << " nodes:";
    for (const auto& node : fragment_params.fragment.plan.nodes) {
        LOG(WARNING) << "[DELEGATE_FILTER_DEBUG] Node ID=" << node.node_id
                     << " Type=" << node.node_type
                     << " TypeName=" << to_string(node.node_type);
        
        // Look for the actual scan node
        if (node.node_type == TPlanNodeType::HDFS_SCAN_NODE ||
            node.node_type == TPlanNodeType::OLAP_SCAN_NODE) {
            scan_node_id = node.node_id;
            LOG(WARNING) << "[DELEGATE_FILTER_DEBUG] Found scan node: " << scan_node_id;
        }
    }
    
    // If no scan node found, use the first node as fallback
    if (scan_node_id == -1) {
        scan_node_id = fragment_params.fragment.plan.nodes[0].node_id;
        LOG(WARNING) << "[DELEGATE_FILTER_DEBUG] No scan node found, using first node: " << scan_node_id;
    }
    
    // CRITICAL FIX: For delegation, scan ranges are keyed by the ORIGINAL scan node ID in FE,
    // not the wrapped fragment's scan node ID. We need to map them correctly.
    
    // First, copy ALL scan ranges from wrapped params to ensure they're available
    if (_wrapped_fragment_params.__isset.params && 
        !_wrapped_fragment_params.params.per_node_scan_ranges.empty()) {
        
        LOG(WARNING) << "[DELEGATE_SCAN_RANGE] Copying scan ranges from wrapped fragment params:";
        
        // Copy all scan ranges from wrapped params
        for (const auto& [original_node_id, ranges] : _wrapped_fragment_params.params.per_node_scan_ranges) {
            fragment_params.params.per_node_scan_ranges[original_node_id] = ranges;
            LOG(WARNING) << "[DELEGATE_SCAN_RANGE] Copied " << ranges.size() 
                         << " scan ranges for original node " << original_node_id;
        }
    }
    
    // Now check if we have scan ranges for the actual scan node
    auto scan_ranges_it = fragment_params.params.per_node_scan_ranges.find(scan_node_id);
    if (scan_ranges_it == fragment_params.params.per_node_scan_ranges.end()) {
        LOG(WARNING) << "[DELEGATE_SCAN_RANGE] No scan ranges found for scan node " << scan_node_id
                     << " after copying from wrapped params";
        
        // Log all available scan ranges for debugging
        LOG(WARNING) << "[DELEGATE_SCAN_RANGE] Available scan ranges in fragment params:";
        for (const auto& [node_id, ranges] : fragment_params.params.per_node_scan_ranges) {
            LOG(WARNING) << "[DELEGATE_SCAN_RANGE] Node " << node_id << " has " << ranges.size() << " scan ranges";
        }
        
        return Status::OK();
    }
    
    // Keep only scan ranges for tablets owned by this BE
    std::vector<TScanRangeParams> filtered_ranges;
    for (const auto& scan_range_param : scan_ranges_it->second) {
        if (scan_range_param.scan_range.__isset.internal_scan_range) {
            int64_t tablet_id = scan_range_param.scan_range.internal_scan_range.tablet_id;
            if (target_tablets.find(tablet_id) != target_tablets.end()) {
                filtered_ranges.push_back(scan_range_param);
            }
        } else if (scan_range_param.scan_range.__isset.hdfs_scan_range) {
            // For HDFS/DeltaLake scans, include scan ranges based on file path
            const auto& hdfs = scan_range_param.scan_range.hdfs_scan_range;
            std::string file_path = hdfs.__isset.full_path ? hdfs.full_path : hdfs.relative_path;
            
            // Extract just the filename from the path
            size_t last_slash = file_path.find_last_of('/');
            std::string filename = (last_slash != std::string::npos) ? 
                                   file_path.substr(last_slash + 1) : file_path;
            
            // Check if this file is in our target tablets (which contains file paths for DeltaLake)
            bool found = false;
            for (int64_t tablet_id : target_tablets) {
                std::string tablet_str = std::to_string(tablet_id);
                if (tablet_str.find(filename) != std::string::npos || 
                    filename.find(tablet_str) != std::string::npos) {
                    found = true;
                    break;
                }
            }
            
            if (found || target_tablets.empty()) {
                // Include all HDFS scan ranges if no specific tablets specified
                filtered_ranges.push_back(scan_range_param);
            }
        }
    }
    
    // Update the fragment params with filtered ranges
    scan_ranges_it->second = filtered_ranges;
    
    // For DeltaLake: if no scan ranges but we have wrapped params, generate scan ranges
    if (filtered_ranges.empty() && _wrapped_fragment_params.__isset.params && 
        !_wrapped_fragment_params.params.per_node_scan_ranges.empty()) {
        auto wrapped_ranges_it = _wrapped_fragment_params.params.per_node_scan_ranges.find(scan_node_id);
        if (wrapped_ranges_it != _wrapped_fragment_params.params.per_node_scan_ranges.end()) {
            // Use all scan ranges from wrapped params for this BE
            filtered_ranges = wrapped_ranges_it->second;
            scan_ranges_it->second = filtered_ranges;  // Update the fragment params
            LOG(WARNING) << "[DELEGATE_EXCHANGE_DELTALAKE] Using scan ranges from wrapped params:"
                         << " count=" << filtered_ranges.size()
                         << " scan_node_id=" << scan_node_id;
        }
    }
    
    LOG(INFO) << "[DELEGATE_EXCHANGE_TEMP] Filtered scan ranges - original: " 
              << fragment_params.params.per_node_scan_ranges[scan_node_id].size()
              << " filtered: " << filtered_ranges.size()
              << " for " << tablet_ids.size() << " target tablets"
              << " scan_node_id=" << scan_node_id;
    
    return Status::OK();
}

Status DelegateExchangeSourceOperator::_configure_result_destination(
        TExecPlanFragmentParams& fragment_params, RuntimeState* state) {
    
    // Get CN address (this node's address)
    TNetworkAddress cn_address;
    cn_address.hostname = BackendOptions::get_localhost();
    cn_address.port = config::brpc_port;  // CRITICAL: Use BRPC port (8060/8061) NOT Thrift port (9060/9061)
    
    // Create a DataStreamSink to send results back to CN
    TDataStreamSink stream_sink;
    stream_sink.dest_node_id = _plan_node_id;  // This DelegateScanNode's ID on CN
    
    // Configure partitioning (no partitioning needed for delegation)
    TDataPartition partition;
    partition.type = TPartitionType::UNPARTITIONED;
    stream_sink.output_partition = partition;
    
    // Replace the original sink with our DataStreamSink
    fragment_params.fragment.output_sink.type = TDataSinkType::DATA_STREAM_SINK;
    fragment_params.fragment.output_sink.stream_sink = stream_sink;
    fragment_params.fragment.output_sink.__isset.stream_sink = true;
    fragment_params.fragment.__isset.output_sink = true;
    
    // Configure the destination in the fragment execution params
    if (!fragment_params.__isset.params) {
        fragment_params.__set_params(TPlanFragmentExecParams());
    }
    
    // Add the CN as the destination for results
    TPlanFragmentDestination destination;
    destination.fragment_instance_id = state->fragment_instance_id();
    destination.brpc_server = cn_address;  // Use brpc_server field
    destination.__isset.brpc_server = true;  // CRITICAL: Mark brpc_server as set
    
    fragment_params.params.__isset.destinations = true;
    fragment_params.params.destinations.clear();
    fragment_params.params.destinations.push_back(destination);
    
    LOG(WARNING) << "[DELEGATE_SENDER_CONFIG] Configured BE to send results to CN:"
              << " cn_address=" << cn_address.hostname << ":" << cn_address.port
              << " dest_node_id=" << _plan_node_id
              << " CN_fragment_instance_id=" << print_id(state->fragment_instance_id())
              << " BE_fragment_instance_id=" << print_id(fragment_params.params.fragment_instance_id)
              << " destinations_count=" << fragment_params.params.destinations.size()
              << " destination.__isset.brpc_server=" << destination.__isset.brpc_server
              << " fragment.__isset.output_sink=" << fragment_params.fragment.__isset.output_sink
              << " output_sink.type=" << (fragment_params.fragment.__isset.output_sink ? 
                    std::to_string(fragment_params.fragment.output_sink.type) : "NOT_SET")
              << " thread_id=" << std::this_thread::get_id();
    
    return Status::OK();
}

// Factory implementation
DelegateExchangeSourceOperatorFactory::DelegateExchangeSourceOperatorFactory(
        int32_t id, int32_t plan_node_id, int32_t num_senders, const RowDescriptor& row_desc,
        const std::map<int64_t, TNetworkAddress>& tablet_to_be_map,
        const TExecPlanFragmentParams& wrapped_fragment_params,
        const std::map<std::string, int64_t>& be_hostname_to_backend_id)
        : SourceOperatorFactory(id, "delegate_exchange_source", plan_node_id),
          _plan_node_id(plan_node_id),
          _num_senders(num_senders),
          _row_desc(row_desc),
          _tablet_to_be_map(tablet_to_be_map),
          _wrapped_fragment_params(wrapped_fragment_params),
          _be_hostname_to_backend_id(be_hostname_to_backend_id) {
    LOG(WARNING) << "[DELEGATE_FACTORY_CREATE] DelegateExchangeSourceOperatorFactory created:"
                 << " operator_id=" << id
                 << " plan_node_id=" << plan_node_id
                 << " num_senders=" << num_senders
                 << " tablet_count=" << tablet_to_be_map.size()
                 << " be_mapping_count=" << be_hostname_to_backend_id.size();
}

OperatorPtr DelegateExchangeSourceOperatorFactory::create(int32_t degree_of_parallelism, 
                                                          int32_t driver_sequence) {
    LOG(WARNING) << "[DELEGATE_OPERATOR_CREATE] Creating DelegateExchangeSourceOperator:"
                 << " operator_id=" << _id
                 << " plan_node_id=" << _plan_node_id
                 << " driver_sequence=" << driver_sequence
                 << " degree_of_parallelism=" << degree_of_parallelism
                 << " thread_id=" << std::this_thread::get_id();
    
    return std::make_shared<DelegateExchangeSourceOperator>(
        this, _id, _plan_node_id, driver_sequence, _num_senders,
        _row_desc, _tablet_to_be_map, _wrapped_fragment_params, _be_hostname_to_backend_id);
}

} // namespace starrocks::pipeline
