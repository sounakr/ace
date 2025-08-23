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

#include "exec/delegate_scan_node.h"

#include <memory>
#include <sstream>
#include <chrono>
#include <iomanip>
#include <thread>

#include "column/chunk.h"
#include "common/config.h"
#include "exec/exec_node.h"
#include "exec/pipeline/scan/delegate_scan_operator.h"
#include "exec/pipeline/scan/delegate_scan_context.h"
#include "exec/pipeline/scan/scan_operator.h"
#include "exec/pipeline/scan/chunk_buffer_limiter.h"
#include "exec/pipeline/pipeline_builder.h"
#include "exec/pipeline/exchange/delegate_exchange_source_operator.h"
#include "exec/pipeline/empty_set_operator.h"
#include "glog/logging.h"
#include "runtime/runtime_state.h"
#include "runtime/exec_env.h"
#include "runtime/fragment_mgr.h"
#include "runtime/data_stream_mgr.h"
#include "runtime/data_stream_recvr.h"
#include "service/backend_options.h"
#include "util/uid_util.h"
#include "util/thrift_util.h"
#include "util/brpc_stub_cache.h"
#include "util/fragment_rpc_client.h"
#include "gen_cpp/internal_service.pb.h"
#include "types/logical_type.h"
#include "common/config.h"
#include <thrift/transport/TBufferTransports.h>
#include <thrift/protocol/TBinaryProtocol.h>
#include <brpc/controller.h>
#include <butil/endpoint.h>

namespace starrocks {

DelegateScanNode::DelegateScanNode(ObjectPool* pool, const TPlanNode& tnode, const DescriptorTbl& descs)
        : ScanNode(pool, tnode, descs) {
}

Status DelegateScanNode::init(const TPlanNode& tnode, RuntimeState* state) {
    
    RETURN_IF_ERROR(ScanNode::init(tnode, state));
    
    // Parse delegate scan node configuration
    auto status = _parse_delegate_scan_node(tnode);
    if (!status.ok()) {
        return status;
    }

              
    return Status::OK();
}

Status DelegateScanNode::prepare(RuntimeState* state) {
    
    RETURN_IF_ERROR(ScanNode::prepare(state));
    
    // Initialize runtime profile counters for delegation metrics (TEMP)
    _delegation_timer = ADD_TIMER(_runtime_profile, "DelegationTime");
    _be_mapping_timer = ADD_TIMER(_runtime_profile, "BeMappingTime");
    _result_setup_timer = ADD_TIMER(_runtime_profile, "ResultSetupTime");
    _fragment_preparation_timer = ADD_TIMER(_runtime_profile, "FragmentPreparationTime");
    _rpc_total_timer = ADD_TIMER(_runtime_profile, "RpcTotalTime");
    _first_chunk_timer = ADD_TIMER(_runtime_profile, "FirstChunkTime");
    _num_delegated_bes = ADD_COUNTER(_runtime_profile, "NumDelegatedBEs", TUnit::UNIT);
    _num_delegated_tablets = ADD_COUNTER(_runtime_profile, "NumDelegatedTablets", TUnit::UNIT);
    _total_chunks_received = ADD_COUNTER(_runtime_profile, "TotalChunksReceived", TUnit::UNIT);
    _total_bytes_received = ADD_COUNTER(_runtime_profile, "TotalBytesReceived", TUnit::BYTES);

    
    // Get BrpcStubCache from ExecEnv
    _stub_cache = state->exec_env()->brpc_stub_cache();
    if (_stub_cache == nullptr) {
        return Status::InternalError("BrpcStubCache not available in ExecEnv");
    }
    
    // Prepare BE mapping from tablet_to_be_map
    auto status = _prepare_be_mapping();
    if (!status.ok()) {
        return status;
    }
    
    // Set up result collection infrastructure
    status = _setup_result_receiver(state);
    if (!status.ok()) {
        return status;
    }


    
    if (_be_to_tablets.empty()) {
    }
    
    return Status::OK();
}

Status DelegateScanNode::open(RuntimeState* state) {
    SCOPED_TIMER(_runtime_profile->total_time_counter());

    
    auto status = ExecNode::open(state);
    if (!status.ok()) {
        return status;
    }
    
    // Track BE processing start (only for actual DelegateScanNode execution)
    
    if (!_delegation_enabled) {
        _scanning_finished = true;
        return Status::OK();
    }
    
    // Execute delegation and track completion
    status = _execute_delegate_scan(state);
    if (!status.ok()) {
        return status;
    }

    
    return Status::OK();
}

Status DelegateScanNode::get_next(RuntimeState* state, ChunkPtr* chunk, bool* eos) {
    
    SCOPED_TIMER(_runtime_profile->total_time_counter());

    
    if (!_delegation_enabled) {
        *chunk = nullptr;
        *eos = true;
        return Status::OK();
    }
    
    // RESULT COLLECTION LOGIC:
    // This is where we collect results from BEs. The DataStreamRecvr receives
    // chunks sent by BEs executing OlapScanNode fragments. This is similar to
    // how ExchangeNode works, but for delegation instead of shuffling.
    // Note: The pipeline EmptySetOperator does NOT produce data - all data
    // comes from this DataStreamRecvr mechanism.
    if (_stream_recvr != nullptr) {
        RETURN_IF_ERROR(_stream_recvr->get_chunk(&_input_chunk));
        
        // Check if we have data or reached end-of-stream
        if (_input_chunk != nullptr) {
            _num_rows_returned += _input_chunk->num_rows();
            *chunk = std::move(_input_chunk);
            *eos = false;
            
            // Update metrics for chunk reception
            int64_t chunk_size = (*chunk)->memory_usage();
            _chunks_received_count.fetch_add(1);
            _bytes_received_total.fetch_add(chunk_size);
            COUNTER_SET(_total_chunks_received, static_cast<int64_t>(_chunks_received_count.load()));
            COUNTER_SET(_total_bytes_received, static_cast<int64_t>(_bytes_received_total.load()));
            
            // Record first chunk timing if this is the first chunk
            if (_chunks_received_count.load() == 1) {
                auto first_chunk_end = std::chrono::high_resolution_clock::now();
                auto first_chunk_duration_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                    first_chunk_end - _first_chunk_start_time).count();
                COUNTER_SET(_first_chunk_timer, static_cast<int64_t>(first_chunk_duration_ns));
            }
            
            if (_is_delta_lake_delegation) {
            } else {
            }
        } else {
            // No chunk means end of stream
            *chunk = nullptr;
            *eos = true;
            if (_is_delta_lake_delegation) {
            } else {
            }
        }
        
        return Status::OK();
    }
    
    // Fallback to legacy buffered chunks for non-delegation case
    if (_scanning_finished && _current_chunk_index >= _buffered_chunks.size()) {
        *chunk = nullptr;
        *eos = true;
        return Status::OK();
    }
    
    if (_current_chunk_index < _buffered_chunks.size()) {
        *chunk = _buffered_chunks[_current_chunk_index++];
        *eos = false;
        
        if (chunk && *chunk) {
            _num_rows_returned += (*chunk)->num_rows();
        }
    } else {
        *chunk = nullptr;
        *eos = !_scanning_finished;
    }
    
    return Status::OK();
}

void DelegateScanNode::close(RuntimeState* state) {
    if (is_closed()) {
        return;
    }
    
    // Close the DataStreamRecvr if it was created
    if (_stream_recvr != nullptr) {
        _stream_recvr->close();
        _stream_recvr = nullptr;
    }
    
    // Clear buffered chunks
    _buffered_chunks.clear();

    ScanNode::close(state);
}

Status DelegateScanNode::set_scan_ranges(const std::vector<TScanRangeParams>& scan_ranges) {
    _scan_ranges = scan_ranges;
    LOG(INFO) << "[DELEGATE_SCAN] Set scan ranges - count=" << scan_ranges.size();
    return Status::OK();
}

Status DelegateScanNode::_parse_delegate_scan_node(const TPlanNode& tnode) {
    if (!tnode.__isset.delegate_scan_node) {
        return Status::InternalError("delegate_scan_node not set in TPlanNode");
    }
    
    _delegate_scan_node = tnode.delegate_scan_node;
    
    // Extract delegation configuration from TDelegateScanNode
    _tablet_to_be_map = _delegate_scan_node.tablet_to_be_map;
    
    // Initially check tablet-based delegation
    _delegation_enabled = !_tablet_to_be_map.empty();
    
    // CRITICAL: Extract BRPC mapping for proper delegation communication
    if (_delegate_scan_node.__isset.tablet_to_be_brpc_map && !_delegate_scan_node.tablet_to_be_brpc_map.empty()) {
        _tablet_to_be_brpc_map = _delegate_scan_node.tablet_to_be_brpc_map;
        
        // Log a few sample BRPC mappings for verification
    } else {
    }
    
    // is_shared_storage is required field according to thrift definition
    _is_shared_storage = _delegate_scan_node.is_shared_storage;
    
    if (_delegate_scan_node.__isset.assignment_strategy) {
        _assignment_strategy = _delegate_scan_node.assignment_strategy;
    }
    
    // Enhanced delegation support
    if (_delegate_scan_node.__isset.delegation_granularity) {
        _delegation_granularity = _delegate_scan_node.delegation_granularity;
    }
    
    if (_delegate_scan_node.__isset.is_delta_lake_delegation) {
        _is_delta_lake_delegation = _delegate_scan_node.is_delta_lake_delegation;
    }
    
    // Handle generic data unit mappings (for both tablet and file-level delegation)
    
    if (_delegate_scan_node.__isset.data_unit_to_be_map) {
        _data_unit_to_be_map = _delegate_scan_node.data_unit_to_be_map;

        
        // CRITICAL FIX: Enable delegation for DeltaLake if data unit mappings exist
        if (!_data_unit_to_be_map.empty()) {
            _delegation_enabled = true;
        }
    } else {
    }

                 
    if (_delegate_scan_node.__isset.data_unit_to_be_brpc_map) {
        _data_unit_to_be_brpc_map = _delegate_scan_node.data_unit_to_be_brpc_map;

    } else {
    }
    
    // Handle DeltaLake-specific context
                 
    if (_delegate_scan_node.__isset.delta_lake_context) {
        _delta_lake_context = _delegate_scan_node.delta_lake_context;
                  
        // Initialize DeltaLake delegation processing
        RETURN_IF_ERROR(_initialize_delta_lake_delegation());
    } else {
    }
    
    // Process DeltaLake-specific fields
    if (_delegate_scan_node.__isset.be_delegation_enabled) {
        if (_delegate_scan_node.be_delegation_enabled) {
            _delegation_enabled = true;
        }
    }
    
    if (_delegate_scan_node.__isset.tuple_id) {
    }
    
    if (_delegate_scan_node.__isset.table_name) {
    }
    
    if (_delegate_scan_node.__isset.cloud_configuration) {
    }
    
    if (_delegate_scan_node.__isset.min_max_conjuncts) {
    }
    
    if (_delegate_scan_node.__isset.partition_conjuncts) {
    }
    
    if (_delegate_scan_node.__isset.datacache_options) {
    }
    
    // CRITICAL: Extract FE-assigned backend_id mapping
                 
    if (_delegate_scan_node.__isset.be_hostname_to_backend_id) {
        _be_hostname_to_backend_id = _delegate_scan_node.be_hostname_to_backend_id;

    } else {
    }
    
    // Handle fragment parameters
    if (_delegate_scan_node.__isset.serialized_fragment_params && 
        !_delegate_scan_node.serialized_fragment_params.empty()) {
        // Deserialize fragment parameters provided by FE
        try {
            auto transport = std::make_shared<apache::thrift::transport::TMemoryBuffer>(
                reinterpret_cast<uint8_t*>(const_cast<char*>(_delegate_scan_node.serialized_fragment_params.c_str())),
                _delegate_scan_node.serialized_fragment_params.size());
            apache::thrift::protocol::TBinaryProtocol protocol(transport);
            _wrapped_fragment_params.read(&protocol);

            
            // CRITICAL DEBUG: Verify the deserialized OlapScanNode has predicates
            if (!_wrapped_fragment_params.fragment.plan.nodes.empty()) {
                const auto& first_node = _wrapped_fragment_params.fragment.plan.nodes[0];
                if (first_node.__isset.conjuncts) {
                    for (size_t i = 0; i < first_node.conjuncts.size(); i++) {
                    }
                } else {
                }
            }
        } catch (const std::exception& e) {
            _wrapped_fragment_params = TExecPlanFragmentParams();
        }
    } else {
        // Create placeholder for development/testing
        
        _wrapped_fragment_params = TExecPlanFragmentParams();
    }
    
    // Final summary log with detailed DeltaLake info
    
    return Status::OK();
}

Status DelegateScanNode::_prepare_be_mapping() {
    // Check if already prepared to avoid double population
    if (!_be_to_tablets.empty() || !_be_to_data_units.empty()) {
        return Status::OK();
    }

    
    // Only use timer if it's been initialized (happens in prepare())
    if (_be_mapping_timer != nullptr) {
        SCOPED_TIMER(_be_mapping_timer);
    }
    
    auto start_time = std::chrono::high_resolution_clock::now();
    
    // Handle DeltaLake file-level delegation
    if (_is_delta_lake_delegation && !_data_unit_to_be_map.empty()) {
        
        // Group files by BE for efficient batch RPC calls
        for (const auto& [data_unit, be_addr] : _data_unit_to_be_map) {
            _be_to_data_units[be_addr].push_back(data_unit);
        }
        
        // CRITICAL: Also create BRPC BE mapping for proper delegation communication
        if (!_data_unit_to_be_brpc_map.empty()) {
            for (const auto& [data_unit, brpc_addr] : _data_unit_to_be_brpc_map) {
                _be_brpc_to_data_units[brpc_addr].push_back(data_unit);
            }

        } else {
        }
    } else {
        // Traditional tablet-level delegation
        // Group tablets by BE for efficient batch RPC calls
        for (const auto& [tablet_id, be_addr] : _tablet_to_be_map) {
            _be_to_tablets[be_addr].push_back(tablet_id);
        }
        
        // CRITICAL: Also create BRPC BE mapping for proper delegation communication
        if (!_tablet_to_be_brpc_map.empty()) {
            for (const auto& [tablet_id, brpc_addr] : _tablet_to_be_brpc_map) {
                _be_brpc_to_tablets[brpc_addr].push_back(tablet_id);
            }

        } else {
        }
    }
    
    auto end_time = std::chrono::high_resolution_clock::now();

    
    // Log load distribution across BEs (only if we have BEs)
    if (!_be_to_tablets.empty()) {
        size_t min_tablets = SIZE_MAX, max_tablets = 0, total_tablets = 0;
        for (const auto& [be_addr, tablet_ids] : _be_to_tablets) {
            size_t tablet_count = tablet_ids.size();
            min_tablets = std::min(min_tablets, tablet_count);
            max_tablets = std::max(max_tablets, tablet_count);
            total_tablets += tablet_count;

        }

    } else {
    }
    
    // Update counters for profiling (only if they're initialized)
    if (_num_delegated_bes != nullptr) {
        COUNTER_SET(_num_delegated_bes, static_cast<int64_t>(_be_to_tablets.size()));
    }
    if (_num_delegated_tablets != nullptr) {
        COUNTER_SET(_num_delegated_tablets, static_cast<int64_t>(_tablet_to_be_map.size()));
    }
              
    return Status::OK();
}

Status DelegateScanNode::_execute_delegate_scan(RuntimeState* state) {
    SCOPED_TIMER(_delegation_timer);
    
    // Handle DeltaLake delegation separately
    if (_is_delta_lake_delegation) {
        
        if (_be_to_data_units.empty()) {
            _scanning_finished = true;
            return Status::OK();
        }
        
        // Record start time for first chunk timing
        _first_chunk_start_time = std::chrono::high_resolution_clock::now();
        
        // Send requests to all BEs with proper error handling
        Status overall_status = Status::OK();
        int successful_bes = 0;
        int failed_bes = 0;
        
        // Use BRPC addresses for DeltaLake delegation
        for (const auto& [brpc_addr, data_units] : _be_brpc_to_data_units) {
            Status be_status = _send_scan_request_to_be_generic(brpc_addr, data_units, state);
            if (be_status.ok()) {
                successful_bes++;
            } else {
                failed_bes++;
                
                // Decide whether to fail the entire query or continue with remaining BEs
                if (failed_bes > _be_brpc_to_data_units.size() / 2) {
                    // Fail if more than half the BEs failed
                    return Status::InternalError("Too many BE delegation failures: " + std::to_string(failed_bes) + 
                                                 " out of " + std::to_string(_be_brpc_to_data_units.size()));
                }
                
                // Store first error for reporting
                if (overall_status.ok()) {
                    overall_status = be_status;
                }
            }
        }
        
        // Report delegation results
        if (failed_bes > 0) {
        }
        
        if (successful_bes == 0) {
            return Status::InternalError("All BE delegations failed for DeltaLake - no data available");
        }
        
        _scanning_finished = true;
        return Status::OK();
    }
    
    // Traditional tablet-based delegation
    
    if (_be_to_tablets.empty()) {
        _scanning_finished = true;
        return Status::OK();
    }
    
    // Record start time for first chunk timing
    _first_chunk_start_time = std::chrono::high_resolution_clock::now();
    
    // Send requests to all BEs with proper error handling
    Status overall_status = Status::OK();
    int successful_bes = 0;
    int failed_bes = 0;
    
    for (const auto& [be_addr, tablet_ids] : _be_to_tablets) {
        Status be_status = _send_scan_request_to_be(be_addr, tablet_ids, state);
        if (be_status.ok()) {
            successful_bes++;
            LOG(INFO) << "[DELEGATE_SCAN] Successfully delegated to BE " << be_addr.hostname << ":" << be_addr.port;
        } else {
            failed_bes++;
            LOG(ERROR) << "[DELEGATE_SCAN] Failed to delegate to BE " << be_addr.hostname << ":" << be_addr.port 
                       << " error: " << be_status.to_string();
            
            // Decide whether to fail the entire query or continue with remaining BEs
            if (failed_bes > _be_to_tablets.size() / 2) {
                // Fail if more than half the BEs failed
                return Status::InternalError("Too many BE delegation failures: " + std::to_string(failed_bes) + 
                                             " out of " + std::to_string(_be_to_tablets.size()));
            }
            
            // Store first error for reporting
            if (overall_status.ok()) {
                overall_status = be_status;
            }
        }
    }
    
    // Report delegation results
    if (failed_bes > 0) {
        LOG(WARNING) << "[DELEGATE_SCAN] Partial delegation success: " << successful_bes << " successful, " 
                     << failed_bes << " failed BEs";
    }
    
    if (successful_bes == 0) {
        return Status::InternalError("All BE delegations failed - no data available");
    }
    
    _scanning_finished = true;
    LOG(INFO) << "[DELEGATE_SCAN] Delegate scan completed - delegated to " << successful_bes << " BEs";
    return Status::OK();
}

Status DelegateScanNode::_send_scan_request_to_be(const TNetworkAddress& be_addr,
                                                  const std::vector<int64_t>& tablet_ids,
                                                  RuntimeState* state) {
    
    auto start_time = std::chrono::high_resolution_clock::now();

    
    // Log first few tablet IDs for debugging
    std::stringstream tablet_sample;
    for (size_t i = 0; i < std::min(size_t(5), tablet_ids.size()); i++) {
        if (i > 0) tablet_sample << ", ";
        tablet_sample << tablet_ids[i];
    }
    
    // Use existing exec_plan_fragment infrastructure instead of custom delegate_scan
    // This reuses all existing BE infrastructure (memory management, cancellation, etc.)
    
    // Create a copy of fragment params for this specific BE
    TExecPlanFragmentParams be_fragment_params;
    {
        SCOPED_TIMER(_fragment_preparation_timer);
        be_fragment_params = _wrapped_fragment_params;

        // Filter scan ranges to only include tablets owned by this BE
        auto status = _filter_scan_ranges_for_be(be_fragment_params, tablet_ids);
        if (!status.ok()) {
            return status;
        }

        // Configure fragment to send results back to CN instead of local sink
        status = _configure_result_destination(be_fragment_params, state);
        if (!status.ok()) {
            return status;
        }
    }
    
    auto filter_end_time = std::chrono::high_resolution_clock::now();

    
    // Use existing RPC infrastructure to make remote exec_plan_fragment call
    auto rpc_start_time = std::chrono::high_resolution_clock::now();
    Status exec_st;
    {
        SCOPED_TIMER(_rpc_total_timer);
        exec_st = FragmentRpcClient::exec_plan_fragment(be_addr, be_fragment_params, state);
    }
    auto rpc_end_time = std::chrono::high_resolution_clock::now();
    
    if (!exec_st.ok()) {
        return Status::InternalError("Failed to execute fragment on BE " + be_addr.hostname + ": " + exec_st.to_string());
    }

    
    // TODO: Handle fragment results and collect chunks
    // The fragment will execute on the target BE and we need to collect the results
    // This will involve setting up a result receiver similar to ExchangeNode
    
    return Status::OK();
}

pipeline::OpFactories DelegateScanNode::decompose_to_pipeline(pipeline::PipelineBuilderContext* context) {
    // Note: There's no simple way to detect CN vs BE mode from context
    // We'll log the process info we have

    
    // CRITICAL FIX: Prepare BE mapping if not already done
    // decompose_to_pipeline() is called before prepare(), so _be_to_tablets may be empty
    // Handle both OLAP (tablet-based) and DeltaLake (file-based) delegation
    bool has_mapping_data = !_tablet_to_be_map.empty() || !_data_unit_to_be_map.empty();
    
    if (_be_to_tablets.empty() && has_mapping_data) {
        Status mapping_status = _prepare_be_mapping();
        if (!mapping_status.ok()) {
            // Return empty factory as fallback
            pipeline::OpFactories ops;
            return ops;
        }
    }
    
    if (!has_mapping_data) {
    }
    
    if (!_delegation_enabled) {
    }
    
    // Use complete DelegateExchangeSourceOperator for proper pipeline execution
    // This operator follows the proven ExchangeNode pattern for distributed result collection

    
    // CRITICAL: Prefer BRPC mapping if available, otherwise fall back to Thrift mapping
    // For DeltaLake, use data_unit maps instead of tablet maps
    std::map<std::string, TNetworkAddress> delegation_unit_map;
    std::map<TNetworkAddress, std::vector<std::string>> delegation_be_map;
    
    if (_is_delta_lake_delegation) {
        // DeltaLake uses file-based (data unit) mappings
        delegation_unit_map = !_data_unit_to_be_brpc_map.empty() ? _data_unit_to_be_brpc_map : _data_unit_to_be_map;
        delegation_be_map = !_be_brpc_to_data_units.empty() ? _be_brpc_to_data_units : _be_to_data_units;
    } else {
        // OLAP uses tablet-based mappings - convert to string-based map
        const auto& tablet_map = !_tablet_to_be_brpc_map.empty() ? _tablet_to_be_brpc_map : _tablet_to_be_map;
        for (const auto& [tablet_id, be_addr] : tablet_map) {
            delegation_unit_map[std::to_string(tablet_id)] = be_addr;
        }
        
        // Convert BE->tablets to BE->strings
        const auto& be_tablets = !_be_brpc_to_tablets.empty() ? _be_brpc_to_tablets : _be_to_tablets;
        for (const auto& [be_addr, tablet_ids] : be_tablets) {
            std::vector<std::string> tablet_strings;
            for (int64_t tablet_id : tablet_ids) {
                tablet_strings.push_back(std::to_string(tablet_id));
            }
            delegation_be_map[be_addr] = std::move(tablet_strings);
        }
    }

    
    // Create the exchange source operator that handles delegation + result collection
    // For DeltaLake, we need to convert string-based maps to tablet-ID based maps
    // by using hash values of file paths as pseudo-tablet IDs
    std::map<int64_t, TNetworkAddress> tablet_map_for_factory;
    
    if (_is_delta_lake_delegation) {
        // Convert file paths to pseudo-tablet IDs using hash
        for (const auto& [file_path, be_addr] : delegation_unit_map) {
            int64_t pseudo_tablet_id = std::hash<std::string>{}(file_path);
            tablet_map_for_factory[pseudo_tablet_id] = be_addr;
        }
    } else {
        // For OLAP, convert from unordered_map to map with proper tablet IDs
        const auto& source_map = !_tablet_to_be_brpc_map.empty() ? _tablet_to_be_brpc_map : _tablet_to_be_map;
        tablet_map_for_factory.insert(source_map.begin(), source_map.end());
    }
    
    auto delegate_exchange_factory = std::make_shared<pipeline::DelegateExchangeSourceOperatorFactory>(
        context->next_operator_id(),    // operator_id
        id(),                          // plan_node_id
        delegation_be_map.size(),      // num_senders (number of BEs) 
        row_desc(),                    // row_descriptor for results
        tablet_map_for_factory,        // tablet-to-BE mapping (uses pseudo-IDs for DeltaLake)
        _wrapped_fragment_params,      // fragment parameters for delegation
        _be_hostname_to_backend_id     // FE-assigned backend_id mapping
    );
    
    pipeline::OpFactories ops;
    ops.emplace_back(delegate_exchange_factory);

    return ops;
}

int DelegateScanNode::estimated_max_concurrent_chunks() const {
    // Calculate based on actual row descriptor like OlapScanNode
    const RowDescriptor& row_desc_ref = row_desc();
    const auto& tuple_descs = row_desc_ref.tuple_descriptors();
    
    size_t estimated_row_bytes = 0;
    for (const auto& tuple_desc : tuple_descs) {
        if (tuple_desc != nullptr) {
            const auto& slots = tuple_desc->slots();
            for (const auto& slot : slots) {
                size_t field_bytes = std::max<size_t>(slot->slot_size(), 0);
                field_bytes += type_estimated_overhead_bytes(slot->type().type);
                estimated_row_bytes += field_bytes;
            }
        }
    }
    
    // If we couldn't calculate, use a reasonable default
    if (estimated_row_bytes == 0) {
        estimated_row_bytes = 256; // 256 bytes per row as reasonable default
    }
    
    size_t chunk_mem_usage = estimated_row_bytes * runtime_state()->chunk_size();
    int concurrency = std::max<int>(_mem_limit / chunk_mem_usage, 1);
    
    // Cap at 32 chunks to be conservative for delegation
    return std::min(concurrency, 32);
}

Status DelegateScanNode::_filter_scan_ranges_for_be(TExecPlanFragmentParams& fragment_params,
                                                    const std::vector<int64_t>& tablet_ids) {
    // Convert tablet_ids to a set for fast lookup
    std::unordered_set<int64_t> target_tablets(tablet_ids.begin(), tablet_ids.end());
    
    // Find the scan node ID from the plan (should be the first node)
    if (fragment_params.fragment.plan.nodes.empty()) {
        return Status::InternalError("Fragment plan is empty");
    }
    
    TPlanNodeId scan_node_id = fragment_params.fragment.plan.nodes[0].node_id;
    
    // Filter scan ranges for this scan node
    auto scan_ranges_it = fragment_params.params.per_node_scan_ranges.find(scan_node_id);
    if (scan_ranges_it == fragment_params.params.per_node_scan_ranges.end()) {
        LOG(WARNING) << "[DELEGATE_SCAN] No scan ranges found for node " << scan_node_id;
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
        }
    }
    
    // Update the fragment params with filtered ranges
    scan_ranges_it->second = filtered_ranges;

              
    // Log sample of filtered tablet IDs for verification
    if (!filtered_ranges.empty()) {
        std::stringstream filtered_sample;
        int count = 0;
        for (const auto& range : filtered_ranges) {
            if (range.scan_range.__isset.internal_scan_range && count < 3) {
                if (count > 0) filtered_sample << ", ";
                filtered_sample << range.scan_range.internal_scan_range.tablet_id;
                count++;
            }
        }
    }
    
    return Status::OK();
}

Status DelegateScanNode::_setup_result_receiver(RuntimeState* state) {
    SCOPED_TIMER(_result_setup_timer);
    
    // Count number of BEs we'll be sending to (this becomes our number of senders)
    if (_is_delta_lake_delegation) {
        _num_be_senders = _be_to_data_units.size();
    } else {
        _num_be_senders = _be_to_tablets.size();
    }
    
    if (_num_be_senders == 0) {
        return Status::OK();
    }
    
    // Create DataStreamRecvr to collect results from delegated BEs
    // Similar to ExchangeNode setup but adapted for delegation
    _stream_recvr = state->exec_env()->stream_mgr()->create_recvr(
        state, 
        _row_descriptor,                            // Row descriptor for the scan  
        state->fragment_instance_id(),              // Fragment instance ID (CN)
        id(),                                       // Plan node ID (this DelegateScanNode)
        _num_be_senders,                           // Number of sender BEs
        config::exchg_node_buffer_size_bytes,      // Buffer size for chunks
        false,                                      // Not merging (delegation doesn't need ordering)
        nullptr,                                    // No sub-plan query statistics
        false,                                      // No pass-through
        1,                                          // Single receiver
        false                                       // Not a broadcast
    );
    
    if (_stream_recvr == nullptr) {
        return Status::InternalError("Failed to create DataStreamRecvr for delegation results");
    }

              
    return Status::OK();
}

Status DelegateScanNode::_configure_result_destination(TExecPlanFragmentParams& fragment_params, RuntimeState* state) {
    // Configure the fragment to send its output back to the CN via DataStreamSender
    // This replaces whatever sink was originally configured (e.g., ResultSink)
    
    // Get CN address (this node's address)
    TNetworkAddress cn_address;
    cn_address.hostname = BackendOptions::get_localhost();
    cn_address.port = config::brpc_port;  // CRITICAL: Use BRPC port (8060/8061) NOT Thrift port (9060/9061)
    
    // Create a DataStreamSink configuration to send results back to CN
    TDataStreamSink stream_sink;
    stream_sink.dest_node_id = id();  // This DelegateScanNode's ID on CN - matches DataStreamRecvr setup
    stream_sink.__set_dest_node_id(id());
    
    // Configure partitioning (UNPARTITIONED = broadcast to all destinations)
    TDataPartition partition;
    partition.type = TPartitionType::UNPARTITIONED;
    stream_sink.__set_output_partition(partition);

    // Important: Set ignore_not_found to false to ensure errors are reported
    stream_sink.__set_ignore_not_found(false);
    
    // Replace the original sink with our DataStreamSink
    fragment_params.fragment.output_sink.__set_type(TDataSinkType::DATA_STREAM_SINK);
    fragment_params.fragment.output_sink.__set_stream_sink(stream_sink);
    
    // CRITICAL: Clear any existing destinations first
    if (!fragment_params.__isset.params) {
        fragment_params.__set_params(TPlanFragmentExecParams());
    }
    fragment_params.params.destinations.clear();
    
    // Add the CN as the destination for results
    TPlanFragmentDestination destination;
    destination.__set_fragment_instance_id(state->fragment_instance_id());
    destination.__set_brpc_server(cn_address);
    
    fragment_params.params.__set_destinations({destination});
    
    // CRITICAL: Ensure the BE knows how many senders to expect for proper shutdown
    // Since this is delegation, each BE fragment is a sender
    fragment_params.params.__set_sender_id(0);  // This BE fragment is sender 0
    fragment_params.params.__set_num_senders(1); // Only this BE is sending to CN

    LOG(WARNING) << "[DELEGATE_SCAN_SINK_CONFIG] Configured DataStreamSink for BE->CN:"
                 << "\n  CN address: " << cn_address.hostname << ":" << cn_address.port
                 << "\n  dest_node_id: " << id() << " (matches CN's DataStreamRecvr)"
                 << "\n  CN fragment_instance_id: " << print_id(state->fragment_instance_id())
                 << "\n  partition_type: UNPARTITIONED"
                 << "\n  num_destinations: " << fragment_params.params.destinations.size();
    
    return Status::OK();
}

// DeltaLake delegation methods

Status DelegateScanNode::_initialize_delta_lake_delegation() {
    if (!_is_delta_lake_delegation) {
        return Status::OK();
    }

    
    // Process DeltaLake context and prepare for file-level delegation
    RETURN_IF_ERROR(_process_delta_lake_context());
    
    // Build file-to-BE mapping from generic data unit mapping
    if (_delegation_granularity == TDelegationGranularity::FILE_LEVEL) {
        for (const auto& [data_unit, be_addr] : _data_unit_to_be_map) {
            _be_to_data_units[be_addr].push_back(data_unit);
        }
        
        for (const auto& [data_unit, brpc_addr] : _data_unit_to_be_brpc_map) {
            _be_brpc_to_data_units[brpc_addr].push_back(data_unit);
        }

    }
    
    return Status::OK();
}

Status DelegateScanNode::_process_delta_lake_context() {
    if (_delta_lake_context.table_name.empty()) {
        return Status::InvalidArgument("DeltaLake context missing table name");
    }

    
    // Validate required DeltaLake metadata
    if (_delta_lake_context.table_location.empty()) {
        return Status::InvalidArgument("DeltaLake context missing table location");
    }
    
    if (_delta_lake_context.snapshot_version <= 0) {
        return Status::InvalidArgument("DeltaLake context missing snapshot version");
    }
    
    // Validate cloud configuration for external storage access
    if (!_delta_lake_context.__isset.cloud_configuration) {
    }

    return Status::OK();
}

std::string DelegateScanNode::_extract_data_unit_id(const TScanRangeParams& scan_range) {
    if (_delegation_granularity == TDelegationGranularity::TABLET_LEVEL) {
        // Tablet-level delegation
        if (scan_range.scan_range.__isset.internal_scan_range) {
            return std::to_string(scan_range.scan_range.internal_scan_range.tablet_id);
        }
    } else if (_delegation_granularity == TDelegationGranularity::FILE_LEVEL) {
        // File-level delegation (DeltaLake)
        if (scan_range.scan_range.__isset.hdfs_scan_range) {
            std::string data_unit_id;
            if (!scan_range.scan_range.hdfs_scan_range.full_path.empty()) {
                data_unit_id = scan_range.scan_range.hdfs_scan_range.full_path;
            } else if (!scan_range.scan_range.hdfs_scan_range.relative_path.empty()) {
                data_unit_id = scan_range.scan_range.hdfs_scan_range.relative_path;
            }
            
            // Log first few extractions for debugging
            static std::atomic<int> log_count(0);
            if (_is_delta_lake_delegation && log_count.fetch_add(1) < 5) {
            }
            
            return data_unit_id;
        } else {
            static std::atomic<bool> logged_once(false);
            if (_is_delta_lake_delegation && !logged_once.exchange(true)) {
            }
        }
    }
    
    return "";
}

Status DelegateScanNode::_send_scan_request_to_be_generic(const TNetworkAddress& be_addr,
                                                         const std::vector<std::string>& data_units,
                                                         RuntimeState* state) {
    if (data_units.empty()) {
        return Status::OK();
    }

    
    // Create a copy of the fragment params and filter scan ranges for this BE
    TExecPlanFragmentParams fragment_params = _wrapped_fragment_params;
    
    // Enhanced logging for DeltaLake delegation debugging
    if (_is_delta_lake_delegation) {

        // Critical: Log scan ranges before filtering
        if (fragment_params.__isset.params && !fragment_params.params.per_node_scan_ranges.empty()) {
            LOG(WARNING) << "[DELEGATE_DELTALAKE_BE] Scan ranges before filtering:";
            for (const auto& [node_id, ranges] : fragment_params.params.per_node_scan_ranges) {
                LOG(WARNING) << "[DELEGATE_DELTALAKE_BE]   Node " << node_id << " has " << ranges.size() << " ranges";
            }
        } else {
            LOG(ERROR) << "[DELEGATE_DELTALAKE_BE] CRITICAL: No per_node_scan_ranges in fragment params!";
        }

        // Log first few data units being sent to this BE
        std::stringstream data_unit_sample;
        for (size_t i = 0; i < std::min(size_t(3), data_units.size()); i++) {
            if (i > 0) data_unit_sample << ", ";
            data_unit_sample << data_units[i];
        }
        
        // Log plan node details if available
        if (fragment_params.__isset.fragment && !fragment_params.fragment.plan.nodes.empty()) {
            const auto& first_node = fragment_params.fragment.plan.nodes[0];
            LOG(WARNING) << "[DELEGATE_DELTALAKE_BE] Plan node type: " << first_node.node_type
                         << " node_id: " << first_node.node_id
                         << " has_hdfs_scan_node: " << first_node.__isset.hdfs_scan_node;
        }
    }
    
    RETURN_IF_ERROR(_filter_scan_ranges_for_be_generic(fragment_params, data_units));
    
    // Log after filtering
    if (_is_delta_lake_delegation && fragment_params.__isset.params && 
        !fragment_params.params.per_node_scan_ranges.empty()) {
        for (const auto& [node_id, ranges] : fragment_params.params.per_node_scan_ranges) {
            LOG(WARNING) << "[DELEGATE_DELTALAKE_BE] After filtering - node " << node_id 
                         << " has " << ranges.size() << " scan ranges";
            // Log first scan range details
            if (!ranges.empty() && ranges[0].scan_range.__isset.hdfs_scan_range) {
                const auto& hdfs_range = ranges[0].scan_range.hdfs_scan_range;
                LOG(INFO) << "[DELEGATE_DELTALAKE_BE] Sample scan range: file=" 
                          << (hdfs_range.__isset.full_path ? hdfs_range.full_path : hdfs_range.relative_path)
                          << " offset=" << hdfs_range.offset
                          << " length=" << hdfs_range.length;
            }
        }
    }
    
    // Configure result destination to send back to CN
    RETURN_IF_ERROR(_configure_result_destination(fragment_params, state));
    
    // CRITICAL FIX: Use FragmentRpcClient which handles port conversion correctly
    // The FragmentRpcClient::exec_plan_fragment automatically converts:
    // - BE Thrift port 9060 -> BE BRPC port 8060
    // - CN Thrift port 9061 -> CN BRPC port 8061
    // This was missing in the original DeltaLake delegation path!
    
    LOG(WARNING) << "[DELEGATE_DELTALAKE_BE] Using FragmentRpcClient for proper port conversion"
                 << " BE address: " << be_addr.hostname << ":" << be_addr.port
                 << " (will be converted to BRPC port if needed)";
    
    // Use the same RPC infrastructure as OLAP delegation for consistency
    Status exec_st = FragmentRpcClient::exec_plan_fragment(be_addr, fragment_params, state);
    
    if (!exec_st.ok()) {
        LOG(ERROR) << "[DELEGATE_DELTALAKE_BE] Failed to execute fragment on BE "
                   << be_addr.hostname << ":" << be_addr.port
                   << " error: " << exec_st.to_string();
        return Status::InternalError("Failed to execute fragment on BE " + be_addr.hostname +
                                   ":" + std::to_string(be_addr.port) + " - " + exec_st.to_string());
    }
    
    LOG(INFO) << "[DELEGATE_SCAN_BE] Successfully sent scan request to BE " 
              << be_addr.hostname << ":" << be_addr.port
              << " for " << data_units.size() << " data units";
    
    if (_is_delta_lake_delegation) {
        LOG(WARNING) << "[DELEGATE_DELTALAKE_BE] RPC SUCCESS: BE " << be_addr.hostname << ":" << be_addr.port
                     << " accepted " << data_units.size() << " files for processing"
                     << " fragment_instance_id=" << print_id(state->fragment_instance_id());
    }
    
    return Status::OK();
}

Status DelegateScanNode::_filter_scan_ranges_for_be_generic(TExecPlanFragmentParams& fragment_params,
                                                           const std::vector<std::string>& data_units) {
    if (!fragment_params.__isset.params || fragment_params.params.per_node_scan_ranges.empty()) {
        return Status::OK();
    }
    
    // Convert data units to set for fast lookup
    std::unordered_set<std::string> target_data_units(data_units.begin(), data_units.end());
    
    if (_is_delta_lake_delegation) {
    }
    
    // Find our scan node in the fragment
    auto scan_ranges_it = fragment_params.params.per_node_scan_ranges.find(id());
    if (scan_ranges_it == fragment_params.params.per_node_scan_ranges.end()) {
        for (const auto& [node_id, _] : fragment_params.params.per_node_scan_ranges) {
            LOG(WARNING) << "  - Node " << node_id;
        }
        return Status::OK();
    }

    
    // Filter scan ranges to only include data units assigned to this BE
    std::vector<TScanRangeParams> filtered_ranges;
    int skipped_count = 0;
    for (const auto& scan_range_param : scan_ranges_it->second) {
        std::string data_unit_id = _extract_data_unit_id(scan_range_param);
        if (!data_unit_id.empty() && target_data_units.find(data_unit_id) != target_data_units.end()) {
            filtered_ranges.push_back(scan_range_param);
            if (_is_delta_lake_delegation && filtered_ranges.size() <= 3) {
            }
        } else {
            skipped_count++;
            if (_is_delta_lake_delegation && skipped_count <= 3) {
            }
        }
    }
    
    // Replace scan ranges with filtered list
    scan_ranges_it->second = filtered_ranges;

    
    return Status::OK();
}

} // namespace starrocks
