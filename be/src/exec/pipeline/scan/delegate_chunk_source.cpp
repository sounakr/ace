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

#include "exec/pipeline/scan/delegate_chunk_source.h"

#include "exec/delegate_scan_node.h"
#include "exec/pipeline/scan/delegate_scan_context.h"
#include "exec/pipeline/scan/delegate_scan_operator.h"
#include "glog/logging.h"
#include "runtime/runtime_state.h"

namespace starrocks::pipeline {

DelegateChunkSource::DelegateChunkSource(DelegateScanOperator* op, RuntimeProfile* runtime_profile, 
                                        MorselPtr&& morsel, DelegateScanNode* scan_node, 
                                        DelegateScanContext* scan_ctx)
        : ChunkSource(op, runtime_profile, std::move(morsel), scan_ctx->get_chunk_buffer()),
          _delegate_op(op),
          _scan_node(scan_node),
          _scan_ctx(scan_ctx),
          _is_shared_storage(false) {
    LOG(INFO) << "[DELEGATE_SCAN_TEMP] Created DelegateChunkSource for driver " 
              << scan_ctx->driver_sequence();
}

Status DelegateChunkSource::prepare(RuntimeState* state) {
    RETURN_IF_ERROR(ChunkSource::prepare(state));
    LOG(INFO) << "[DELEGATE_SCAN_TEMP] DelegateChunkSource::prepare for driver " 
              << _scan_ctx->driver_sequence();
    return Status::OK();
}

void DelegateChunkSource::close(RuntimeState* state) {
    LOG(INFO) << "[DELEGATE_SCAN_TEMP] DelegateChunkSource::close for driver " 
              << _scan_ctx->driver_sequence();
    
    // Clean up delegation-specific resources
    _result_receiver = nullptr;
    _delegation_initiated = false;
}

Status DelegateChunkSource::_read_chunk(RuntimeState* state, ChunkPtr* chunk) {
    // Initialize delegation on first read
    if (!_delegation_initiated) {
        RETURN_IF_ERROR(_init_delegation_receiver(state));
        _delegation_initiated = true;
    }
    
    // Collect chunks from BEs
    return _collect_chunk_from_bes(state, chunk);
}

Status DelegateChunkSource::_init_delegation_receiver(RuntimeState* state) {
    // Connect to the scan node's DataStreamRecvr for result collection
    LOG(INFO) << "[DELEGATE_SCAN_TEMP] Initializing delegation receiver for driver " 
              << _scan_ctx->driver_sequence();
    
    // Get DataStreamRecvr from scan node - this is where BE results arrive
    _result_receiver = _scan_node->get_stream_recvr();
    if (_result_receiver == nullptr) {
        LOG(WARNING) << "[DELEGATE_SCAN_TEMP] No DataStreamRecvr available - using context queue fallback";
        // Fall back to context-based result collection
        return Status::OK();
    }
    
    LOG(INFO) << "[DELEGATE_SCAN_TEMP] Connected to DataStreamRecvr for result collection";
    return Status::OK();
}

Status DelegateChunkSource::_collect_chunk_from_bes(RuntimeState* state, ChunkPtr* chunk) {
    // PRIMARY PATH: Use DataStreamRecvr if available (direct from BEs)
    if (_result_receiver != nullptr) {
        // Get chunk directly from DataStreamRecvr (like ExchangeNode)
        std::unique_ptr<Chunk> result_chunk_unique;
        RETURN_IF_ERROR(_result_receiver->get_chunk(&result_chunk_unique));
        
        if (result_chunk_unique != nullptr) {
            // Convert unique_ptr to shared_ptr for compatibility with pipeline
            ChunkPtr result_chunk(result_chunk_unique.release());
            *chunk = result_chunk;
            
            // Update inherited ChunkSource metrics  
            _scan_rows_num += result_chunk->num_rows();
            _scan_bytes += result_chunk->bytes_usage();
            
            LOG(INFO) << "[DELEGATE_SCAN] Received chunk with " << result_chunk->num_rows() 
                      << " rows via DataStreamRecvr for driver " << _scan_ctx->driver_sequence();
            return Status::OK();
        } else {
            // No chunk means end of stream from all BEs
            *chunk = nullptr;
            LOG(INFO) << "[DELEGATE_SCAN] DataStreamRecvr EOF - all BEs finished for driver " 
                      << _scan_ctx->driver_sequence();
            return Status::EndOfFile("DataStreamRecvr EOF");
        }
    }
    
    // FALLBACK PATH: Use context queue (for cases where DataStreamRecvr not available)
    ChunkPtr result_chunk = _scan_ctx->get_next_result_chunk();
    
    if (result_chunk != nullptr) {
        *chunk = result_chunk;
        
        // Update inherited ChunkSource metrics
        _scan_rows_num += result_chunk->num_rows();
        _scan_bytes += result_chunk->bytes_usage();
        
        LOG(INFO) << "[DELEGATE_SCAN_TEMP] Collected chunk with " << result_chunk->num_rows() 
                  << " rows from context queue for driver " << _scan_ctx->driver_sequence();
        return Status::OK();
    }
    
    // Check if delegation is complete
    if (!_scan_ctx->has_more_results()) {
        *chunk = nullptr;
        LOG(INFO) << "[DELEGATE_SCAN_TEMP] Context queue EOF for driver " 
                  << _scan_ctx->driver_sequence();
        return Status::EndOfFile("DelegateChunkSource EOF");
    }
    
    // Check for delegation errors
    if (_scan_ctx->has_delegation_errors()) {
        return Status::InternalError("Delegation failed: " + _scan_ctx->get_delegation_error_summary());
    }
    
    // No chunk available yet, but more might come
    *chunk = nullptr;
    return Status::OK();
}

Status DelegateChunkSource::_handle_delegation_errors() {
    if (_scan_ctx->has_delegation_errors()) {
        std::string error_summary = _scan_ctx->get_delegation_error_summary();
        LOG(ERROR) << "[DELEGATE_SCAN_TEMP] Delegation errors detected: " << error_summary;
        return Status::InternalError("Delegation failed: " + error_summary);
    }
    return Status::OK();
}

} // namespace starrocks::pipeline