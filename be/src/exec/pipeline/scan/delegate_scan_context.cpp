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

#include "exec/pipeline/scan/delegate_scan_context.h"

#include "exec/delegate_scan_node.h"
#include "glog/logging.h"
#include "runtime/runtime_state.h"

namespace starrocks::pipeline {

// DelegateScanContext implementation

Status DelegateScanContext::prepare(RuntimeState* state) {
    LOG(INFO) << "[DELEGATE_SCAN_TEMP] DelegateScanContext::prepare for driver " << _driver_sequence;
    set_prepare_finished();
    return Status::OK();
}

void DelegateScanContext::close(RuntimeState* state) {
    LOG(INFO) << "[DELEGATE_SCAN_TEMP] DelegateScanContext::close for driver " << _driver_sequence;
}

Status DelegateScanContext::parse_conjuncts(RuntimeState* state, 
                                           const std::vector<ExprContext*>& runtime_in_filters,
                                           RuntimeFilterProbeCollector* runtime_bloom_filters, 
                                           int32_t driver_sequence) {
    // For delegation, we primarily pass conjuncts to BEs
    // CN-side filtering is minimal since BEs do the heavy lifting
    _conjunct_ctxs = _scan_node->conjunct_ctxs();
    _conjunct_ctxs.insert(_conjunct_ctxs.end(), runtime_in_filters.begin(), runtime_in_filters.end());
    
    LOG(INFO) << "[DELEGATE_SCAN_TEMP] DelegateScanContext parsed " << _conjunct_ctxs.size() 
              << " conjuncts for driver " << driver_sequence;
    return Status::OK();
}

void DelegateScanContext::register_be_target(const TNetworkAddress& be_addr, 
                                            const std::vector<int64_t>& tablet_ids) {
    std::lock_guard<std::mutex> lock(_delegation_state_mutex);
    auto& info = _be_delegation_states[be_addr];
    info.status = BEStatus::IN_PROGRESS;
    info.tablet_ids = tablet_ids;
    
    LOG(INFO) << "[DELEGATE_SCAN_TEMP] Registered BE target " << be_addr.hostname << ":" << be_addr.port
              << " with " << tablet_ids.size() << " tablets for driver " << _driver_sequence;
}

void DelegateScanContext::update_be_status(const TNetworkAddress& be_addr, bool success, 
                                          const std::string& error_msg) {
    std::lock_guard<std::mutex> lock(_delegation_state_mutex);
    auto it = _be_delegation_states.find(be_addr);
    if (it != _be_delegation_states.end()) {
        it->second.status = success ? BEStatus::SUCCESS : BEStatus::FAILED;
        if (!success) {
            it->second.error_msg = error_msg;
        }
        LOG(INFO) << "[DELEGATE_SCAN_TEMP] Updated BE " << be_addr.hostname << ":" << be_addr.port
                  << " status to " << (success ? "SUCCESS" : "FAILED") << " for driver " << _driver_sequence;
    }
}

bool DelegateScanContext::are_all_bes_finished() const {
    std::lock_guard<std::mutex> lock(_delegation_state_mutex);
    for (const auto& [be_addr, info] : _be_delegation_states) {
        if (info.status != BEStatus::SUCCESS && info.status != BEStatus::FAILED) {
            return false;
        }
    }
    return true;
}

bool DelegateScanContext::has_delegation_errors() const {
    std::lock_guard<std::mutex> lock(_delegation_state_mutex);
    for (const auto& [be_addr, info] : _be_delegation_states) {
        if (info.status == BEStatus::FAILED) {
            return true;
        }
    }
    return false;
}

std::string DelegateScanContext::get_delegation_error_summary() const {
    std::lock_guard<std::mutex> lock(_delegation_state_mutex);
    std::string summary;
    for (const auto& [be_addr, info] : _be_delegation_states) {
        if (info.status == BEStatus::FAILED) {
            if (!summary.empty()) summary += "; ";
            summary += "BE " + be_addr.hostname + ":" + std::to_string(be_addr.port) + " failed: " + info.error_msg;
        }
    }
    return summary;
}

void DelegateScanContext::add_result_chunk(ChunkPtr chunk, const TNetworkAddress& source_be) {
    std::lock_guard<std::mutex> lock(_result_mutex);
    _result_chunks.push(chunk);
    
    // Update BE stats
    {
        std::lock_guard<std::mutex> state_lock(_delegation_state_mutex);
        auto it = _be_delegation_states.find(source_be);
        if (it != _be_delegation_states.end()) {
            it->second.chunks_received++;
        }
    }
    
    LOG(INFO) << "[DELEGATE_SCAN_TEMP] Added result chunk from BE " << source_be.hostname 
              << ":" << source_be.port << " (size=" << chunk->num_rows() << " rows) for driver " << _driver_sequence;
}

ChunkPtr DelegateScanContext::get_next_result_chunk() {
    std::lock_guard<std::mutex> lock(_result_mutex);
    if (_result_chunks.empty()) {
        return nullptr;
    }
    ChunkPtr chunk = _result_chunks.front();
    _result_chunks.pop();
    return chunk;
}

bool DelegateScanContext::has_more_results() const {
    std::lock_guard<std::mutex> lock(_result_mutex);
    return !_result_chunks.empty() || !_results_finished.load();
}

void DelegateScanContext::mark_results_finished() {
    _results_finished.store(true);
    LOG(INFO) << "[DELEGATE_SCAN_TEMP] Marked results finished for driver " << _driver_sequence;
}

void DelegateScanContext::attach_shared_input(int32_t operator_seq, int32_t source_index) {
    auto key = std::make_pair(operator_seq, source_index);
    _active_inputs.emplace(key);
}

void DelegateScanContext::detach_shared_input(int32_t operator_seq, int32_t source_index) {
    auto key = std::make_pair(operator_seq, source_index);
    _active_inputs.erase(key);
}

bool DelegateScanContext::has_active_input() const {
    return !_active_inputs.empty();
}

const std::vector<ColumnAccessPathPtr>* DelegateScanContext::column_access_paths() const {
    return &_scan_node->column_access_paths();
}

// DelegateScanContextFactory implementation

DelegateScanContextFactory::DelegateScanContextFactory(DelegateScanNode* scan_node, int32_t dop, 
                                                      bool shared_morsel_queue, bool shared_scan,
                                                      ChunkBufferLimiterPtr chunk_buffer_limiter)
        : _scan_node(scan_node),
          _dop(dop),
          _shared_morsel_queue(shared_morsel_queue),
          _shared_scan(shared_scan),
          _chunk_buffer(shared_scan ? BalanceStrategy::kRoundRobin : BalanceStrategy::kDirect, 
                       dop, std::move(chunk_buffer_limiter)),
          _contexts(dop) {
    LOG(INFO) << "[DELEGATE_SCAN_TEMP] Created DelegateScanContextFactory with dop=" << dop 
              << " shared_scan=" << shared_scan;
}

DelegateScanContextPtr DelegateScanContextFactory::get_or_create(int32_t driver_sequence) {
    std::lock_guard<std::mutex> lock(_contexts_mutex);
    
    // For shared scan, all drivers use the same context (index 0)
    int32_t idx = _shared_scan ? 0 : driver_sequence;
    DCHECK_LT(idx, _contexts.size());

    if (_contexts[idx] == nullptr) {
        _contexts[idx] = std::make_shared<DelegateScanContext>(_scan_node, _dop, _shared_scan, 
                                                              _chunk_buffer, driver_sequence);
        LOG(INFO) << "[DELEGATE_SCAN_TEMP] Created DelegateScanContext for driver " << driver_sequence
                  << " (context_idx=" << idx << ")";
    }
    return _contexts[idx];
}

void DelegateScanContextFactory::close(RuntimeState* state) {
    std::lock_guard<std::mutex> lock(_contexts_mutex);
    for (auto& context : _contexts) {
        if (context != nullptr) {
            context->close(state);
        }
    }
    LOG(INFO) << "[DELEGATE_SCAN_TEMP] Closed DelegateScanContextFactory";
}

} // namespace starrocks::pipeline