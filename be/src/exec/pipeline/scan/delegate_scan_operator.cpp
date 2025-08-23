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

#include "exec/pipeline/scan/delegate_scan_operator.h"
#include "exec/pipeline/scan/olap_chunk_source.h"
#include "exec/pipeline/scan/delegate_chunk_source.h"
#include "exec/olap_scan_node.h"
#include "exec/delegate_scan_node.h"
#include "runtime/runtime_state.h"
#include "glog/logging.h"

namespace starrocks::pipeline {

DelegateScanOperator::DelegateScanOperator(OperatorFactory* factory, int32_t id, int32_t driver_sequence, 
                                          int32_t dop, ScanNode* scan_node, DelegateScanContextPtr ctx)
        : ScanOperator(factory, id, driver_sequence, dop, scan_node),
          _ctx(std::move(ctx)),
          _is_shared_storage(false) {}

DelegateScanOperator::~DelegateScanOperator() = default;

bool DelegateScanOperator::has_output() const {
    if (!_ctx->is_prepare_finished()) {
        return false;
    }
    return ScanOperator::has_output();
}

bool DelegateScanOperator::is_finished() const {
    if (!_ctx->is_prepare_finished()) {
        return false;
    }
    return ScanOperator::is_finished();
}

Status DelegateScanOperator::do_prepare(RuntimeState* state) {
    // Get tablet ownership information from the scan node
    auto* delegate_scan_node = down_cast<DelegateScanNode*>(_scan_node);
    
    // Initialize tablet ownership from delegation mapping
    if (delegate_scan_node) {
        const auto& tablet_to_be_map = delegate_scan_node->get_tablet_to_be_map();
        // Convert std::map to std::unordered_map
        for (const auto& [tablet_id, be_addr] : tablet_to_be_map) {
            _tablet_ownership[tablet_id] = be_addr;
        }
        _is_shared_storage = false; // For now, assume local storage
        
        LOG(INFO) << "[DELEGATE_SCAN_TEMP] DelegateScanOperator prepared with " 
                  << _tablet_ownership.size() << " tablet mappings for driver " << _driver_sequence;
    } else {
        LOG(WARNING) << "[DELEGATE_SCAN_TEMP] DelegateScanOperator::do_prepare - not a DelegateScanNode";
        _is_shared_storage = false;
    }

    return Status::OK();
}

void DelegateScanOperator::do_close(RuntimeState* state) {
    _tablet_ownership.clear();
}

ChunkSourcePtr DelegateScanOperator::create_chunk_source(MorselPtr morsel, int32_t chunk_source_index) {
    LOG(INFO) << "[DELEGATE_SCAN_TEMP] DelegateScanOperator creating DelegateChunkSource for delegation";
    
    // Get the delegate scan node
    auto* delegate_scan_node = down_cast<DelegateScanNode*>(_scan_node);
    
    // Create a DelegateChunkSource for the delegated scan
    return std::make_shared<DelegateChunkSource>(this, _runtime_profile.get(), std::move(morsel),
                                               delegate_scan_node, _ctx.get());
}

bool DelegateScanOperator::is_tablet_owner(int64_t tablet_id) const {
    auto it = _tablet_ownership.find(tablet_id);
    if (it == _tablet_ownership.end()) {
        return false;
    }
    // TODO: Compare with local BE address to determine ownership
    return true;
}

void DelegateScanOperator::attach_chunk_source(int32_t source_index) {
    _ctx->attach_shared_input(_driver_sequence, source_index);
}

void DelegateScanOperator::detach_chunk_source(int32_t source_index) {
    _ctx->detach_shared_input(_driver_sequence, source_index);
}

bool DelegateScanOperator::has_shared_chunk_source() const {
    return _ctx->has_active_input();
}

ChunkPtr DelegateScanOperator::get_chunk_from_buffer() {
    ChunkPtr chunk = nullptr;
    if (_ctx->get_chunk_buffer().try_get(_driver_sequence, &chunk)) {
        return chunk;
    }
    return nullptr;
}

size_t DelegateScanOperator::num_buffered_chunks() const {
    return _ctx->get_chunk_buffer().size(_driver_sequence);
}

size_t DelegateScanOperator::buffer_size() const {
    return _ctx->get_chunk_buffer().limiter()->size();
}

size_t DelegateScanOperator::buffer_capacity() const {
    return _ctx->get_chunk_buffer().limiter()->capacity();
}

size_t DelegateScanOperator::buffer_memory_usage() const {
    return _ctx->get_chunk_buffer().memory_usage();
}

size_t DelegateScanOperator::default_buffer_capacity() const {
    return _ctx->get_chunk_buffer().limiter()->default_capacity();
}

ChunkBufferTokenPtr DelegateScanOperator::pin_chunk(int num_chunks) {
    return _ctx->get_chunk_buffer().limiter()->pin(num_chunks);
}

bool DelegateScanOperator::is_buffer_full() const {
    return _ctx->get_chunk_buffer().limiter()->is_full();
}

void DelegateScanOperator::set_buffer_finished() {
    _ctx->get_chunk_buffer().set_finished(_driver_sequence);
}

// DelegateScanOperatorFactory implementation
DelegateScanOperatorFactory::DelegateScanOperatorFactory(int32_t id, ScanNode* scan_node,
                                                       DelegateScanContextFactoryPtr ctx_factory)
        : ScanOperatorFactory(id, scan_node), _ctx_factory(std::move(ctx_factory)) {
    LOG(INFO) << "[DELEGATE_SCAN_TEMP] Created DelegateScanOperatorFactory with id=" << id;
}

Status DelegateScanOperatorFactory::do_prepare(RuntimeState* state) {
    LOG(INFO) << "[DELEGATE_SCAN_TEMP] DelegateScanOperatorFactory::do_prepare";
    return Status::OK();
}

void DelegateScanOperatorFactory::do_close(RuntimeState* state) {
    LOG(INFO) << "[DELEGATE_SCAN_TEMP] DelegateScanOperatorFactory::do_close";
    if (_ctx_factory) {
        _ctx_factory->close(state);
    }
}

OperatorPtr DelegateScanOperatorFactory::do_create(int32_t dop, int32_t driver_sequence) {
    return std::make_shared<DelegateScanOperator>(this, _id, driver_sequence, dop, _scan_node,
                                                _ctx_factory->get_or_create(driver_sequence));
}

} // namespace starrocks::pipeline 