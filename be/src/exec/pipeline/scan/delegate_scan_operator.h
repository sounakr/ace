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

#include "exec/pipeline/scan/scan_operator.h"
#include "exec/pipeline/scan/olap_scan_operator.h"
#include "exec/pipeline/scan/delegate_scan_context.h"

namespace starrocks::pipeline {

class DelegateScanOperator final : public ScanOperator {
public:
    DelegateScanOperator(OperatorFactory* factory, int32_t id, int32_t driver_sequence, int32_t dop,
                         ScanNode* scan_node, DelegateScanContextPtr ctx);
    ~DelegateScanOperator() override;

    bool has_output() const override;
    bool is_finished() const override;

    Status do_prepare(RuntimeState* state) override;
    void do_close(RuntimeState* state) override;
    ChunkSourcePtr create_chunk_source(MorselPtr morsel, int32_t chunk_source_index) override;

    // Delegate-specific methods
    bool is_tablet_owner(int64_t tablet_id) const;
    const std::unordered_map<int64_t, TNetworkAddress>& get_tablet_ownership() const { 
        return _tablet_ownership; 
    }

protected:
    void attach_chunk_source(int32_t source_index) override;
    void detach_chunk_source(int32_t source_index) override;
    bool has_shared_chunk_source() const override;
    ChunkPtr get_chunk_from_buffer() override;
    size_t num_buffered_chunks() const override;
    size_t buffer_size() const override;
    size_t buffer_capacity() const override;
    size_t buffer_memory_usage() const override;
    size_t default_buffer_capacity() const override;
    ChunkBufferTokenPtr pin_chunk(int num_chunks) override;
    bool is_buffer_full() const override;
    void set_buffer_finished() override;

private:
    DelegateScanContextPtr _ctx;
    std::unordered_map<int64_t, TNetworkAddress> _tablet_ownership; // Maps tablet IDs to their owner BEs
    bool _is_shared_storage;
};

class DelegateScanOperatorFactory final : public ScanOperatorFactory {
public:
    DelegateScanOperatorFactory(int32_t id, ScanNode* scan_node, DelegateScanContextFactoryPtr ctx_factory);
    ~DelegateScanOperatorFactory() override = default;

    Status do_prepare(RuntimeState* state) override;
    void do_close(RuntimeState* state) override;
    OperatorPtr do_create(int32_t dop, int32_t driver_sequence) override;

private:
    DelegateScanContextFactoryPtr _ctx_factory;
};

} // namespace starrocks::pipeline 