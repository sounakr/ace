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

#include "exec/pipeline/scan/chunk_source.h"
#include "runtime/runtime_state.h"
#include "runtime/data_stream_recvr.h"

namespace starrocks {
class DelegateScanNode;
}

namespace starrocks::pipeline {

class DelegateScanOperator;
class DelegateScanContext;

class DelegateChunkSource final : public ChunkSource {
public:
    DelegateChunkSource(DelegateScanOperator* op, RuntimeProfile* runtime_profile, MorselPtr&& morsel,
                       DelegateScanNode* scan_node, DelegateScanContext* scan_ctx);
    ~DelegateChunkSource() override = default;

    Status prepare(RuntimeState* state) override;
    void close(RuntimeState* state) override;

private:
    Status _read_chunk(RuntimeState* state, ChunkPtr* chunk) override;
    Status _init_delegation_receiver(RuntimeState* state);
    Status _collect_chunk_from_bes(RuntimeState* state, ChunkPtr* chunk);
    Status _handle_delegation_errors();

    DelegateScanOperator* _delegate_op;
    DelegateScanNode* _scan_node;
    DelegateScanContext* _scan_ctx;
    bool _is_shared_storage;
    bool _delegation_initiated = false;
    std::shared_ptr<DataStreamRecvr> _result_receiver;
};

} // namespace starrocks::pipeline 