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

#include "exec/pipeline/source_operator.h"
#include "gen_cpp/InternalService_types.h"
#include "gen_cpp/Types_types.h"
#include "gen_cpp/internal_service.pb.h"
#include "runtime/descriptors.h"
#include "runtime/data_stream_recvr.h"
#include "util/brpc_stub_cache.h"
#include "util/internal_service_recoverable_stub.h"

namespace starrocks::pipeline {

// DelegateExchangeSourceOperator handles CN-driven BE delegation in pipeline execution
// It follows the ExchangeNode pattern for bulk data collection from remote BEs
class DelegateExchangeSourceOperator final : public SourceOperator {
public:
    DelegateExchangeSourceOperator(OperatorFactory* factory, int32_t id, int32_t plan_node_id, 
                                  int32_t driver_sequence, int32_t num_senders,
                                  const RowDescriptor& row_desc,
                                  const std::map<int64_t, TNetworkAddress>& tablet_to_be_map,
                                  const TExecPlanFragmentParams& wrapped_fragment_params,
                                  const std::map<std::string, int64_t>& be_hostname_to_backend_id);
    
    ~DelegateExchangeSourceOperator() override = default;

    Status prepare(RuntimeState* state) override;

    bool has_output() const override;
    bool is_finished() const override;
    
    Status set_finished(RuntimeState* state) override;
    
    StatusOr<ChunkPtr> pull_chunk(RuntimeState* state) override;

private:
    Status _prepare_delegation(RuntimeState* state);
    Status _execute_delegation(RuntimeState* state);
    Status _send_fragment_to_be_brpc(const TNetworkAddress& brpc_addr, 
                                    const std::vector<int64_t>& tablet_ids,
                                    int backend_num,
                                    RuntimeState* state);
    int _extract_backend_id_for_be(const TNetworkAddress& be_addr, 
                                  const std::vector<int64_t>& tablet_ids);
    Status _filter_scan_ranges_for_be(TExecPlanFragmentParams& fragment_params,
                                     const std::vector<int64_t>& tablet_ids);
    Status _configure_result_destination(TExecPlanFragmentParams& fragment_params, RuntimeState* state);

    // Configuration
    const int32_t _plan_node_id;
    const int32_t _num_senders;
    const RowDescriptor _row_desc;
    
    // Delegation metadata
    std::map<int64_t, TNetworkAddress> _tablet_to_be_map;
    std::map<TNetworkAddress, std::vector<int64_t>> _be_to_tablets;
    TExecPlanFragmentParams _wrapped_fragment_params;
    
    // FE-assigned backend_id mapping: hostname -> backend_id
    std::map<std::string, int64_t> _be_hostname_to_backend_id;
    
    // Result collection infrastructure (similar to ExchangeNode)
    std::shared_ptr<DataStreamRecvr> _stream_recvr;
    std::unique_ptr<Chunk> _input_chunk;
    
    // BRPC infrastructure for proper BE communication (following DataStreamSender pattern)
    BrpcStubCache* _brpc_stub_cache = nullptr;
    
    // State management
    std::atomic<bool> _is_finished{false};
    std::atomic<bool> _delegation_executed{false};
};

class DelegateExchangeSourceOperatorFactory final : public SourceOperatorFactory {
public:
    DelegateExchangeSourceOperatorFactory(int32_t id, int32_t plan_node_id, int32_t num_senders,
                                         const RowDescriptor& row_desc,
                                         const std::map<int64_t, TNetworkAddress>& tablet_to_be_map,
                                         const TExecPlanFragmentParams& wrapped_fragment_params,
                                         const std::map<std::string, int64_t>& be_hostname_to_backend_id);
    
    ~DelegateExchangeSourceOperatorFactory() override = default;

    OperatorPtr create(int32_t degree_of_parallelism, int32_t driver_sequence) override;
    
    // CRITICAL: Override adaptive_initial_state to enable immediate driver instantiation
    // Following the same pattern as ExchangeSourceOperator and ScanOperator
    SourceOperatorFactory::AdaptiveState adaptive_initial_state() const override { 
        return AdaptiveState::ACTIVE; 
    }

private:
    const int32_t _plan_node_id;
    const int32_t _num_senders;
    const RowDescriptor _row_desc;
    const std::map<int64_t, TNetworkAddress> _tablet_to_be_map;
    const TExecPlanFragmentParams _wrapped_fragment_params;
    const std::map<std::string, int64_t> _be_hostname_to_backend_id;
};

} // namespace starrocks::pipeline