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

#include "common/status.h"
#include "gen_cpp/InternalService_types.h"
#include "gen_cpp/Types_types.h"

namespace starrocks {

class RuntimeState;

// Utility class for making fragment execution RPC calls to remote BEs
// Shared between DelegateScanNode (traditional execution) and 
// DelegateExchangeSourceOperator (pipeline execution)
class FragmentRpcClient {
public:
    // Make a remote exec_plan_fragment RPC call to the specified BE
    // This starts fragment execution on the target BE and returns immediately
    // The actual data will flow back via DataStreamSender -> DataStreamRecvr
    static Status exec_plan_fragment(const TNetworkAddress& be_addr,
                                   const TExecPlanFragmentParams& fragment_params,
                                   RuntimeState* state);
};

} // namespace starrocks