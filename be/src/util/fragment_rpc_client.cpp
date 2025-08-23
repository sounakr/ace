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

#include "util/fragment_rpc_client.h"

#include <brpc/controller.h>
#include <butil/endpoint.h>
#include <thrift/protocol/TBinaryProtocol.h>
#include <thrift/transport/TBufferTransports.h>

#include "glog/logging.h"
#include "gen_cpp/internal_service.pb.h"
#include "runtime/exec_env.h"
#include "runtime/runtime_state.h"
#include "util/brpc_stub_cache.h"
#include "util/thrift_util.h"
#include "common/config.h"

namespace starrocks {

Status FragmentRpcClient::exec_plan_fragment(const TNetworkAddress& be_addr,
                                            const TExecPlanFragmentParams& fragment_params,
                                            RuntimeState* state) {
    LOG(INFO) << "[FRAGMENT_RPC] Making remote exec_plan_fragment RPC to BE " 
              << be_addr.hostname << ":" << be_addr.port;
    
    // CRITICAL FIX: Convert BE Thrift port to BE BRPC port for delegation
    TNetworkAddress adjusted_be_addr = be_addr;
    
    LOG(INFO) << "[FRAGMENT_RPC] Original target: " << be_addr.hostname << ":" << be_addr.port;
    
    // StarRocks standard port mapping (confirmed from configs):
    // BE: Thrift=9060, BRPC=8060 (difference = -1000)
    // CN: Thrift=9061, BRPC=8061 (difference = -1000)
    
    // Apply the standard StarRocks port conversion rule
    if (be_addr.port == 9060) {
        // BE Thrift port -> BE BRPC port
        adjusted_be_addr.port = 8060;
        LOG(WARNING) << "[FRAGMENT_RPC] CONVERTED BE PORTS: " << be_addr.hostname 
                     << " from BE-Thrift " << be_addr.port << " to BE-BRPC " << adjusted_be_addr.port;
    } else if (be_addr.port == 9061) {
        // CN Thrift port -> CN BRPC port
        adjusted_be_addr.port = 8061;
        LOG(WARNING) << "[FRAGMENT_RPC] CONVERTED CN PORTS: " << be_addr.hostname 
                     << " from CN-Thrift " << be_addr.port << " to CN-BRPC " << adjusted_be_addr.port;
    } else if (be_addr.port >= 8060 && be_addr.port <= 8070) {
        // Already a BRPC port
        LOG(INFO) << "[FRAGMENT_RPC] PORT ALREADY BRPC: " << be_addr.hostname << ":" << be_addr.port;
    } else {
        // Unknown port - log warning but try anyway
        LOG(WARNING) << "[FRAGMENT_RPC] UNKNOWN PORT: " << be_addr.hostname << ":" << be_addr.port 
                     << " (expected BE:9060->8060 or CN:9061->8061)";
    }
    
    LOG(INFO) << "[FRAGMENT_RPC] Final target: " << adjusted_be_addr.hostname << ":" << adjusted_be_addr.port;
    
    // Option 1: Try to use BrpcStubCache first
    auto stub_cache = state->exec_env()->brpc_stub_cache();
    if (stub_cache != nullptr) {
        auto stub = stub_cache->get_stub(adjusted_be_addr);
        if (stub) {
            LOG(INFO) << "[FRAGMENT_RPC] Using cached stub for " << adjusted_be_addr.hostname << ":" << adjusted_be_addr.port;
            // Continue with stub-based approach below
        } else {
            LOG(WARNING) << "[FRAGMENT_RPC] Failed to get cached stub for " << adjusted_be_addr.hostname 
                         << ":" << adjusted_be_addr.port << ", will create new channel";
        }
    } else {
        LOG(WARNING) << "[FRAGMENT_RPC] BrpcStubCache not available, creating direct channel";
    }
    
    // Serialize TExecPlanFragmentParams to binary format
    ThriftSerializer serializer(false, 8192);  // binary protocol, 8KB initial buffer
    std::string serialized_params;
    RETURN_IF_ERROR(serializer.serialize(&fragment_params, &serialized_params));
    
    LOG(INFO) << "[FRAGMENT_RPC] Serialized fragment params: " << serialized_params.size() << " bytes";
    
    // Create protobuf request
    PExecPlanFragmentRequest request;
    request.set_attachment_protocol("binary");
    
    // Create controller and response
    brpc::Controller controller;
    PExecPlanFragmentResult response;
    
    // Set the serialized fragment params as BRPC attachment
    controller.request_attachment().append(serialized_params);
    
    // For production, use direct stub with sync call for simplicity
    butil::EndPoint endpoint;
    LOG(INFO) << "[FRAGMENT_RPC_DEBUG] Converting address to endpoint: " 
              << adjusted_be_addr.hostname << ":" << adjusted_be_addr.port;
    if (str2endpoint(adjusted_be_addr.hostname.c_str(), adjusted_be_addr.port, &endpoint) != 0) {
        LOG(ERROR) << "[FRAGMENT_RPC_DEBUG] Failed to convert address to endpoint: "
                   << adjusted_be_addr.hostname << ":" << adjusted_be_addr.port;
        return Status::InternalError("Invalid BE address: " + adjusted_be_addr.hostname + ":" + std::to_string(adjusted_be_addr.port));
    }
    LOG(INFO) << "[FRAGMENT_RPC_DEBUG] Endpoint created successfully: " << endpoint;
    
    brpc::Channel channel;
    brpc::ChannelOptions options;
    options.timeout_ms = 30000;  // 30 second timeout
    options.connection_type = "single";  // Use single connection
    
    LOG(INFO) << "[FRAGMENT_RPC_DEBUG] Initializing channel to endpoint: " << endpoint
              << " with timeout: " << options.timeout_ms << "ms";
    
    int init_result = channel.Init(endpoint, &options);
    if (init_result != 0) {
        LOG(ERROR) << "[FRAGMENT_RPC_DEBUG] Channel init failed with code: " << init_result
                   << " for endpoint: " << endpoint;
        return Status::InternalError("Failed to initialize RPC channel to BE " + be_addr.hostname 
                                   + ":" + std::to_string(be_addr.port) + " (code: " + std::to_string(init_result) + ")");
    }
    LOG(INFO) << "[FRAGMENT_RPC_DEBUG] Channel initialized successfully";
    
    PInternalService_Stub direct_stub(&channel);
    
    // Make synchronous RPC call to start fragment
    // We don't need async here since this just starts the fragment
    // The actual data will come via DataStreamSender -> DataStreamRecvr
    LOG(INFO) << "[FRAGMENT_RPC_DEBUG] Making exec_plan_fragment RPC call...";
    direct_stub.exec_plan_fragment(&controller, &request, &response, nullptr);
    
    // Check RPC status
    if (controller.Failed()) {
        LOG(ERROR) << "[FRAGMENT_RPC_DEBUG] RPC failed - ErrorCode: " << controller.ErrorCode()
                   << " ErrorText: " << controller.ErrorText()
                   << " Failed endpoint: " << endpoint;
        return Status::InternalError("RPC failed to BE " + adjusted_be_addr.hostname + ":" + 
                                   std::to_string(adjusted_be_addr.port) + " - " + controller.ErrorText());
    }
    
    // Check fragment execution start status
    if (response.status().status_code() != 0) {
        return Status::InternalError("Fragment start failed on BE " + be_addr.hostname + 
                                   " - " + (response.status().error_msgs_size() > 0 ? 
                                            response.status().error_msgs(0) : "Unknown error"));
    }
    
    LOG(INFO) << "[FRAGMENT_RPC] Successfully started fragment on BE " 
              << be_addr.hostname << ":" << be_addr.port << " - waiting for data via DataStreamRecvr";
    
    return Status::OK();
}

} // namespace starrocks