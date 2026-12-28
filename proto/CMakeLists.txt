# Generated protobuf and gRPC code for the coordinator API.
# Include as "epochflow/v1/epochflow.pb.h" and "epochflow/v1/epochflow.grpc.pb.h".
add_library(epochflow_proto STATIC epochflow/v1/epochflow.proto)
target_link_libraries(epochflow_proto PUBLIC protobuf::libprotobuf gRPC::grpc++)
target_include_directories(epochflow_proto PUBLIC ${CMAKE_CURRENT_BINARY_DIR})

protobuf_generate(TARGET epochflow_proto LANGUAGE cpp
  IMPORT_DIRS ${CMAKE_CURRENT_SOURCE_DIR}
  PROTOC_OUT_DIR ${CMAKE_CURRENT_BINARY_DIR})
protobuf_generate(TARGET epochflow_proto LANGUAGE grpc
  GENERATE_EXTENSIONS .grpc.pb.h .grpc.pb.cc
  PLUGIN "protoc-gen-grpc=$<TARGET_FILE:gRPC::grpc_cpp_plugin>"
  IMPORT_DIRS ${CMAKE_CURRENT_SOURCE_DIR}
  PROTOC_OUT_DIR ${CMAKE_CURRENT_BINARY_DIR})

# Private protocol between the worker and its task processes (ADR 0011).
# Protobuf only: epochflow-task must not link gRPC.
# Include as "epochflow/task/v1/task.pb.h".
add_library(epochflow_task_proto STATIC epochflow/task/v1/task.proto)
target_link_libraries(epochflow_task_proto PUBLIC protobuf::libprotobuf)
target_include_directories(epochflow_task_proto PUBLIC ${CMAKE_CURRENT_BINARY_DIR})

protobuf_generate(TARGET epochflow_task_proto LANGUAGE cpp
  IMPORT_DIRS ${CMAKE_CURRENT_SOURCE_DIR}
  PROTOC_OUT_DIR ${CMAKE_CURRENT_BINARY_DIR})
