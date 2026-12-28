# Core library shared by the runner, coordinator, worker, and tests.
add_library(epochflow STATIC
  common/flags.cpp
  common/log.cpp
  common/signals.cpp
  coordinator/reclaimer.cpp
  core/job.cpp
  core/job_state.cpp
  store/in_memory_job_store.cpp
  worker/lease_keeper.cpp
  worker/external_provider.cpp
  worker/faults.cpp
  worker/tasks.cpp
  worker/train.cpp
  worker/train_checkpoint.cpp
  worker/worker.cpp
  runner/local_runner.cpp
)
target_include_directories(epochflow PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(epochflow PUBLIC Threads::Threads)
# The train task hashes its final state (worker/train.cpp).
target_link_libraries(epochflow PRIVATE epochflow_blob)
# The same payload must give the same digest: no fused multiply-add (and no
# fast-math anywhere).
set_source_files_properties(worker/train.cpp PROPERTIES COMPILE_OPTIONS "-ffp-contract=off")

# Artifact store: SHA-256 naming and verification (libcrypto, ADR 0007). Kept
# apart so that OpenSSL is linked only through this library.
add_library(epochflow_blob STATIC
  blob/sha256.cpp blob/fs_blob_store.cpp
)
target_include_directories(epochflow_blob PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(epochflow_blob PUBLIC OpenSSL::Crypto)

# Task IPC (ADR 0011): framing and the task's side of the channel. No gRPC.
add_library(epochflow_ipc STATIC
  ipc/channel.cpp
  ipc/frame.cpp
  ipc/ipc_work_source.cpp
  ipc/task_process.cpp
)
target_link_libraries(epochflow_ipc PUBLIC epochflow epochflow_task_proto)

# Process isolation (ADR 0010): the worker's side of a task process. No gRPC.
add_library(epochflow_supervisor STATIC
  worker/supervisor.cpp
  worker/task_spawn.cpp
)
target_link_libraries(epochflow_supervisor PUBLIC epochflow epochflow_blob epochflow_ipc)

# gRPC layer: coordinator server, client, and protocol conversion. Kept apart
# from the core library so core code and its unit tests do not depend on gRPC.
add_library(epochflow_rpc STATIC
  client/coordinator_client.cpp
  coordinator/blob_gc.cpp
  coordinator/gc_gate.cpp
  coordinator/coordinator.cpp
  coordinator/coordinator_service.cpp
  rpc/convert.cpp
)
target_link_libraries(epochflow_rpc PUBLIC epochflow epochflow_blob epochflow_proto)

# PostgreSQL store. Migrations in sql/migrations/NNNN_name.sql are embedded into
# the library at configure time; editing or adding one re-runs CMake.
file(GLOB EPOCHFLOW_MIGRATION_FILES CONFIGURE_DEPENDS
  ${PROJECT_SOURCE_DIR}/sql/migrations/*.sql)
list(SORT EPOCHFLOW_MIGRATION_FILES)
set(EPOCHFLOW_MIGRATION_ENTRIES "")
foreach(migration IN LISTS EPOCHFLOW_MIGRATION_FILES)
  get_filename_component(migration_name ${migration} NAME_WE)
  if(NOT migration_name MATCHES "^([0-9]+)_[a-z0-9_]+$")
    message(FATAL_ERROR "migration ${migration} must be named NNNN_name.sql")
  endif()
  math(EXPR migration_version "${CMAKE_MATCH_1}")
  file(READ ${migration} migration_sql)
  if(migration_sql MATCHES "\\)__sql__")
    message(FATAL_ERROR "${migration} contains the raw-string delimiter )__sql__")
  endif()
  string(APPEND EPOCHFLOW_MIGRATION_ENTRIES
    "      {${migration_version}, \"${migration_name}\", R\"__sql__(${migration_sql})__sql__\"},\n")
endforeach()
configure_file(store/embedded_migrations.cpp.in
  ${CMAKE_CURRENT_BINARY_DIR}/embedded_migrations.cpp @ONLY)

add_library(epochflow_pg STATIC
  coordinator/artifact_store.cpp
  store/migrations.cpp
  store/pg_artifact_lock.cpp
  store/pg_connection_pool.cpp
  store/pg_job_store.cpp
  ${CMAKE_CURRENT_BINARY_DIR}/embedded_migrations.cpp
)
target_link_libraries(epochflow_pg PUBLIC epochflow epochflow_blob PkgConfig::PQXX)
