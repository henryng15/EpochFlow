include(GoogleTest)

# Discover tests when CTest runs, not at build time, so wrappers such as
# `setarch -R` (needed by ThreadSanitizer, see docs/testing.md) also apply to
# discovery.
set(CMAKE_GTEST_DISCOVER_TESTS_DISCOVERY_MODE PRE_TEST)

# Unit tests: no external services. CTest label "unit".
add_executable(epochflow_unit_tests
  unit/channel_test.cpp
  unit/dependency_smoke_test.cpp
  unit/faults_test.cpp
  unit/flags_test.cpp
  unit/frame_test.cpp
  unit/fs_blob_store_test.cpp
  unit/job_state_test.cpp
  unit/in_memory_job_store_test.cpp
  unit/ipc_work_source_test.cpp
  unit/lease_keeper_test.cpp
  unit/local_runner_test.cpp
  unit/reclaimer_test.cpp
  unit/sha256_test.cpp
  unit/supervisor_test.cpp
  unit/task_binary_test.cpp
  unit/tasks_test.cpp
  unit/train_checkpoint_test.cpp
  unit/train_test.cpp
  unit/worker_test.cpp
  contract/job_store_contract.cpp
)
target_include_directories(epochflow_unit_tests PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
target_compile_definitions(epochflow_unit_tests PRIVATE
  EPOCHFLOW_SOURCE_DIR="${PROJECT_SOURCE_DIR}"
  EPOCHFLOW_TASK_BIN="$<TARGET_FILE:epochflow-task>"
  EPOCHFLOW_KEEP_DUMPABLE_LIB="$<TARGET_FILE:epochflow_keep_dumpable>"
  EPOCHFLOW_FIXTURE_TASK_BIN="$<TARGET_FILE:epochflow_fixture_task>")
# Stands in for epochflow-task where a supervisor test needs it to misbehave.
add_executable(epochflow_fixture_task support/fixture_task.cpp)
target_link_libraries(epochflow_fixture_task PRIVATE epochflow_ipc)
# Preloaded into epochflow-task by one test. Not instrumented under TSan.
add_library(epochflow_keep_dumpable MODULE support/keep_dumpable.cpp)
target_compile_options(epochflow_keep_dumpable PRIVATE -fno-sanitize=all)
target_link_libraries(epochflow_keep_dumpable PRIVATE ${CMAKE_DL_LIBS})
add_dependencies(epochflow_unit_tests epochflow-task epochflow_keep_dumpable
  epochflow_fixture_task)
target_link_libraries(epochflow_unit_tests PRIVATE
  epochflow epochflow_blob epochflow_ipc epochflow_supervisor gRPC::grpc++ protobuf::libprotobuf PkgConfig::PQXX GTest::gtest_main)
gtest_discover_tests(epochflow_unit_tests PROPERTIES LABELS unit)

# epochflow-task must not load any gRPC library (ADR 0011).
add_test(NAME unit.task_links_no_grpc
  COMMAND sh -c "libs=$(ldd \"$1\") && ! echo \"$libs\" | grep -E 'libgrpc|libgpr'" sh
          $<TARGET_FILE:epochflow-task>)
set_tests_properties(unit.task_links_no_grpc PROPERTIES LABELS unit)
# Nor contain gRPC code linked statically. The main symbol shows nm saw symbols.
add_test(NAME unit.task_has_no_grpc_symbols
  COMMAND sh -c "syms=$(nm -C \"$1\") && echo \"$syms\" | grep -q ' T main$' && ! echo \"$syms\" | grep -i grpc" sh
          $<TARGET_FILE:epochflow-task>)
set_tests_properties(unit.task_has_no_grpc_symbols PROPERTIES LABELS unit)

# Integration tests: need PostgreSQL via EPOCHFLOW_DSN, skipped otherwise.
# CTest label "db".
add_executable(epochflow_integration_tests
  integration/postgres_smoke_test.cpp
  integration/pg_job_store_test.cpp
  integration/coordinator_artifacts_test.cpp
  integration/blob_gc_pg_test.cpp
  contract/job_store_contract.cpp
)
target_include_directories(epochflow_integration_tests PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
target_compile_definitions(epochflow_integration_tests PRIVATE
  EPOCHFLOW_SOURCE_DIR="${PROJECT_SOURCE_DIR}"
  EPOCHFLOW_COORDINATOR_BIN="$<TARGET_FILE:epochflow-coordinator>")
target_link_libraries(epochflow_integration_tests PRIVATE
  epochflow_pg epochflow_rpc GTest::gtest_main)
add_dependencies(epochflow_integration_tests epochflow-coordinator)
gtest_discover_tests(epochflow_integration_tests PROPERTIES LABELS db)

# gRPC tests: coordinator, client, and workers over loopback. No external
# services. CTest label "grpc".
add_executable(epochflow_grpc_tests
  grpc/coordinator_grpc_test.cpp
  grpc/distributed_test.cpp
  grpc/blob_gc_test.cpp
)
target_include_directories(epochflow_grpc_tests PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
target_compile_definitions(epochflow_grpc_tests PRIVATE
  EPOCHFLOW_WORKER_BIN="$<TARGET_FILE:epochflow-worker>")
target_link_libraries(epochflow_grpc_tests PRIVATE epochflow_rpc GTest::gtest_main)
add_dependencies(epochflow_grpc_tests epochflow-worker)
gtest_discover_tests(epochflow_grpc_tests PROPERTIES LABELS grpc)

# End-to-end: real coordinator and worker processes, including SIGKILL of a
# worker mid-job. CTest label "e2e".
add_test(NAME e2e.smoke
  COMMAND bash ${CMAKE_CURRENT_SOURCE_DIR}/e2e/smoke_test.sh ${PROJECT_BINARY_DIR}/bin)
set_tests_properties(e2e.smoke PROPERTIES LABELS e2e TIMEOUT 120)
add_test(NAME e2e.smoke_process
  COMMAND bash ${CMAKE_CURRENT_SOURCE_DIR}/e2e/smoke_test.sh ${PROJECT_BINARY_DIR}/bin
    --isolation=process)
set_tests_properties(e2e.smoke_process PROPERTIES LABELS e2e TIMEOUT 120)

# The task binary replaced under a running worker.
add_test(NAME e2e.task_binary_replaced_with_incompatible_version
  COMMAND bash ${CMAKE_CURRENT_SOURCE_DIR}/e2e/task_binary_replaced_test.sh ${PROJECT_BINARY_DIR}/bin
    $<TARGET_FILE:epochflow_fixture_task>)
set_tests_properties(e2e.task_binary_replaced_with_incompatible_version
  PROPERTIES LABELS e2e TIMEOUT 120)

# The first and later termination signals, both isolation modes.
add_test(NAME e2e.second_signal
  COMMAND bash ${CMAKE_CURRENT_SOURCE_DIR}/e2e/second_signal_test.sh ${PROJECT_BINARY_DIR}/bin
    $<TARGET_FILE:epochflow_fixture_task>)
set_tests_properties(e2e.second_signal PROPERTIES LABELS e2e TIMEOUT 120)

# Coordinator restart against PostgreSQL. Needs EPOCHFLOW_DSN and psql; the
# script exits 77 (reported as skipped) without them. CTest labels "e2e", "db".
add_test(NAME e2e.restart
  COMMAND bash ${CMAKE_CURRENT_SOURCE_DIR}/e2e/restart_test.sh ${PROJECT_BINARY_DIR}/bin)
set_tests_properties(e2e.restart PROPERTIES LABELS "e2e;db" TIMEOUT 120 SKIP_RETURN_CODE 77)
add_test(NAME e2e.restart_process
  COMMAND bash ${CMAKE_CURRENT_SOURCE_DIR}/e2e/restart_test.sh ${PROJECT_BINARY_DIR}/bin
    --isolation=process)
set_tests_properties(e2e.restart_process PROPERTIES
  LABELS "e2e;db" TIMEOUT 120 SKIP_RETURN_CODE 77)

# SIGKILL of a train worker after a checkpoint: another worker resumes and gets
# the digest of an uninterrupted run. Same prerequisites as e2e.restart.
add_test(NAME e2e.checkpoint_resume
  COMMAND bash ${CMAKE_CURRENT_SOURCE_DIR}/e2e/checkpoint_resume_test.sh ${PROJECT_BINARY_DIR}/bin)
set_tests_properties(e2e.checkpoint_resume PROPERTIES
  LABELS "e2e;db" TIMEOUT 120 SKIP_RETURN_CODE 77)

# Fault injection with real processes and PostgreSQL (Python standard library
# unittest). Exits 77 (skipped) without EPOCHFLOW_DSN or psql. Labels "faults",
# "db".
# The same scenarios with --isolation=process are a second test.
add_test(NAME faults COMMAND python3 ${CMAKE_CURRENT_SOURCE_DIR}/faults/test_faults.py
  FaultScenarios CheckpointFaultScenarios)
add_test(NAME faults.process COMMAND python3 ${CMAKE_CURRENT_SOURCE_DIR}/faults/test_faults.py
  ProcessFaultScenarios ProcessCheckpointFaultScenarios)
set_tests_properties(faults faults.process PROPERTIES
  LABELS "faults;db" TIMEOUT 300 SKIP_RETURN_CODE 77
  ENVIRONMENT "EPOCHFLOW_BIN=${PROJECT_BINARY_DIR}/bin;EPOCHFLOW_FIXTURE_TASK=$<TARGET_FILE:epochflow_fixture_task>")

# Small chaos benchmark in both modes; fails unless the EpochFlow run completes
# every job with no duplicate effect and no invariant violation. Skipped
# without EPOCHFLOW_DSN. Labels "bench", "db".
add_test(NAME bench.smoke
  COMMAND sh -c "[ -n \"$EPOCHFLOW_DSN\" ] || exit 77; exec python3 '${PROJECT_SOURCE_DIR}/scripts/bench.py' --bin '${PROJECT_BINARY_DIR}/bin' --dsn \"$EPOCHFLOW_DSN\" --mode compare --jobs 60 --chaos-interval-ms 300 --check")
set_tests_properties(bench.smoke PROPERTIES LABELS "bench;db" TIMEOUT 300 SKIP_RETURN_CODE 77)

# Benchmark matrix: plan, resume, and aggregation logic (no database), then a
# one-seed matrix end to end. Labels "bench" (and "db" for the end-to-end run).
add_test(NAME bench.matrix_logic
  COMMAND python3 "${CMAKE_CURRENT_SOURCE_DIR}/bench/test_bench_matrix.py")
set_tests_properties(bench.matrix_logic PROPERTIES LABELS "bench")
add_test(NAME bench.matrix_smoke
  COMMAND sh -c "[ -n \"$EPOCHFLOW_DSN\" ] || exit 77; out='${CMAKE_CURRENT_BINARY_DIR}/bench-matrix-smoke'; rm -rf \"$out\" && python3 '${PROJECT_SOURCE_DIR}/scripts/bench_matrix.py' run --bin '${PROJECT_BINARY_DIR}/bin' --dsn \"$EPOCHFLOW_DSN\" --out \"$out\" --seeds 1 --workers 2 --jobs 30 --allow-debug --quiet-host-cores 1000 && python3 '${PROJECT_SOURCE_DIR}/scripts/bench_matrix.py' aggregate --out \"$out\" && grep -q '| 2 | 30 | epochflow | 1 | 0 | 0 | 0 | 0 | 0 |' \"$out/summary.md\"")
set_tests_properties(bench.matrix_smoke PROPERTIES LABELS "bench;db" TIMEOUT 300 SKIP_RETURN_CODE 77)
add_test(NAME bench.matrix_smoke_process
  COMMAND sh -c "[ -n \"$EPOCHFLOW_DSN\" ] || exit 77; out='${CMAKE_CURRENT_BINARY_DIR}/bench-matrix-smoke-process'; rm -rf \"$out\" && python3 '${PROJECT_SOURCE_DIR}/scripts/bench_matrix.py' run --bin '${PROJECT_BINARY_DIR}/bin' --dsn \"$EPOCHFLOW_DSN\" --out \"$out\" --seeds 1 --workers 2 --jobs 200 --allow-debug --quiet-host-cores 1000 --isolation=process && python3 '${PROJECT_SOURCE_DIR}/scripts/bench_matrix.py' aggregate --out \"$out\" && grep -q '| 2 | 200 | epochflow | 1 | 0 | 0 | 0 | 0 | 0 |' \"$out/summary.md\" && python3 -c 'import json,sys; sys.exit(not sum(json.loads(l)[\"task_kills\"] for l in open(sys.argv[1])))' \"$out/raw.jsonl\"")
set_tests_properties(bench.matrix_smoke_process PROPERTIES LABELS "bench;db" TIMEOUT 300 SKIP_RETURN_CODE 77)

# Capacity benchmark: parsing, plan, and aggregation logic (no database), then
# a short run against PostgreSQL and the in-memory store. The grep requires
# every run to complete and the PostgreSQL ones to pass the correctness checks.
add_test(NAME bench.capacity_logic
  COMMAND python3 "${CMAKE_CURRENT_SOURCE_DIR}/bench/test_bench_capacity.py")
set_tests_properties(bench.capacity_logic PROPERTIES LABELS "bench")
# Stage 0 figures: scales and SVG output from fixture rows and the committed data.
add_test(NAME bench.plot_stage0
  COMMAND python3 "${CMAKE_CURRENT_SOURCE_DIR}/bench/test_plot_stage0.py")
set_tests_properties(bench.plot_stage0 PROPERTIES LABELS "bench")
add_test(NAME bench.capacity_smoke
  COMMAND sh -c "[ -n \"$EPOCHFLOW_DSN\" ] || exit 77; out='${CMAKE_CURRENT_BINARY_DIR}/bench-capacity-smoke'; rm -rf \"$out\" && python3 '${PROJECT_SOURCE_DIR}/scripts/bench_capacity.py' run --config \"dev=${PROJECT_BINARY_DIR}/bin,$EPOCHFLOW_DSN\" --config 'mem=${PROJECT_BINARY_DIR}/bin,memory' --tasks echo,payment --workers 2 --pool 2 --reps 1 --warmup-s 1 --measure-s 2 --backlog 3000 --allow-debug --quiet-host-cores 1000 --out \"$out\" && python3 '${PROJECT_SOURCE_DIR}/scripts/bench_capacity.py' aggregate --out \"$out\" && for row in 'dev | echo | 1 | 1 | 0 | 0' 'dev | payment | 1 | 1 | 0 | 0' 'mem | echo | 1 | 1 | 0' 'mem | payment | 1 | 1 | 0'; do grep -q \"| $row |\" \"$out/summary.md\" || exit 1; done")
set_tests_properties(bench.capacity_smoke PROPERTIES LABELS "bench;db" TIMEOUT 300 SKIP_RETURN_CODE 77)

# Phase A benchmark harness: plan, resume, parsing, and verdict logic (no
# database), then every experiment in its smoke size. The greps require every
# planned run to complete (none errored or missing) and every E-A4 check to pass.
add_test(NAME bench.phase_a_logic
  COMMAND python3 "${CMAKE_CURRENT_SOURCE_DIR}/bench/test_bench_phase_a.py")
set_tests_properties(bench.phase_a_logic PROPERTIES LABELS "bench")
add_test(NAME bench.phase_a_smoke
  COMMAND sh -c "[ -n \"$EPOCHFLOW_DSN\" ] || exit 77; out='${CMAKE_CURRENT_BINARY_DIR}/bench-phase-a-smoke'; rm -rf \"$out\" && python3 '${PROJECT_SOURCE_DIR}/scripts/bench_phase_a.py' run --experiment all --bin '${PROJECT_BINARY_DIR}/bin' --baseline-bin '${PROJECT_BINARY_DIR}/bin' --baseline-checker '${PROJECT_SOURCE_DIR}/scripts/check-invariants.sql' --dsn \"$EPOCHFLOW_DSN\" --out \"$out\" --smoke --allow-debug --quiet-host-cores 1000 && for n in 0 1 2 3 4; do grep -Eq \"\\(e-a$n/summary.md\\) \\| ([1-9][0-9]*) \\| \\1 \\| [0-9]+ \\| 0 \\| 0 \\|\" \"$out/summary.md\" && test -s \"$out/e-a$n/raw.jsonl\" || exit 1; done && ! grep -q '\"passed\": false' \"$out/e-a4/raw.jsonl\"")
set_tests_properties(bench.phase_a_smoke PROPERTIES LABELS "bench;db" TIMEOUT 600 SKIP_RETURN_CODE 77)

# Phase B benchmark harness: plan, resume, aggregation, and verdict logic (no
# database), then every experiment in its smoke size. The greps require every
# planned run to complete (none errored or missing), and no run to miss an
# outcome or fail a check; jobs a chaos run fails are results, not failures.
add_test(NAME bench.phase_b_logic
  COMMAND python3 "${CMAKE_CURRENT_SOURCE_DIR}/bench/test_bench_phase_b.py")
set_tests_properties(bench.phase_b_logic PROPERTIES LABELS "bench")
add_test(NAME bench.phase_b_smoke
  COMMAND sh -c "[ -n \"$EPOCHFLOW_DSN\" ] || exit 77; out='${CMAKE_CURRENT_BINARY_DIR}/bench-phase-b-smoke'; rm -rf \"$out\" && python3 '${PROJECT_SOURCE_DIR}/scripts/bench_phase_b.py' run --experiment all --bin '${PROJECT_BINARY_DIR}/bin' --baseline-bin '${PROJECT_BINARY_DIR}/bin' --baseline-checker '${PROJECT_SOURCE_DIR}/scripts/check-invariants.sql' --fixture-task '$<TARGET_FILE:epochflow_fixture_task>' --dsn \"$EPOCHFLOW_DSN\" --out \"$out\" --smoke --allow-debug --quiet-host-cores 1000 && for e in 0 1 2a 2b 2c 3 4 5 6 6-chaos; do grep -Eq \"\\(e-b$e/summary.md\\) \\| ([1-9][0-9]*) \\| \\1 \\| [0-9]+ \\| 0 \\| 0 \\|\" \"$out/summary.md\" && test -s \"$out/e-b$e/raw.jsonl\" || exit 1; done && ! grep -q '\"passed\": false' \"$out\"/e-b[0-5]*/raw.jsonl \"$out/e-b6/raw.jsonl\" && ! grep -q '\"timed_out\": true' \"$out/e-b6-chaos/raw.jsonl\"")
set_tests_properties(bench.phase_b_smoke PROPERTIES LABELS "bench;db" TIMEOUT 900 SKIP_RETURN_CODE 77)
