//
// Created by Yi Lu on 7/24/18.
//

#pragma once

#include <glog/logging.h>

#include <algorithm>
#include <boost/algorithm/string.hpp>
#include <chrono>
#include <memory>
#ifdef XTRA_RECOVERY_FAULT_INJECT
#include <csignal>
#include <fstream>
#endif
#include <thread>
#include <vector>

#include "common/CXLMemory.h"
#include "common/CXLTransport.h"
#include "common/CXL_EBR.h"
#include "common/CoordDir.h"
#include "common/LockfreeQueue.h"
#include "common/MPSCRingBuffer.h"
#include "common/Message.h"
#include "common/Socket.h"
#include "core/ControlMessage.h"
#include "core/Dispatcher.h"
#include "core/HostRecovery.h"
#include "core/Macros.h"
#include "core/Worker.h"
#include "core/factory/WorkerFactory.h"
#include "protocol/Pasha/MigrationManager.h"

namespace star {
#ifdef XTRA_RECOVERY_FAULT_INJECT
// Test binaries record transaction buffers independently of the WAL and
// export the shared rows at two quiescent points for an external replay.
struct RecoveryTest {
  std::string directory, scenario;
  std::ofstream trace;
  std::atomic<uint64_t> *commits = nullptr;
  uint64_t keys = 0, host = 0;
  HostRecovery::Clock::time_point inject_at;
  std::atomic<bool> pause{false}, paused{false}, workers_stopped{false};
  bool selected = false;
  bool is_tpcc = false;
  size_t remaining = 0;

  template <class Context>
  void init(const Context &context, std::atomic<uint64_t> &total) {
    commits = &total;
    CHECK_EQ(context.worker_num, 1) << "Fault tests use one trace writer per host";
    CHECK(std::getenv("XTRA_AUDIT_DIR") && std::getenv("XTRA_FAULT"));
    directory = std::getenv("XTRA_AUDIT_DIR");
    scenario = std::getenv("XTRA_FAULT");
    host = context.host_id;
    if constexpr (std::is_same_v<Context, ycsb::Context>) {
      keys = context.keysPerPartition;
    } else if constexpr (std::is_same_v<Context, smallbank::Context>) {
      keys = context.accountsPerPartition;
    } else {
      is_tpcc = true;
    }
    trace.open(directory + "/trace-" + std::to_string(host) + ".bin", std::ios::binary);
    CHECK(trace);
  }

  void start() {
    inject_at = HostRecovery::Clock::now() + std::chrono::milliseconds(1500);
    LOG(INFO) << "XTRA_TEST_START host=" << host << " at_ns=" << recovery_time_ns();
  }

  static void write_row(std::ostream &stream, uint64_t table, uint64_t key, uint64_t slot,
                        uint64_t version, const void *value, uint64_t size) {
    uint64_t header[] = {table, key, slot, version, size};
    stream.write(reinterpret_cast<const char *>(header), sizeof(header));
    stream.write(static_cast<const char *>(value), size);
  }

  void snapshot(const RecoveryTables &tables, const std::string &name) {
    CHECK(global_coord_dir->verifyAllSlotsReleased());
    std::ofstream file(directory + "/" + name + ".bin", std::ios::binary);
    const uint64_t capacity = global_coord_dir->capacity();
    file.write(reinterpret_cast<const char *>(&capacity), sizeof(capacity));
    for (size_t i = 0; i < capacity; ++i) {
      auto word = global_coord_dir->slot_at(i)->word.load();
      file.write(reinterpret_cast<const char *>(&word), sizeof(word));
    }
    auto capture = [&](size_t table, size_t partition, const void *key, uint64_t expected) {
      auto size = tables.schemas[table].value_size;
      uint64_t plain_key, word;
      auto *row = tables.lookup(table, partition, key, plain_key);
      cxl_invalidate_range_before_read(row, sizeof(*row) + size);
      CHECK_EQ(expected, plain_key);
      CHECK(row->is_valid_for(plain_key));
      auto slot = global_coord_dir->get_slot(row, word);
      write_row(file, table, plain_key, global_coord_dir->get_slot_index(slot),
                CoordSlot::getVersion(word), row->data, size);
    };
    if (is_tpcc) {
      for (int32_t w = 1; w <= static_cast<int32_t>(tables.partitions); ++w) {
        auto save = [&](size_t table, const auto &key) {
          capture(table, w - 1, &key, key.get_plain_key());
        };
        save(tpcc::warehouse::tableID, tpcc::warehouse::key(w));
        for (int32_t d = 1; d <= DISTRICT_PER_WAREHOUSE; ++d) {
          save(tpcc::district::tableID, tpcc::district::key(w, d));
          for (int32_t c = 1; c <= CUSTOMER_PER_DISTRICT; ++c) {
            save(tpcc::customer::tableID, tpcc::customer::key(w, d, c));
          }
        }
        for (int32_t i = 1; i <= STOCK_PER_WAREHOUSE; ++i) {
          save(tpcc::stock::tableID, tpcc::stock::key(w, i));
        }
      }
    } else {
      for (size_t table = 0; table < tables.schemas.size(); ++table) {
        for (uint64_t key = 0; key < keys * tables.partitions; ++key) {
          capture(table, key / keys, &key, key);
        }
      }
    }
    file.close();
    CHECK(file);
    LOG(INFO) << "XTRA_SNAPSHOT name=" << name << " host=" << host << " locks=0";
  }

  void finish(HostRecovery &recovery) {
    LOG(INFO) << "XTRA_TEST_STOP host=" << host << " commits=" << commits->load();
    trace.close();
    CHECK(trace);
    auto &control = *recovery.control;
    control.done[host].store(true);
    for (size_t i = 0; i < control.hosts; ++i) {
      if (!control.done[i].load() && control.state[i].load() != HostRecoveryControl::Recovered) {
        return;
      }
    }
    if (!control.snapshot_taken.exchange(true)) {
      snapshot(recovery.tables, "final");
    }
  }

  [[noreturn]] void crash(const char *point) {
    dprintf(STDERR_FILENO, "XTRA_FAULT host=%lu point=%s at_ns=%lu commits=%lu\n", host,
            point, recovery_time_ns(), commits->load());
    kill(getpid(), SIGKILL);
    std::abort();
  }

  void record(XTRATransaction &txn, uint64_t kind) {
    uint64_t count = 0;
    for (auto &item : txn.readSet) {
      count += item.get_write_lock_bit() != 0;
    }
    uint64_t header[] = {recovery_time_ns(), kind, count};
    trace.write(reinterpret_cast<const char *>(header), sizeof(header));
    for (auto &item : txn.readSet) {
      if (item.get_write_lock_bit()) {
        auto id = item.get_table_id();
        auto *table = xtra_global_helper->get_cxl_table(id, item.get_partition_id());
        uint64_t word;
        auto slot = global_coord_dir->get_slot(item.get_cached_cxl_row(), word);
        write_row(trace, id, table->get_plain_key(item.get_key()),
                  global_coord_dir->get_slot_index(slot),
                  CoordSlot::getVersion(item.get_meta_word()) + 1, item.get_value(),
                  table->value_size());
      }
    }
    trace.flush();
    CHECK(trace);
  }
};

inline RecoveryTest recovery_test;

inline void recovery_test_before_transaction() {
  if (recovery_test.pause.load()) {
    recovery_test.paused.store(true);
    while (recovery_test.pause.load()) {
      std::this_thread::yield();
    }
  }
  // Bound the volume of full-value traces in fault tests.
  std::this_thread::sleep_for(std::chrono::microseconds(100));
}

inline void recovery_test_event(RecoveryEvent event, XTRATransaction &txn) {
  auto &test = recovery_test;
  if (!test.trace.is_open()) {
    return;
  }
  if (event == RecoveryEvent::Committed) {
    test.record(txn, 0);
    return;
  }
  if (event == RecoveryEvent::Locked) {
    test.selected = false;
    if (test.host != 0 || HostRecovery::Clock::now() < test.inject_at) {
      return;
    }
    size_t owners = 0, writes = 0;
    for (auto &item : txn.readSet) {
      owners += item.get_coord_slot_owner_bit() != 0;
      writes += item.get_write_lock_bit() != 0;
    }
    test.selected = test.scenario == "collision_stress" ? writes > owners : owners >= 2;
    if (test.scenario == "mid_unlock") {
      test.selected = owners >= 3 && owners == writes;
      test.remaining = owners;
    }
  }
  if (!test.selected) {
    return;
  }
  if (event == RecoveryEvent::Locked && test.scenario == "txn_locked") {
    test.record(txn, 2);
    test.crash("txn_locked");
  }
  if (event == RecoveryEvent::Published && test.is_tpcc) {
    std::vector<CXLWALLogger::RedoRecord> records;
    CHECK(txn.get_cxl_logger()->read_frame(records));
    CHECK_EQ(records.size(), 8u);
    CHECK_EQ(txn.readSet.size(), 4u);
    CHECK_EQ(txn.insertSet.size(), 4u);
    for (size_t i = 0; i < txn.insertSet.size(); ++i) {
      CHECK_EQ(records[i].header.type, 0u);
      CHECK_EQ(records[i].header.table, txn.readSet[i].get_table_id());
      CHECK(xtra_global_helper->is_table_in_cxl(records[i].header.table));
      const auto &h = records[4 + i].header;
      CHECK_EQ(h.type, 1u);
      CHECK_EQ(h.table, txn.insertSet[i].get_table_id());
      CHECK(!xtra_global_helper->is_table_in_cxl(h.table));
    }
    LOG(INFO) << "XTRA_TEST_WAL shared=4 private_inserts=4";
  }
  if (event == RecoveryEvent::Published && test.scenario != "mid_unlock") {
    test.record(txn, 1);
    test.crash("wal_published");
  }
  // Leave one slot held. Survivors can update any of the earlier rows.
  if (event == RecoveryEvent::Unlocked && test.scenario == "mid_unlock" &&
      --test.remaining == 1) {
    test.record(txn, 1);
    test.crash("mid_unlock");
  }
}

inline void recovery_test_after_unlock(HostRecoveryControl &control, size_t slot, size_t rows) {
  auto &test = recovery_test;
  if (test.scenario == "cascade_recoverer" && !control.recovery_unlocked.exchange(true)) {
    // Stop this recoverer's own worker between transactions so the second
    // failure isolates partial replay of the original failed worker.
    test.pause.store(true);
    while (!test.paused.load()) {
      if (test.workers_stopped.load()) {
        test.pause.store(false);
        return;
      }
      std::this_thread::yield();
    }
    LOG(INFO) << "XTRA_PARTIAL_REDO slot=" << slot << " rows=" << rows
              << " generation=" << (control.recovery_lock.load() >> 8);
    test.crash("recovery_unlocked");
  }
}
#endif

inline bool warmed_up = false;
class Host {
 public:
  template <class Database, class Context>
  Host(std::size_t id, Database &db, Context &context)
      : id(id), host_num(context.peers.size()), peers(context.peers), context(context) {
    // init flags
    workerStopFlag.store(false);
    ioStopFlag.store(false);

    if (context.host_recovery) {
      CHECK_LT(id, host_num);
      CHECK_LE(host_num, HostRecoveryControl::kMaxHosts);
      CHECK_GT(context.worker_num, 0);
      CHECK_LE(context.worker_num, CXL_EBR::max_thread_num);
      CHECK_GE(context.hw_cc_budget, sizeof(CoordSlot));
      if constexpr (std::is_same_v<Context, ycsb::Context>) {
        if (context.workloadType != ycsb::YCSBWorkloadType::RMW) {
          LOG(ERROR) << "Host recovery requires a static index. Use --query=rmw.";
          std::exit(EXIT_FAILURE);
        }
        recovery.tables.add<ycsb::ycsb>();
      } else if constexpr (std::is_same_v<Context, smallbank::Context>) {
        recovery.tables.add<smallbank::savings>();
        recovery.tables.add<smallbank::checking>();
      } else if constexpr (std::is_same_v<Context, tpcc::Context>) {
        CHECK(context.workloadType != tpcc::TPCCWorkloadType::TEST)
            << "Use a TPC-C workload with host recovery";
        CHECK(context.pre_migrate == "None" || context.pre_migrate == "NonPart")
            << "TPC-C recovery requires fixed shared indexes. Use --pre_migrate=NonPart.";
        recovery.tables.add<tpcc::warehouse>();
        recovery.tables.add<tpcc::district>();
        recovery.tables.add<tpcc::customer>();
        recovery.tables.add<tpcc::stock>();
      } else {
        LOG(ERROR) << "Host recovery supports YCSB RMW, SmallBank and TPC-C";
        std::exit(EXIT_FAILURE);
      }
    }

    // init cxlalloc
    cxl_memory.init(context);
    cxl_memory.init_cxlalloc_for_given_thread(context.worker_num + 1, 0, context.host_num,
                                              context.host_id);

    // init CXL transport
    initCXLTransport();

    // init CXL EBR
    initCXLEBR();

    // Initialize XTRA's Coordination and Shadow Directories.
    initCXLCoordDir();

    // init logger
    initLogger();

    // init workers
    LOG(INFO) << "Host initializes " << context.worker_num << " workers.";
    workers = WorkerFactory::create_workers(id, db, context, workerStopFlag);

    if (context.host_recovery) {
      for (size_t t = 0; t < db.get_table_num_per_partition(); ++t) {
        CHECK_EQ(xtra_global_helper->is_table_in_cxl(t), recovery.tables.is_shared(t))
            << "Unexpected placement for table " << t;
      }
      initHostRecovery();
#ifdef XTRA_RECOVERY_FAULT_INJECT
      recovery_test.init(context, db.global_total_commit);
#endif
      return;
    }

    // init sockets vector
    inSockets.resize(context.io_thread_num);
    outSockets.resize(context.io_thread_num);

    for (auto i = 0u; i < context.io_thread_num; i++) {
      inSockets[i].resize(peers.size());
      outSockets[i].resize(peers.size());
    }
  }

  ~Host() = default;

  void sendMessage(Message *message, Socket &dest_socket) {
    auto dest_node_id = message->get_dest_node_id();
    DCHECK(message->get_message_length() == message->data.length());

    dest_socket.write_n_bytes(message->get_raw_ptr(), message->get_message_length());
  }

  void measure_round_trip() {
    auto init_message = [](Message *message, std::size_t host_id, std::size_t dest_node_id) {
      message->set_source_node_id(host_id);
      message->set_dest_node_id(dest_node_id);
      message->set_worker_id(0);
    };
    Percentile<uint64_t> round_trip_latency;
    if (id == 0) {
      int i = 0;
      BufferedReader reader(inSockets[0][1]);
      while (i < 1000) {
        ++i;
        auto r_start = std::chrono::steady_clock::now();
        // LOG(INFO) << "Message " << i << " to";
        auto message = std::make_unique<Message>();
        init_message(message.get(), 0, 1);
        ControlMessageFactory::new_statistics_message(*message, id, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
        sendMessage(message.get(), outSockets[0][1]);
        while (true) {
          auto message = reader.next_message();
          if (message == nullptr) {
            std::this_thread::yield();
            continue;
          }
          break;
        }
        auto ltc = std::chrono::duration_cast<std::chrono::microseconds>(
                       std::chrono::steady_clock::now() - r_start)
                       .count();
        round_trip_latency.add(ltc);
        // LOG(INFO) << "Message " << i << " back";
      }
      LOG(INFO) << "round_trip_latency " << round_trip_latency.nth(50) << " (50th) "
                << round_trip_latency.nth(75) << " (75th) " << round_trip_latency.nth(95)
                << " (95th) " << round_trip_latency.nth(95) << " (99th) ";
    } else if (id == 1) {
      BufferedReader reader(inSockets[0][0]);
      int i = 0;
      while (i < 1000) {
        while (true) {
          auto message = reader.next_message();
          if (message == nullptr) {
            std::this_thread::yield();
            continue;
          }
          break;
        }
        auto message = std::make_unique<Message>();
        init_message(message.get(), 1, 0);
        ControlMessageFactory::new_statistics_message(*message, id, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
        sendMessage(message.get(), outSockets[0][0]);
        ++i;
      }
    }
    // exit(0);
  }
  void initHostRecovery() {
    recovery.host = id;
    recovery.tables.attach(context.partition_num);
    const auto root = CXLMemory::cxl_host_recovery_root_index;
    if (id == 0) {
      auto *mem = cxl_memory.cxlalloc_malloc_wrapper(sizeof(HostRecoveryControl),
                                                     CXLMemory::MISC_ALLOCATION);
      recovery.control = new (mem) HostRecoveryControl(host_num, context.worker_num);
      cxl_writeback_range(mem, sizeof(HostRecoveryControl));
      CXLMemory::commit_shared_data_initialization(root, mem);
    } else {
      void *mem;
      CXLMemory::wait_and_retrieve_cxl_shared_data(root, &mem);
      recovery.control = static_cast<HostRecoveryControl *>(mem);
      CHECK_EQ(recovery.control->hosts, host_num);
      CHECK_EQ(recovery.control->workers, context.worker_num);
    }
  }

  void startRecovery() {
    auto &control = *recovery.control;
    auto wait_for_all = [&](HostRecoveryControl::State target) {
      for (size_t i = 0; i < host_num; ++i) {
        while (control.state[i].load() < target) {
          std::this_thread::yield();
        }
      }
    };
    control.state[id].store(HostRecoveryControl::Ready);
    wait_for_all(HostRecoveryControl::Ready);
    if (id == 0) {
#ifdef XTRA_RECOVERY_FAULT_INJECT
      recovery_test.snapshot(recovery.tables, "initial");
#else
      CHECK(global_coord_dir->verifyAllSlotsReleased());
#endif
    }
    control.state[id].store(HostRecoveryControl::Alive);
    wait_for_all(HostRecoveryControl::Alive);
#ifdef XTRA_RECOVERY_FAULT_INJECT
    recovery_test.start();
#endif
  }

  static void drain_recovery(HostRecovery &recovery) {
    auto &control = *recovery.control;
    auto fenced = [](const auto &state) { return state.load() == HostRecoveryControl::Fenced; };
    for (;;) {
      recovery.poll();
      if (std::none_of(control.state, control.state + control.hosts, fenced)) {
        return;
      }
      // A peer owns recovery. Retry in case that peer is fenced during replay.
      std::this_thread::sleep_for(std::chrono::microseconds(100));
    }
  }

  void start() {
    std::thread recovery_thread;
    if (context.host_recovery) {
      startRecovery();
      recovery_thread = std::thread([this] {
        do {
          recovery.poll();
          std::this_thread::sleep_for(std::chrono::milliseconds(10));
        } while (!ioStopFlag.load());
        drain_recovery(recovery);
      });
    }

    // XTRA transactions access shared rows directly. Recovery mode also
    // exchanges control messages through shared memory.
    const size_t dispatchers = context.host_recovery ? 0 : context.io_thread_num;
    // init dispatcher vector
    iDispatchers.resize(dispatchers);
    oDispatchers.resize(dispatchers);

    // measure_round_trip();

    // start dispatcher threads
    std::vector<std::thread> iDispatcherThreads, oDispatcherThreads;

    for (auto i = 0u; i < dispatchers; i++) {
      iDispatchers[i] = std::make_unique<IncomingDispatcher>(
          id, i, context.io_thread_num, inSockets[i], cxl_ringbuffers, workers, in_queue,
          out_to_in_queue, ioStopFlag, context);
      oDispatchers[i] =
          std::make_unique<OutgoingDispatcher>(id, i, context.io_thread_num, outSockets[i], workers,
                                               out_queue, out_to_in_queue, ioStopFlag, context);

      // the input thread is always needed
      iDispatcherThreads.emplace_back(&IncomingDispatcher::start, iDispatchers[i].get());
      if (context.protocol != "XTRA") {
        pin_thread_to_core(iDispatcherThreads[i]);
      }

      // but the output thread is optional
      if (context.use_output_thread == true) {
        oDispatcherThreads.emplace_back(&OutgoingDispatcher::start, oDispatchers[i].get());
        if (context.protocol != "XTRA") {
          pin_thread_to_core(oDispatcherThreads[i]);
        }
      } else {
        CHECK(context.use_cxl_transport == true);
      }
    }

    std::vector<std::thread> logger_threads;
    if (context.log_path != "" && context.wal_group_commit_time != 0) {
      logger_threads.emplace_back(
          &PashaGroupCommitLogger::start,
          reinterpret_cast<PashaGroupCommitLogger *>(context.master_logger));
      pin_thread_to_core(logger_threads[0]);
    }

    std::vector<std::thread> threads;

    LOG(INFO) << "Host starts to run " << workers.size() << " workers.";

    for (auto i = 0u; i < workers.size(); i++) {
      threads.emplace_back(&Worker::start, workers[i].get());

      if (i != workers.size() - 1) {
        pin_thread_to_core(threads[i]);
      }
    }

    // run timeToRun seconds
    auto timeToRun = context.time_to_run, warmup = context.time_to_warmup, cooldown = 0;
    auto startTime = std::chrono::steady_clock::now();

    uint64_t total_commit = 0, total_abort_no_retry = 0, total_abort_lock = 0,
             total_abort_read_validation = 0, total_local = 0, total_si_in_serializable = 0,
             total_network_size = 0, total_local_access = 0, total_local_cxl_access = 0,
             total_remote_access = 0, total_remote_access_with_req = 0, total_data_move_in = 0,
             total_data_move_out = 0;
    // Distributed transaction and perfect hit totals
    uint64_t total_dist_txn = 0, total_perfect_hit_txn = 0;
    // Distributed transaction latency breakdown totals (in microseconds)
    uint64_t total_dist_txn_latency = 0, total_dist_txn_remote_work_time = 0;
    int count = 0;

    do {
      std::this_thread::sleep_for(std::chrono::seconds(1));

      uint64_t n_commit = 0, n_abort_no_retry = 0, n_abort_lock = 0, n_abort_read_validation = 0,
               n_local = 0, n_si_in_serializable = 0, n_network_size = 0;
      uint64_t total_persistence_latency = 0;
      uint64_t total_txn_latency = 0;
      uint64_t total_queued_lock_latency = 0;
      uint64_t total_active_txns = 0;
      uint64_t total_lock_latency = 0;
      uint64_t n_failed_read_lock = 0, n_failed_write_lock = 0, n_failed_no_cmd = 0,
               n_failed_cmd_not_ready = 0;
      uint64_t n_local_access = 0, n_local_cxl_access = 0, n_remote_access = 0,
               n_remote_access_with_req = 0;
      uint64_t n_data_move_in = 0, n_data_move_out = 0;
      // Per-window distributed txn and perfect hit stats
      uint64_t n_dist_txn = 0, n_perfect_hit_txn = 0;
      // Per-window distributed txn latency breakdown
      uint64_t n_dist_txn_latency = 0, n_dist_txn_remote_work_time = 0;
      for (auto i = 0u; i < workers.size(); i++) {
        n_failed_read_lock += workers[i]->n_failed_read_lock;
        workers[i]->n_failed_read_lock.store(0);

        n_failed_write_lock += workers[i]->n_failed_write_lock;
        workers[i]->n_failed_write_lock.store(0);

        n_failed_no_cmd += workers[i]->n_failed_no_cmd;
        workers[i]->n_failed_no_cmd.store(0);

        n_failed_cmd_not_ready += workers[i]->n_failed_cmd_not_ready;
        workers[i]->n_failed_cmd_not_ready.store(0);

        n_commit += workers[i]->n_commit.load();
        workers[i]->n_commit.store(0);

        n_abort_no_retry += workers[i]->n_abort_no_retry.load();
        workers[i]->n_abort_no_retry.store(0);

        n_abort_lock += workers[i]->n_abort_lock.load();
        workers[i]->n_abort_lock.store(0);

        n_abort_read_validation += workers[i]->n_abort_read_validation.load();
        workers[i]->n_abort_read_validation.store(0);

        n_local += workers[i]->n_local.load();
        workers[i]->n_local.store(0);

        n_si_in_serializable += workers[i]->n_si_in_serializable.load();
        workers[i]->n_si_in_serializable.store(0);

        n_network_size += workers[i]->n_network_size.load();
        workers[i]->n_network_size.store(0);

        total_persistence_latency += workers[i]->last_window_persistence_latency.load();
        total_txn_latency += workers[i]->last_window_txn_latency.load();
        total_queued_lock_latency += workers[i]->last_window_queued_lock_req_latency.load();
        total_lock_latency += workers[i]->last_window_lock_req_latency.load();
        total_active_txns += workers[i]->last_window_active_txns.load();

        n_local_access += workers[i]->n_local_access.load();
        workers[i]->n_local_access.store(0);

        n_local_cxl_access += workers[i]->n_local_cxl_access.load();
        workers[i]->n_local_cxl_access.store(0);

        n_remote_access += workers[i]->n_remote_access.load();
        workers[i]->n_remote_access.store(0);

        n_remote_access_with_req += workers[i]->n_remote_access_with_req.load();
        workers[i]->n_remote_access_with_req.store(0);

        // Collect distributed txn and perfect hit statistics
        n_dist_txn += workers[i]->n_dist_txn.load();
        workers[i]->n_dist_txn.store(0);

        n_perfect_hit_txn += workers[i]->n_perfect_hit_txn.load();
        workers[i]->n_perfect_hit_txn.store(0);

        // Collect distributed txn latency breakdown statistics
        n_dist_txn_latency += workers[i]->total_dist_txn_latency.load();
        workers[i]->total_dist_txn_latency.store(0);

        n_dist_txn_remote_work_time += workers[i]->total_dist_txn_remote_work_time.load();
        workers[i]->total_dist_txn_remote_work_time.store(0);
      }

      n_data_move_out += num_data_move_out;
      n_data_move_in += num_data_move_in;
      num_data_move_out.store(0);
      num_data_move_in.store(0);

      // Calculate share hit ratio for this window (using existing stats: share_hit = remote_access - remote_access_with_req)
      uint64_t n_share_hit = n_remote_access - n_remote_access_with_req;
      double share_hit_ratio = (n_remote_access > 0)
                                   ? 100.0 * n_share_hit / n_remote_access
                                   : 0.0;
      // Calculate perfect hit ratio for this window (based on distributed_transaction flag)
      double perfect_hit_ratio = (n_dist_txn > 0)
                                     ? 100.0 * n_perfect_hit_txn / n_dist_txn
                                     : 0.0;
      // Calculate remote work ratio for this window
      double remote_work_ratio = (n_dist_txn_latency > 0)
                                     ? 100.0 * n_dist_txn_remote_work_time / n_dist_txn_latency
                                     : 0.0;

      LOG(INFO) << "commit: " << n_commit
                << " abort: " << n_abort_no_retry + n_abort_lock + n_abort_read_validation << " ("
                << n_abort_no_retry << "/" << n_abort_lock << "/" << n_abort_read_validation
                << "), persistence latency " << total_persistence_latency / (workers.size() - 1)
                << ", txn latency " << total_txn_latency / (workers.size() - 1)
                << ", queued lock latency " << total_queued_lock_latency / (workers.size() - 1)
                << ", lock latency " << total_lock_latency / (workers.size() - 1)
                << ", active_txns " << total_active_txns / (workers.size() - 1)
                << ", n_failed_read_lock " << n_failed_read_lock << ", n_failed_write_lock "
                << n_failed_write_lock << ", n_failed_cmd_not_ready " << n_failed_cmd_not_ready
                << ", n_failed_no_cmd " << n_failed_no_cmd << ", network size: " << n_network_size
                << ", avg network size: " << 1.0 * n_network_size / n_commit
                << ", si_in_serializable: " << n_si_in_serializable << " "
                << 100.0 * n_si_in_serializable / n_commit << " %"
                << ", local: " << 100.0 * n_local / n_commit << " %"
                << ", local_access: " << n_local_access
                << ", local_cxl_access: " << n_local_cxl_access << " ("
                << 100.0 * n_local_cxl_access / n_local_access << "%)"
                << ", remote_access: " << n_remote_access
                << ", share_hit: " << n_share_hit << ", share_miss: " << n_remote_access_with_req
                << ", share_hit_ratio: " << share_hit_ratio << "%"
                << ", dist_txn: " << n_dist_txn << ", perfect_hit: " << n_perfect_hit_txn
                << ", perfect_hit_ratio: " << perfect_hit_ratio << "%"
                << ", remote_work_ratio: " << remote_work_ratio << "%"
                << ", data_move_in: " << n_data_move_in << ", data_move_out: " << n_data_move_out;
      count++;
      if (count > warmup && count <= timeToRun - cooldown) {
        warmed_up = true;
        total_commit += n_commit;
        total_abort_no_retry += n_abort_no_retry;
        total_abort_lock += n_abort_lock;
        total_abort_read_validation += n_abort_read_validation;
        total_local += n_local;
        total_si_in_serializable += n_si_in_serializable;
        total_network_size += n_network_size;
        total_local_access += n_local_access;
        total_local_cxl_access += n_local_cxl_access;
        total_remote_access += n_remote_access;
        total_remote_access_with_req += n_remote_access_with_req;
        total_data_move_in += n_data_move_in;
        total_data_move_out += n_data_move_out;
        // Accumulate distributed txn and perfect hit stats
        total_dist_txn += n_dist_txn;
        total_perfect_hit_txn += n_perfect_hit_txn;
        // Accumulate distributed txn latency breakdown stats
        total_dist_txn_latency += n_dist_txn_latency;
        total_dist_txn_remote_work_time += n_dist_txn_remote_work_time;
      }

    } while (std::chrono::duration_cast<std::chrono::seconds>(std::chrono::steady_clock::now() -
                                                              startTime)
                 .count() < timeToRun);

    count = timeToRun - warmup - cooldown;
    double abort_rate = (total_abort_lock) / (total_commit + total_abort_lock + 0.0);
    // Calculate total share hit ratio (using existing stats)
    uint64_t total_share_hit = total_remote_access - total_remote_access_with_req;
    double total_share_hit_ratio = (total_remote_access > 0)
                                       ? 100.0 * total_share_hit / total_remote_access
                                       : 0.0;
    // Calculate total perfect hit ratio (based on distributed_transaction flag)
    double total_perfect_hit_ratio = (total_dist_txn > 0)
                                         ? 100.0 * total_perfect_hit_txn / total_dist_txn
                                         : 0.0;
    // Calculate total remote work ratio in distributed transactions
    double total_remote_work_ratio = (total_dist_txn_latency > 0)
                                         ? 100.0 * total_dist_txn_remote_work_time / total_dist_txn_latency
                                         : 0.0;

    LOG(INFO) << "average commit: " << 1.0 * total_commit / count << " abort: "
              << 1.0 * (total_abort_no_retry + total_abort_lock + total_abort_read_validation) /
                     count
              << " (" << 1.0 * total_abort_no_retry / count << "/" << 1.0 * total_abort_lock / count
              << "/" << 1.0 * total_abort_read_validation / count << "), abort_rate: " << abort_rate
              << ", network size: " << total_network_size
              << ", avg network size: " << 1.0 * total_network_size / total_commit
              << ", si_in_serializable: " << total_si_in_serializable << " "
              << 100.0 * total_si_in_serializable / total_commit << " %"
              << ", local: " << 100.0 * total_local / total_commit << " %"
              << ", local_access: " << total_local_access
              << ", local_cxl_access: " << total_local_cxl_access << " ("
              << 100.0 * total_local_cxl_access / total_local_access << "%)"
              << ", remote_access: " << total_remote_access
              << ", share_hit: " << total_share_hit << ", share_miss: " << total_remote_access_with_req
              << ", share_hit_ratio: " << total_share_hit_ratio << "%"
              << ", dist_txn: " << total_dist_txn << ", perfect_hit: " << total_perfect_hit_txn
              << ", perfect_hit_ratio: " << total_perfect_hit_ratio << "%"
              << ", remote_work_ratio: " << total_remote_work_ratio << "%"
              << ", data_move_in: " << total_data_move_in
              << ", data_move_out: " << total_data_move_out;

    workerStopFlag.store(true);

    for (auto &thread : threads) {
      thread.join();
    }

    for (auto &worker : workers) {
      worker->onExit();
    }

    if (context.host_recovery) {
#ifdef XTRA_RECOVERY_FAULT_INJECT
      recovery_test.workers_stopped.store(true);
#endif
      ioStopFlag.store(true);
      recovery_thread.join();
#ifdef XTRA_RECOVERY_FAULT_INJECT
      recovery_test.finish(recovery);
#endif
      LOG(INFO) << "Host exits.";
      return;
    }

    // Collect latency stats from all workers on this host
    // Note: workers.size()-1 because the last worker is the manager
    uint64_t host_latency_50 = 0, host_latency_99 = 0;
    uint64_t host_dist_latency_50 = 0, host_dist_latency_99 = 0;
    uint64_t host_local_latency_50 = 0, host_local_latency_99 = 0;
    std::size_t num_executors = workers.size() - 1;  // exclude manager
    for (auto i = 0u; i < num_executors; i++) {
      host_latency_50 += workers[i]->final_latency_50.load();
      host_latency_99 += workers[i]->final_latency_99.load();
      host_dist_latency_50 += workers[i]->final_dist_latency_50.load();
      host_dist_latency_99 += workers[i]->final_dist_latency_99.load();
      host_local_latency_50 += workers[i]->final_local_latency_50.load();
      host_local_latency_99 += workers[i]->final_local_latency_99.load();
    }
    // Average across workers on this host
    if (num_executors > 0) {
      host_latency_50 /= num_executors;
      host_latency_99 /= num_executors;
      host_dist_latency_50 /= num_executors;
      host_dist_latency_99 /= num_executors;
      host_local_latency_50 /= num_executors;
      host_local_latency_99 /= num_executors;
    }

    // print CXL memory usage
    cxl_memory.print_stats();

    // print software cache-coherence stats
    if (scc_manager != nullptr)
      scc_manager->print_stats();

    // gather throughput
    gather_and_print(1.0 * total_commit / count, cxl_memory.get_stats(CXLMemory::INDEX_USAGE),
                     cxl_memory.get_stats(CXLMemory::METADATA_USAGE),
                     cxl_memory.get_stats(CXLMemory::DATA_USAGE),
                     cxl_memory.get_stats(CXLMemory::TRANSPORT_USAGE),
                     cxl_memory.get_stats(CXLMemory::MISC_USAGE),
                     cxl_memory.get_stats(CXLMemory::TOTAL_HW_CC_USAGE),
                     total_dist_txn, total_perfect_hit_txn,
                     total_remote_access, total_remote_access_with_req,
                     total_dist_txn_latency, total_dist_txn_remote_work_time,
                     host_latency_50, host_latency_99,
                     host_dist_latency_50, host_dist_latency_99,
                     host_local_latency_50, host_local_latency_99);

    // make sure all messages are sent
    std::this_thread::sleep_for(std::chrono::seconds(1));

    ioStopFlag.store(true);

    for (auto i = 0u; i < context.io_thread_num; i++) {
      iDispatcherThreads[i].join();
      if (context.use_output_thread == true) {
        oDispatcherThreads[i].join();
      } else {
        CHECK(context.use_cxl_transport == true);
      }
    }

    if (context.log_path != "" && context.wal_group_commit_time != 0) {
      logger_threads[0].join();
    }

    if (context.master_logger != nullptr) {
      context.master_logger->print_sync_stats();
    }

    // measure_round_trip();
    close_sockets();

    LOG(INFO) << "Host exits.";
  }

  void initCXLTransport() {
    int i = 0;
    void *tmp = NULL;

    if (id == 0) {
      cxl_ringbuffers = reinterpret_cast<MPSCRingBuffer *>(cxl_memory.cxlalloc_malloc_wrapper(
          sizeof(MPSCRingBuffer) * host_num, CXLMemory::TRANSPORT_ALLOCATION));
      for (i = 0; i < host_num; i++)
        new (&cxl_ringbuffers[i])
            MPSCRingBuffer(context.cxl_trans_entry_struct_size, context.cxl_trans_entry_num);
      cxl_transport = new CXLTransport(cxl_ringbuffers);
      CXLMemory::commit_shared_data_initialization(CXLMemory::cxl_transport_root_index,
                                                   cxl_ringbuffers);
      LOG(INFO) << "Host " << id << " initializes CXL transport metadata ("
                << host_num << " ringbuffers each with "
                << cxl_ringbuffers[0].get_entry_num() << " entries (each "
                << cxl_ringbuffers[0].get_entry_size() << " Bytes)";
    } else {
      CXLMemory::wait_and_retrieve_cxl_shared_data(CXLMemory::cxl_transport_root_index, &tmp);
      cxl_ringbuffers = reinterpret_cast<MPSCRingBuffer *>(tmp);
      cxl_transport = new CXLTransport(cxl_ringbuffers);
      LOG(INFO) << "Host " << id << " retrives CXL transport metadata (" << host_num
                << " ringbuffers each with " << cxl_ringbuffers[0].get_entry_num()
                << " entries (each " << cxl_ringbuffers[0].get_entry_size() << " Bytes)";
    }
  }

  void initCXLEBR() {
    void *tmp = NULL;

    if (id == 0) {
      // initialize global EBR metadata in CXL shared memory
      global_ebr_meta = reinterpret_cast<CXL_EBR *>(
          cxl_memory.cxlalloc_malloc_wrapper(sizeof(CXL_EBR), CXLMemory::MISC_ALLOCATION));
      CHECK_EQ(reinterpret_cast<uintptr_t>(global_ebr_meta) % alignof(CXL_EBR), 0u);
      new (global_ebr_meta) CXL_EBR(context.host_num, context.worker_num);
#if ENABLE_LAMPORT_FAST
      cxl_writeback_range(global_ebr_meta, sizeof(CXL_EBR));
#endif
      CXLMemory::commit_shared_data_initialization(CXLMemory::cxl_global_ebr_meta_root_index,
                                                   global_ebr_meta);
      LOG(INFO) << "created global CXL EBR metadata, vaddr: " << std::hex << global_ebr_meta
                << ", size: " << sizeof(CXL_EBR);
    } else {
      CXLMemory::wait_and_retrieve_cxl_shared_data(CXLMemory::cxl_global_ebr_meta_root_index, &tmp);
      global_ebr_meta = reinterpret_cast<CXL_EBR *>(tmp);
#if ENABLE_LAMPORT_FAST
      cxl_invalidate_range_before_read(global_ebr_meta, sizeof(CXL_EBR));
#endif
      LOG(INFO) << "retrieved global CXL EBR metadata, vaddr: " << std::hex << global_ebr_meta;
    }
  }

  void initCXLCoordDir() {
    if (context.protocol != "XTRA") {
      LOG(INFO) << "Coordination Directory initialization skipped (protocol: "
                << context.protocol << ")";
      return;
    }

    size_t coord_dir_capacity = context.hw_cc_budget / sizeof(star::CoordSlot);
    star::shadow_dir = new star::ShadowDir(coord_dir_capacity);
    LOG(INFO) << "Host " << id << " created process-local Shadow Directory, capacity: "
              << coord_dir_capacity << " entries (LOCAL DRAM)";

    void *tmp = NULL;
    if (id == 0) {
      void *coord_dir_mem = cxl_memory.cxlalloc_malloc_wrapper(sizeof(star::CoordDir), CXLMemory::MISC_ALLOCATION);

      star::global_coord_dir = new (coord_dir_mem) star::CoordDir(coord_dir_capacity, context.host_num);

      CXLMemory::commit_shared_data_initialization(CXLMemory::cxl_global_coord_dir_root_index,
                                                   star::global_coord_dir);
      LOG(INFO) << "Host " << id << " created shared Coordination Directory, capacity: "
                << coord_dir_capacity << " entries (" << context.hw_cc_budget / 1024 / 1024
                << " MB), vaddr: " << std::hex << star::global_coord_dir;
    } else {
      CXLMemory::wait_and_retrieve_cxl_shared_data(CXLMemory::cxl_global_coord_dir_root_index, &tmp);
      star::global_coord_dir = reinterpret_cast<star::CoordDir *>(tmp);
      LOG(INFO) << "Host " << id << " retrieved shared Coordination Directory, vaddr: "
                << std::hex << star::global_coord_dir;
    }
  }

  void initLogger() {
    if (context.log_path != "" && context.wal_group_commit_time != 0) {
      std::string redo_filename = context.log_path + "_group_commit.txt";
      std::string logger_type = "GroupCommit Logger";

      // init CXL global epoch (std::atomic<uint64_t>)
      std::atomic<uint64_t> *cxl_global_epoch = nullptr;
      if (context.host_id == 0) {
        cxl_global_epoch =
            reinterpret_cast<std::atomic<uint64_t> *>(cxl_memory.cxlalloc_malloc_wrapper(
                sizeof(std::atomic<uint64_t>), CXLMemory::MISC_ALLOCATION));
        CXLMemory::commit_shared_data_initialization(CXLMemory::cxl_global_logger_root_index,
                                                     cxl_global_epoch);
      } else {
        void *tmp = NULL;
        CXLMemory::wait_and_retrieve_cxl_shared_data(CXLMemory::cxl_global_logger_root_index, &tmp);
        cxl_global_epoch = reinterpret_cast<std::atomic<uint64_t> *>(tmp);
      }

      std::vector<star::LockfreeLogBufferQueue *> *log_buffer_queues =
          new std::vector<star::LockfreeLogBufferQueue *>();
      CHECK(log_buffer_queues != nullptr);

      for (auto i = 0; i < context.worker_num; i++) {
        star::LockfreeLogBufferQueue *log_buffer_queue = new star::LockfreeLogBufferQueue();
        log_buffer_queues->push_back(log_buffer_queue);
        context.slave_loggers.push_back(
            new star::PashaGroupCommitLoggerSlave(log_buffer_queue, cxl_global_epoch));
      }

      context.master_logger = new star::PashaGroupCommitLogger(
          redo_filename, log_buffer_queues, cxl_global_epoch, ioStopFlag,
          context.group_commit_batch_size, context.wal_group_commit_time,
          context.emulated_persist_latency);

      LOG(INFO) << "WAL Group Commiting to file [" << redo_filename << "]" << " using "
                << logger_type;
    } else {
      std::string logger_type;

      if (context.lotus_checkpoint == LotusCheckpointScheme::COW_OFF_CHECKPOINT_OFF_LOGGING_ON) {
        logger_type = "CXL WAL Logger";

        CXLWALLogger *cxl_global_logger = nullptr;
        if (context.host_id == 0) {
          cxl_global_logger = reinterpret_cast<CXLWALLogger *>(cxl_memory.cxlalloc_malloc_wrapper(
              sizeof(CXLWALLogger) * host_num * context.worker_num,
              CXLMemory::TRANSPORT_ALLOCATION));
          CXLMemory::commit_shared_data_initialization(CXLMemory::cxl_global_logger_root_index,
                                                       cxl_global_logger);
        } else {
          void *tmp = NULL;
          CXLMemory::wait_and_retrieve_cxl_shared_data(CXLMemory::cxl_global_logger_root_index,
                                                       &tmp);
          cxl_global_logger = reinterpret_cast<CXLWALLogger *>(tmp);
        }

        recovery.logs = cxl_global_logger;
        for (auto i = 0; i < context.worker_num; i++) {
          auto *cxl_logger = &cxl_global_logger[context.host_id * context.worker_num + i];
          new (cxl_logger) CXLWALLogger();
          context.slave_loggers.push_back(cxl_logger);
        }
      } else {
        logger_type = "Blackhole Logger";
        context.master_logger =
            new star::BlackholeLogger("nothing", context.emulated_persist_latency);
      }

      LOG(INFO) << "WAL Group Commiting off. Using " << logger_type;
    }
  }

  void connectToPeers() {
    // single node test mode
    if (context.host_recovery || peers.size() == 1) {
      return;
    }

    auto getAddressPort = [](const std::string &addressPort) {
      std::vector<std::string> result;
      boost::algorithm::split(result, addressPort, boost::is_any_of(":"));
      return result;
    };

    // start some listener threads

    std::vector<std::thread> listenerThreads;

    for (auto i = 0u; i < context.io_thread_num; i++) {
      listenerThreads.emplace_back(
          [id = this->id, peers = this->peers, &inSockets = this->inSockets[i], &getAddressPort,
           tcp_quick_ack = context.tcp_quick_ack,
           tcp_no_delay = context.tcp_no_delay](std::size_t listener_id) {
            std::vector<std::string> addressPort = getAddressPort(peers[id]);

            Listener l(addressPort[0].c_str(), atoi(addressPort[1].c_str()) + listener_id, 100);
            LOG(INFO) << "Listener " << listener_id << " on host " << id << " listening on "
                      << peers[id] << " tcp_no_delay " << tcp_no_delay << " tcp_quick_ack "
                      << tcp_quick_ack;

            auto n = peers.size();

            for (std::size_t i = 0; i < n - 1; i++) {
              Socket socket = l.accept();
              std::size_t c_id;
              socket.read_number(c_id);
              // set quick ack flag
              if (tcp_no_delay) {
                socket.disable_nagle_algorithm();
              }
              socket.set_quick_ack_flag(tcp_quick_ack);
              inSockets[c_id] = std::move(socket);
              LOG(INFO) << "Listener accepted connection from host " << c_id;
            }

            LOG(INFO) << "Listener " << listener_id << " on host " << id << " exits.";
          },
          i);
    }

    // connect to peers
    auto n = peers.size();
    constexpr std::size_t retryLimit = 50;

    // connect to multiple remote hosts
    for (auto i = 0u; i < n; i++) {
      if (i == id)
        continue;
      std::vector<std::string> addressPort = getAddressPort(peers[i]);
      // connnect to multiple remote listeners
      for (auto listener_id = 0u; listener_id < context.io_thread_num; listener_id++) {
        for (auto k = 0u; k < retryLimit; k++) {
          Socket socket;

          int ret =
              socket.connect(addressPort[0].c_str(), atoi(addressPort[1].c_str()) + listener_id);
          if (ret == -1) {
            socket.close();
            if (k == retryLimit - 1) {
              LOG(FATAL) << "failed to connect to peers, exiting ...";
              exit(1);
            }

            // listener on the other side has not been set up.
            LOG(INFO) << "Host " << id << " failed to connect " << i << "(" << peers[i]
                      << ")'s listener " << listener_id << ", retry in 5 seconds.";
            std::this_thread::sleep_for(std::chrono::seconds(5));
            continue;
          }
          if (context.tcp_no_delay) {
            socket.disable_nagle_algorithm();
          }

          LOG(INFO) << "Host " << id << " connected to " << i;
          socket.write_number(id);
          outSockets[listener_id][i] = std::move(socket);
          break;
        }
      }
    }

    for (auto i = 0u; i < listenerThreads.size(); i++) {
      listenerThreads[i].join();
    }

    LOG(INFO) << "Host " << id << " connected to all peers.";

    // Verify that initialization leaves every Coordination Directory slot inactive.
    if (context.protocol == "XTRA" && context.host_id == 0) {
      LOG(INFO) << "Host " << id << " verifying Coordination Directory state...";
      bool all_released = star::global_coord_dir->verifyAllSlotsReleased();

      if (!all_released) {
        LOG(FATAL) << "Coordination Directory has active slots after initialization. "
                   << "This indicates a bug in the migration or initialization process.";
      }
    }
  }

  void gather_and_print(double commit, uint64_t size_index_usage, uint64_t size_metadata_usage,
                        uint64_t size_data_usage, uint64_t size_transport_usage,
                        uint64_t size_misc_usage, uint64_t size_hwcc_usage,
                        uint64_t dist_txn, uint64_t perfect_hit_txn,
                        uint64_t remote_access, uint64_t remote_access_with_req,
                        uint64_t dist_txn_latency, uint64_t dist_txn_remote_work_time,
                        uint64_t latency_50, uint64_t latency_99,
                        uint64_t dist_latency_50, uint64_t dist_latency_99,
                        uint64_t local_latency_50, uint64_t local_latency_99) {
    auto init_message = [](Message *message, std::size_t host_id, std::size_t dest_node_id) {
      message->set_source_node_id(host_id);
      message->set_dest_node_id(dest_node_id);
      message->set_worker_id(0);
    };

    double replica_sum = 0;

    if (id == 0) {
      auto partitioner =
          PartitionerFactory::create_partitioner(context.partitioner, id, context.host_num);
      for (std::size_t i = 0; i < host_num - 1; i++) {
        in_queue.wait_till_non_empty();
        std::unique_ptr<Message> message(in_queue.front());
        bool ok = in_queue.pop();
        CHECK(ok);
        CHECK(message->get_message_count() == 1);

        MessagePiece messagePiece = *(message->begin());

        CHECK(messagePiece.get_message_type() == static_cast<uint32_t>(ControlMessage::STATISTICS));
        CHECK(messagePiece.get_message_length() == MessagePiece::get_header_size() + sizeof(int) +
                                                       sizeof(double) + 18 * sizeof(uint64_t));
        Decoder dec(messagePiece.toStringPiece());
        int host_id;
        double r_commit;
        uint64_t r_size_index_usage, r_size_metadata_usage, r_size_data_usage,
            r_size_transport_usage, r_size_misc_usage, r_size_hwcc_usage;
        uint64_t r_dist_txn, r_perfect_hit_txn, r_remote_access, r_remote_access_with_req;
        uint64_t r_dist_txn_latency, r_dist_txn_remote_work_time;
        uint64_t r_latency_50, r_latency_99;
        uint64_t r_dist_latency_50, r_dist_latency_99;
        uint64_t r_local_latency_50, r_local_latency_99;
        dec >> host_id >> r_commit >> r_size_index_usage >> r_size_metadata_usage >>
            r_size_data_usage >> r_size_transport_usage >> r_size_misc_usage >> r_size_hwcc_usage >>
            r_dist_txn >> r_perfect_hit_txn >> r_remote_access >> r_remote_access_with_req >>
            r_dist_txn_latency >> r_dist_txn_remote_work_time >>
            r_latency_50 >> r_latency_99 >>
            r_dist_latency_50 >> r_dist_latency_99 >>
            r_local_latency_50 >> r_local_latency_99;
        if (context.partitioner == "hpb") {
          if (host_id < (int)partitioner->num_host_for_one_replica()) {
            commit += r_commit;
          } else {
            replica_sum += r_commit;
          }
        } else {
          commit += r_commit;
        }
        size_index_usage += r_size_index_usage;
        size_metadata_usage += r_size_metadata_usage;
        size_data_usage += r_size_data_usage;
        size_transport_usage += r_size_transport_usage;
        size_misc_usage += r_size_misc_usage;
        size_hwcc_usage += r_size_hwcc_usage;
        dist_txn += r_dist_txn;
        perfect_hit_txn += r_perfect_hit_txn;
        remote_access += r_remote_access;
        remote_access_with_req += r_remote_access_with_req;
        dist_txn_latency += r_dist_txn_latency;
        dist_txn_remote_work_time += r_dist_txn_remote_work_time;
        latency_50 += r_latency_50;
        latency_99 += r_latency_99;
        dist_latency_50 += r_dist_latency_50;
        dist_latency_99 += r_dist_latency_99;
        local_latency_50 += r_local_latency_50;
        local_latency_99 += r_local_latency_99;
      }

    } else {
      auto message = std::make_unique<Message>();
      init_message(message.get(), id, 0);
      ControlMessageFactory::new_statistics_message(
          *message, id, commit, size_index_usage, size_metadata_usage, size_data_usage,
          size_transport_usage, size_misc_usage, size_hwcc_usage,
          dist_txn, perfect_hit_txn, remote_access, remote_access_with_req,
          dist_txn_latency, dist_txn_remote_work_time,
          latency_50, latency_99,
          dist_latency_50, dist_latency_99,
          local_latency_50, local_latency_99);
      if (context.use_output_thread == true) {
        out_queue.push(message.release());
        // message is reclaimed by the output thread
      } else {
        cxl_transport->send(message.get());
        // must reclaim the message here - otherwise memory leakage would occur
        // we do it by not releasing it
      }
    }
    if (context.partitioner == "hpb") {
      LOG(INFO) << "replica total commit " << replica_sum;
    }

    // print stats
    if (id == 0) {
      // Calculate global share hit ratio
      uint64_t global_share_hit = remote_access - remote_access_with_req;
      double global_share_hit_ratio = (remote_access > 0)
                                          ? 100.0 * global_share_hit / remote_access
                                          : 0.0;
      // Calculate global perfect hit ratio
      double global_perfect_hit_ratio = (dist_txn > 0)
                                            ? 100.0 * perfect_hit_txn / dist_txn
                                            : 0.0;
      // Calculate global remote work ratio
      double global_remote_work_ratio = (dist_txn_latency > 0)
                                            ? 100.0 * dist_txn_remote_work_time / dist_txn_latency
                                            : 0.0;

      // Calculate global average latency (divide by host_num since each host sends averaged values)
      double global_latency_50 = latency_50 / 1000.0 / host_num;
      double global_latency_99 = latency_99 / 1000.0 / host_num;
      double global_dist_latency_50 = dist_latency_50 / 1000.0 / host_num;
      double global_dist_latency_99 = dist_latency_99 / 1000.0 / host_num;
      double global_local_latency_50 = local_latency_50 / 1000.0 / host_num;
      double global_local_latency_99 = local_latency_99 / 1000.0 / host_num;

      LOG(INFO) << "Global Stats:"
                << " total_commit: " << commit
                << " total_size_index_usage: " << size_index_usage / (1024 * 1024) << " MB"
                << " total_size_metadata_usage: " << size_metadata_usage / (1024 * 1024) << " MB"
                << " total_size_data_usage: " << size_data_usage / (1024 * 1024) << " MB"
                << " total_size_transport_usage: " << size_transport_usage / (1024 * 1024) << " MB"
                << " total_size_misc_usage: " << size_misc_usage / (1024 * 1024) << " MB"
                << " total_hw_cc_usage: " << size_hwcc_usage / (1024 * 1024) << " MB"
                << " total_usage: " << (size_index_usage + size_metadata_usage + size_data_usage + size_transport_usage + size_misc_usage) / (1024 * 1024) << " MB"
                << " total_dist_txn: " << dist_txn
                << " total_perfect_hit: " << perfect_hit_txn
                << " perfect_hit_ratio: " << global_perfect_hit_ratio << "%"
                << " total_remote_access: " << remote_access
                << " total_share_hit: " << global_share_hit
                << " total_share_miss: " << remote_access_with_req
                << " share_hit_ratio: " << global_share_hit_ratio << "%"
                << " remote_work_ratio: " << global_remote_work_ratio << "%"
                << " P50_latency: " << global_latency_50 << " us"
                << " P99_latency: " << global_latency_99 << " us"
                << " P50_dist_latency: " << global_dist_latency_50 << " us"
                << " P99_dist_latency: " << global_dist_latency_99 << " us"
                << " P50_local_latency: " << global_local_latency_50 << " us"
                << " P99_local_latency: " << global_local_latency_99 << " us";
    }
  }

 private:
  void close_sockets() {
    for (auto i = 0u; i < inSockets.size(); i++) {
      for (auto j = 0u; j < inSockets[i].size(); j++) {
        inSockets[i][j].close();
      }
    }
    for (auto i = 0u; i < outSockets.size(); i++) {
      for (auto j = 0u; j < outSockets[i].size(); j++) {
        outSockets[i][j].close();
      }
    }
  }

  void pin_thread_to_core(std::thread &t) {
    // Local processes share the machine's CPU numbering.
    static std::atomic<uint64_t> core_id{CXLMemory::uses_shared_pool() ? context.cpu_core_id : 0};
    LOG(INFO) << "pinned thread to core " << core_id;
    cpu_set_t cpuset;
    CPU_ZERO(&cpuset);
    CPU_SET(core_id++, &cpuset);
    int rc = pthread_setaffinity_np(t.native_handle(), sizeof(cpu_set_t), &cpuset);
    CHECK(rc == 0);
  }

 private:
  /*
   * A host may have multilpe inSockets and outSockets, connected to one
   * remote host to fully utilize the network
   *
   * inSockets[0][i] receives w_id % io_threads from host i
   */

  std::size_t id, host_num;
  const std::vector<std::string> &peers;
  Context &context;
  std::vector<std::vector<Socket>> inSockets, outSockets;
  std::atomic<bool> workerStopFlag, ioStopFlag;
  std::vector<std::shared_ptr<Worker>> workers;
  std::vector<std::unique_ptr<IncomingDispatcher>> iDispatchers;
  std::vector<std::unique_ptr<OutgoingDispatcher>> oDispatchers;
  LockfreeQueue<Message *> in_queue, out_queue;
  // Side channel that connects oDispatcher to iDispatcher.
  // Useful for transfering messages between partitions for HStore.
  LockfreeQueue<Message *> out_to_in_queue;

  HostRecovery recovery;
  MPSCRingBuffer *cxl_ringbuffers;
};
}  // namespace star
