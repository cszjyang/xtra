//
// Created by Yi Lu on 8/29/18.
//

#pragma once

#include <glog/logging.h>

#include <atomic>
#include <thread>
#include <vector>

#include "common/BufferedReader.h"
#include "common/CXLTransport.h"
#include "common/LockfreeQueue.h"
#include "common/MPSCRingBuffer.h"
#include "common/Message.h"
#include "common/Percentile.h"
#include "common/Socket.h"
#include "core/ControlMessage.h"
#include "core/Worker.h"

namespace star {
class IncomingDispatcher {
 public:
  IncomingDispatcher(std::size_t cid, std::size_t group_id, std::size_t io_thread_num,
                     std::vector<Socket> &sockets, MPSCRingBuffer *cxl_ringbuffers,
                     const std::vector<std::shared_ptr<Worker>> &workers,
                     LockfreeQueue<Message *> &host_queue,
                     LockfreeQueue<Message *> &out_to_in_queue, std::atomic<bool> &stopFlag,
                     Context context)
      : coord_id(cid),
        group_id(group_id),
        io_thread_num(io_thread_num),
        network_size(0),
        workers(workers),
        host_queue(host_queue),
        out_to_in_queue(out_to_in_queue),
        stopFlag(stopFlag),
        context(context) {
    LOG(INFO) << "IncomingDispatcher " << group_id << " coord_id " << coord_id;

    if (context.use_cxl_transport == false)
      for (auto i = 0u; i < sockets.size(); i++)
        buffered_readers.emplace_back(sockets[i]);
    else
      buffered_readers.emplace_back(cxl_ringbuffers[coord_id]);
  }

  void start() {
    auto numHosts = context.host_num;
    auto numWorkers = context.worker_num;

    // single node test mode
    // if (numHosts == 1) {
    //   return;
    // }

    LOG(INFO) << "Incoming Dispatcher started, numHosts = " << numHosts
              << ", numWorkers = " << numWorkers << ", group id = " << group_id
              << ", host = " << coord_id;

    auto process_internal_message_tranfer = [&, this]() {
      while (out_to_in_queue.empty() == false) {
        auto message_get_start = std::chrono::steady_clock::now();
        std::unique_ptr<Message> message(out_to_in_queue.front());
        message->set_message_recv_time(std::chrono::time_point_cast<std::chrono::microseconds>(
                                           std::chrono::steady_clock::now())
                                           .time_since_epoch()
                                           .count());
        bool ok = out_to_in_queue.pop();
        CHECK(ok);
        auto workerId = message->get_worker_id();
        auto dest_node_id = message->get_dest_node_id();
        DCHECK(dest_node_id == coord_id);
        if (context.enable_hstore_master && workerId > context.worker_num) {
          // LOG(INFO) << "message coming at worker id " << workerId;
          DCHECK(coord_id == 0);
          DCHECK(workerId == context.worker_num + 1 || workerId == context.worker_num + 2);
          // release the unique ptr
          if (workerId == context.worker_num + 1) {
            workers[context.worker_num + 1]->push_master_message(message.release());
          } else {
            workers[context.worker_num + 1]->push_master_special_message(message.release());
          }
        } else {
          DCHECK(workerId % io_thread_num == group_id);
          if (message->get_is_replica()) {
            workers[workerId]->push_replica_message(message.release());
          } else {
            workers[workerId]->push_message(message.release());
          }
        }
        auto ltc = std::chrono::duration_cast<std::chrono::nanoseconds>(
                       std::chrono::steady_clock::now() - message_get_start)
                       .count();
        internal_message_recv_latency.add(ltc);
      };
    };
    while (!stopFlag.load()) {
      // LOG(INFO) << "Dispatcher host = " << coord_id;

      process_internal_message_tranfer();
      for (auto i = 0u; i < numHosts; i++) {
        if (i == coord_id) {
          continue;
        }
        auto message_get_start = std::chrono::steady_clock::now();
        auto message = fetchMessageFromHost(i);

        if (message == nullptr) {
          // process_internal_message_tranfer();
          std::this_thread::yield();
          continue;
        }
        message->set_message_recv_time(std::chrono::time_point_cast<std::chrono::microseconds>(
                                           std::chrono::steady_clock::now())
                                           .time_since_epoch()
                                           .count());
        // LOG(INFO) << " message";
        network_size += message->get_message_length();

        // check host message
        if (is_host_message(message.get())) {
          // LOG(INFO) << "coord " << coord_id << " message";
          host_queue.push(message.release());
          CHECK(group_id == 0);
          continue;
        }

        auto workerId = message->get_worker_id();
        if (context.enable_hstore_master && workerId > context.worker_num) {
          // LOG(INFO) << "message coming at worker id " << workerId;
          DCHECK(coord_id == 0);
          DCHECK(workerId == context.worker_num + 1 || workerId == context.worker_num + 2);
          // release the unique ptr
          if (context.enable_hstore_master && workerId == context.worker_num + 1) {
            workers[context.worker_num + 1]->push_master_message(message.release());
          } else {
            workers[context.worker_num + 1]->push_master_special_message(message.release());
          }
        } else {
          // LOG(INFO) << " message for workerId " << workerId;
          CHECK(workerId % io_thread_num == group_id);
          // release the unique ptr
          if (message->get_is_replica()) {
            workers[workerId]->push_replica_message(message.release());
          } else {
            workers[workerId]->push_message(message.release());
          }
        }

        auto ltc = std::chrono::duration_cast<std::chrono::microseconds>(
                       std::chrono::steady_clock::now() - message_get_start)
                       .count();
        socket_message_recv_latency.add(ltc);
        DCHECK(message == nullptr);
      }
    }

    std::size_t socket_read_syscalls = 0;
    for (size_t i = 0; i < buffered_readers.size(); ++i) {
      socket_read_syscalls += buffered_readers[i].get_read_call_cnt();
    }
    LOG(INFO) << "Incoming Dispatcher exits, network size: " << network_size
              << ". socket_message_recv_latency(50th) " << socket_message_recv_latency.nth(50)
              << " socket_message_recv_latency(75th) " << socket_message_recv_latency.nth(75)
              << " socket_message_recv_latency(95th) " << socket_message_recv_latency.nth(95)
              << " socket_message_recv_latency(99th) " << socket_message_recv_latency.nth(99)
              << " internal_message_recv_latency(50th) "
              << internal_message_recv_latency.nth(50) / 1000.0 << " socket_message_recv_cnt "
              << socket_message_recv_latency.size() << " socket_read_syscall "
              << socket_read_syscalls << " internal_message_recv_cnt "
              << internal_message_recv_latency.size();
  }

  bool is_host_message(Message *message) {
    return (*(message->begin())).get_message_type() ==
           static_cast<uint32_t>(ControlMessage::STATISTICS);
  }

  std::unique_ptr<Message> fetchMessageFromHost(uint64_t remote_host_id) {
    std::unique_ptr<Message> message = NULL;

    if (context.use_cxl_transport == false)
      message = buffered_readers[remote_host_id].next_message();
    else
      message = buffered_readers[0].next_message();

    return message;
  }

 private:
  const std::size_t coord_id;
  std::size_t group_id;
  std::size_t io_thread_num;
  std::size_t network_size;
  std::vector<BufferedReader> buffered_readers;
  std::vector<std::shared_ptr<Worker>> workers;
  LockfreeQueue<Message *> &host_queue;
  LockfreeQueue<Message *> &out_to_in_queue;
  Percentile<uint64_t> socket_message_recv_latency;
  Percentile<uint64_t> internal_message_recv_latency;
  std::atomic<bool> &stopFlag;
  Context context;
};

class OutgoingDispatcher {
 public:
  OutgoingDispatcher(std::size_t coord_id, std::size_t group_id, std::size_t io_thread_num,
                     std::vector<Socket> &sockets,
                     const std::vector<std::shared_ptr<Worker>> &workers,
                     LockfreeQueue<Message *> &host_queue,
                     LockfreeQueue<Message *> &out_to_in_queue, std::atomic<bool> &stopFlag,
                     Context context)
      : host_id(coord_id),
        group_id(group_id),
        io_thread_num(io_thread_num),
        network_size(0),
        sockets(sockets),
        workers(workers),
        host_queue(host_queue),
        out_to_in_queue(out_to_in_queue),
        stopFlag(stopFlag),
        context(context) {
    LOG(INFO) << "OutgoingDispatcher " << group_id << " coord_id " << host_id;
  }

  void start() {
    auto numHosts = sockets.size();
    auto numWorkers = workers.size();
    // single node test mode
    // if (numHosts == 1) {
    //   return;
    // }

    LOG(INFO) << "Outgoing Dispatcher started, numHosts = " << numHosts
              << ", numWorkers = " << numWorkers << ", group id = " << group_id;
    Percentile<uint64_t> msg_disp_ltc;
    bool is_hstore = context.protocol == "HStore";
    std::vector<std::vector<Message *>> messages_by_cooridnator;
    messages_by_cooridnator.resize(context.host_num);
    while (!stopFlag.load()) {
      // check host
      if (group_id == 0 && !host_queue.empty()) {
        auto start = Time::now();
        std::unique_ptr<Message> message(host_queue.front());
        bool ok = host_queue.pop();
        CHECK(ok);
        sendMessage(message.get());
        auto spent = Time::now() - start;
        LOG(INFO) << "Handling host message took " << spent / 1000;
      }

      for (size_t i = 0; i < messages_by_cooridnator.size(); ++i) {
        for (size_t j = 0; j < messages_by_cooridnator[i].size(); ++j) {
          // Release old messages
          std::unique_ptr<Message> rel(messages_by_cooridnator[i][j]);
        }
        messages_by_cooridnator[i].clear();
      }
      for (int i = 0u; i < context.sender_group_nop_count; i++) {
        asm("nop");
      }
      for (auto i = group_id; i < numWorkers; i += io_thread_num) {
        groupOrDispatchMessages(workers[i], messages_by_cooridnator);
      }

      dispatchGroupMessages(messages_by_cooridnator);

      // auto start = Time::now();
      //  for (auto i = group_id; i < numWorkers; i += io_thread_num) {
      //    dispatchMessage(workers[i]);
      //  }
      // auto spent = (Time::now() - start) / 1000;
      //  if (spent > 100) {
      //    LOG(INFO) << "Dispatching messsaegs took " << spent;
      //  }
      // msg_disp_ltc.add(spent);
      // std::this_thread::yield();
    }

    LOG(INFO) << "Outgoing Dispatcher exits, network size: " << network_size
              << ". msg_send_latency(50th) " << message_send_latency.nth(50)
              << " msg_send_latency(75th) " << message_send_latency.nth(75)
              << " msg_send_latency(95th) " << message_send_latency.nth(95)
              << " msg_send_latency(99th) " << message_send_latency.nth(99)
              << " msg_send_latency(avg) " << message_send_latency.avg()
              << " msg_gen_to_sent_latency(50th) " << gen_to_sent_latency.nth(50)
              << " msg_gen_to_sent_latency(75th) " << gen_to_sent_latency.nth(75)
              << " msg_gen_to_sent_latency(95th) " << gen_to_sent_latency.nth(95)
              << " msg_gen_to_sent_latency(99th) " << gen_to_sent_latency.nth(99)
              << " msg_gen_to_queue_latency(50th) " << gen_to_queue_latency.nth(50)
              << " msg_gen_to_queue_latency(75th) " << gen_to_queue_latency.nth(75)
              << " msg_gen_to_queue_latency(95th) " << gen_to_queue_latency.nth(95)
              << " msg_gen_to_queue_latency(99th) " << gen_to_queue_latency.nth(99)
              << " msg_disp_ltc(50th) " << msg_disp_ltc.nth(50) << " msg_disp_ltc(75th) "
              << msg_disp_ltc.nth(75) << " msg_disp_ltc(95th) " << msg_disp_ltc.nth(95)
              << " msg_disp_ltc(99th) " << msg_disp_ltc.nth(99) << " msg_disp_ltc(100th) "
              << msg_disp_ltc.nth(100) << " send_ltc(50th) " << sent_latency.nth(50)
              << " send_ltc(75th) " << sent_latency.nth(75) << " send_ltc(95th) "
              << sent_latency.nth(95) << " send_ltc(99th) " << sent_latency.nth(99)
              << " send_ltc(100th) " << sent_latency.nth(100) << " send_ltc(avg) "
              << sent_latency.avg() << " sendto_cnt " << sendto_cnt << " network_size "
              << network_size << " network_msg_cnt " << network_msg_cnt
              << " network_msg_group_size avg " << network_msg_group_size.avg() << " 50th "
              << network_msg_group_size.nth(50) << " internal_network_size "
              << internal_network_size << " internal_network_msg_cnt " << internal_network_msg_cnt;
  }

  void sendMessage(Message *message) {
    message->set_message_send_time(
        std::chrono::time_point_cast<std::chrono::microseconds>(std::chrono::steady_clock::now())
            .time_since_epoch()
            .count());
    auto dest_node_id = message->get_dest_node_id();
    DCHECK(dest_node_id >= 0 && dest_node_id < sockets.size() && dest_node_id != host_id);
    // DCHECK(message->get_message_length() == message->data.length());
    auto message_length = message->get_message_length();

    // CXL transport or network transport
    if (context.use_cxl_transport == false) {
      sockets[dest_node_id].write_n_bytes(message->get_raw_ptr(), message_length);
    } else {
      cxl_transport->send(message);
    }

    if (message->get_message_gen_time())
      message_send_latency.add(
          std::chrono::time_point_cast<std::chrono::microseconds>(std::chrono::steady_clock::now())
              .time_since_epoch()
              .count() -
          message->get_message_gen_time());
    network_size += message->get_message_length();
    sendto_cnt++;
  }

  void groupOrDispatchMessages(const std::shared_ptr<Worker> &worker,
                               std::vector<std::vector<Message *>> &messages_by_host) {
    while (true) {
      Message *raw_message = worker->pop_message();
      if (raw_message == nullptr) {
        return;
      }
      auto dest_node = raw_message->get_dest_node_id();
      if (dest_node != this->host_id) {
        messages_by_host[dest_node].push_back(raw_message);
      } else {
        // DCHECK(false);
        DCHECK(raw_message->get_message_length() == raw_message->data.length());
        DCHECK(raw_message->get_dest_node_id() == this->host_id);
        internal_network_size += raw_message->get_message_length();
        raw_message->set_message_send_time(std::chrono::time_point_cast<std::chrono::microseconds>(
                                               std::chrono::steady_clock::now())
                                               .time_since_epoch()
                                               .count());
        out_to_in_queue.push(raw_message);
        internal_network_msg_cnt++;
      }
    }
  }

  void dispatchGroupMessages(const std::vector<std::vector<Message *>> &messages_by_host) {
    for (size_t i = 0; i < messages_by_host.size(); ++i) {
      if (messages_by_host[i].size() == 0)
        continue;
      auto gen_time = messages_by_host[i][0]->get_gen_time();

      if (messages_by_host[i].size() == 1) {
        auto t = Time::now();
        sendMessage(messages_by_host[i][0]);
        auto ltc = (Time::now() - gen_time) / 1000;
        gen_to_sent_latency.add(ltc);
        sent_latency.add((Time::now() - t) / 1000);
        network_msg_cnt++;
        network_msg_group_size.add(1);
        continue;
      }

      std::unique_ptr<GrouppedMessage> gmsg(new GrouppedMessage);
      gmsg->set_dest_node_id(i);
      auto ts =
          std::chrono::time_point_cast<std::chrono::microseconds>(std::chrono::steady_clock::now())
              .time_since_epoch()
              .count();
      for (size_t j = 0; j < messages_by_host[i].size(); ++j) {
        messages_by_host[i][j]->set_message_send_time(ts);
        gmsg->addMessage(messages_by_host[i][j]);
      }
      auto t = Time::now();
      sendMessage(gmsg.get());
      auto ltc = (Time::now() - gen_time) / 1000;
      gen_to_sent_latency.add(ltc);
      sent_latency.add((Time::now() - t) / 1000);
      network_msg_cnt += messages_by_host[i].size();
      network_msg_group_size.add(messages_by_host[i].size());
    }
  }

  void dispatchMessage(const std::shared_ptr<Worker> &worker) {
    auto message_get_start = Time::now();
    uint64_t ltc;
    Message *raw_message = worker->pop_message();
    if (raw_message == nullptr) {
      return;
    }
    auto gen_time = raw_message->get_gen_time();
    auto put_to_out_queue_time = raw_message->get_put_to_out_queue_time();
    ltc = (Time::now() - message_get_start) / 1000;
    // wrap the message with a unique pointer.
    std::unique_ptr<Message> message(raw_message);
    // send the message
    ltc = (Time::now() - gen_time) / 1000;
    gen_to_sent_latency.add(ltc);
    if (message->get_dest_node_id() != this->host_id) {
      auto t = Time::now();
      sendMessage(message.get());
      sent_latency.add((Time::now() - t) / 1000);
      network_msg_cnt++;
    } else {
      // if (message->get_worker_id() >= context.worker_num) {
      //   LOG(INFO) << "message with worker id " << message->get_worker_id()
      //             << " put to out_to_in_queue";
      // }
      DCHECK(message->get_message_length() == message->data.length());
      DCHECK(message->get_dest_node_id() == this->host_id);
      out_to_in_queue.push(message.release());
      internal_network_size += message->get_message_length();
      internal_network_msg_cnt++;
    }

    ltc = (put_to_out_queue_time - gen_time) / 1000;
    gen_to_queue_latency.add(ltc);
  }

 private:
  std::size_t host_id;
  std::size_t group_id;
  std::size_t io_thread_num;
  std::size_t network_size;
  std::size_t internal_network_size = 0;
  std::size_t network_msg_cnt = 0;
  std::size_t sendto_cnt = 0;
  Percentile<std::size_t> network_msg_group_size;
  std::size_t internal_network_msg_cnt = 0;
  std::vector<Socket> &sockets;  // network transport
  std::vector<std::shared_ptr<Worker>> workers;
  LockfreeQueue<Message *> &host_queue;
  LockfreeQueue<Message *> &out_to_in_queue;
  Percentile<uint64_t> message_send_latency;
  Percentile<uint64_t> gen_to_sent_latency;
  Percentile<uint64_t> sent_latency;
  Percentile<uint64_t> gen_to_queue_latency;
  std::atomic<bool> &stopFlag;
  Context context;
};

}  // namespace star
