//
// Created by Yi Lu on 9/6/18.
//

#pragma once

#include "common/Encoder.h"
#include "common/Message.h"
#include "common/MessagePiece.h"

namespace star {

enum class ControlMessage { STATISTICS,
                            SIGNAL,
                            ACK,
                            STOP,
                            NFIELDS };

class ControlMessageFactory {
 public:
  static std::size_t new_statistics_message(Message &message, int host_id, double commit,
                                            uint64_t size_index_usage, uint64_t size_metadata_usage,
                                            uint64_t size_data_usgae, uint64_t size_transport_usage,
                                            uint64_t size_misc_usage, uint64_t size_hwcc_usage,
                                            uint64_t dist_txn, uint64_t perfect_hit_txn,
                                            uint64_t remote_access, uint64_t remote_access_with_req,
                                            uint64_t dist_txn_latency, uint64_t dist_txn_remote_work_time,
                                            uint64_t latency_50, uint64_t latency_99,
                                            uint64_t dist_latency_50, uint64_t dist_latency_99,
                                            uint64_t local_latency_50, uint64_t local_latency_99) {
    /*
     * The structure of a statistics message: (statistics value : double)
     *
     */

    // the message is not associated with a table or a partition, use 0.
    auto message_size = MessagePiece::get_header_size() + sizeof(host_id) + sizeof(commit) +
                        sizeof(size_index_usage) + sizeof(size_metadata_usage) +
                        sizeof(size_data_usgae) + sizeof(size_transport_usage) +
                        sizeof(size_misc_usage) + sizeof(size_hwcc_usage) +
                        sizeof(dist_txn) + sizeof(perfect_hit_txn) +
                        sizeof(remote_access) + sizeof(remote_access_with_req) +
                        sizeof(dist_txn_latency) + sizeof(dist_txn_remote_work_time) +
                        sizeof(latency_50) + sizeof(latency_99) +
                        sizeof(dist_latency_50) + sizeof(dist_latency_99) +
                        sizeof(local_latency_50) + sizeof(local_latency_99);
    auto message_piece_header = MessagePiece::construct_message_piece_header(
        static_cast<uint32_t>(ControlMessage::STATISTICS), message_size, 0, 0);

    Encoder encoder(message.data);
    encoder << message_piece_header;
    encoder << host_id << commit << size_index_usage << size_metadata_usage
            << size_data_usgae << size_transport_usage << size_misc_usage << size_hwcc_usage
            << dist_txn << perfect_hit_txn << remote_access << remote_access_with_req
            << dist_txn_latency << dist_txn_remote_work_time
            << latency_50 << latency_99
            << dist_latency_50 << dist_latency_99
            << local_latency_50 << local_latency_99;
    message.flush();
    message.set_gen_time(Time::now());
    return message_size;
  }

  static std::size_t new_signal_message(Message &message, uint32_t value) {
    /*
     * The structure of a signal message: (signal value : uint32_t)
     */

    // the message is not associated with a table or a partition, use 0.
    auto message_size = MessagePiece::get_header_size() + sizeof(uint32_t);
    auto message_piece_header = MessagePiece::construct_message_piece_header(
        static_cast<uint32_t>(ControlMessage::SIGNAL), message_size, 0, 0);

    Encoder encoder(message.data);
    encoder << message_piece_header;
    encoder << value;
    message.flush();
    message.set_gen_time(Time::now());
    return message_size;
  }

  static std::size_t new_ack_message(Message &message) {
    /*
     * The structure of an ack message: ()
     */

    auto message_size = MessagePiece::get_header_size();
    auto message_piece_header = MessagePiece::construct_message_piece_header(
        static_cast<uint32_t>(ControlMessage::ACK), message_size, 0, 0);
    Encoder encoder(message.data);
    encoder << message_piece_header;
    message.flush();
    message.set_gen_time(Time::now());
    return message_size;
  }

  static std::size_t new_stop_message(Message &message) {
    /*
     * The structure of a stop message: ()
     */

    auto message_size = MessagePiece::get_header_size();
    auto message_piece_header = MessagePiece::construct_message_piece_header(
        static_cast<uint32_t>(ControlMessage::STOP), message_size, 0, 0);
    Encoder encoder(message.data);
    encoder << message_piece_header;
    message.flush();
    message.set_gen_time(Time::now());
    return message_size;
  }
};

}  // namespace star
