//
// Created by Yi Lu on 9/11/18.
//

#pragma once
#include <unordered_set>

#include "common/Encoder.h"
#include "common/Message.h"
#include "common/MessagePiece.h"
#include "core/ControlMessage.h"
#include "core/Table.h"
#include "protocol/XTRA/XTRAHelper.h"
#include "protocol/XTRA/XTRARWKey.h"
#include "protocol/XTRA/XTRATransaction.h"

namespace star {

enum class XTRAMessage {
  DATA_MIGRATION_REQUEST = static_cast<int>(ControlMessage::NFIELDS),
  DATA_MIGRATION_RESPONSE,
  DATA_MIGRATION_REQUEST_FOR_SCAN,
  DATA_MIGRATION_RESPONSE_FOR_SCAN,
  DATA_MOVEOUT_HINT,
  REMOTE_INSERT_REQUEST,
  REMOTE_INSERT_RESPONSE,
  REMOTE_DELETE_REQUEST,
  REPLICATION_REQUEST,
  REPLICATION_RESPONSE,
  NFIELDS
};

class XTRAMessageFactory {
 public:
  static std::size_t new_data_migration_message(Message &message, ITable &table, const void *key,
                                                uint64_t transaction_id, uint32_t key_offset) {
    CHECK(0);
  }

  static std::size_t new_data_migration_message_for_scan(Message &message, ITable &table,
                                                         const void *min_key, const void *max_key,
                                                         uint64_t limit, uint64_t transaction_id,
                                                         uint32_t key_offset) {
    CHECK(0);
  }

  static std::size_t new_data_move_out_hint_message(Message &message) {
    CHECK(0);
  }

  static std::size_t new_replication_message(Message &message, ITable &table, const void *key,
                                             const void *value, uint64_t commit_tid,
                                             bool sync_redo) {
    CHECK(0);
  }

  static std::size_t new_remote_insert_message(Message &message, ITable &table, const void *key,
                                               void *value, uint64_t transaction_id,
                                               uint32_t key_offset) {
    CHECK(0);
  }

  static std::size_t new_remote_delete_message(Message &message, ITable &table, const void *key) {
    CHECK(0);
  }
};

class XTRAMessageHandler {
  using Transaction = XTRATransaction;

 public:
  static void data_migration_request_handler(MessagePiece inputPiece, Message &responseMessage,
                                             ITable &table, Transaction *txn) {
    CHECK(0);
  }

  static void data_migration_response_handler(MessagePiece inputPiece, Message &responseMessage,
                                              ITable &table, Transaction *txn) {
    CHECK(0);
  }

  static void data_migration_request_for_scan_handler(MessagePiece inputPiece,
                                                      Message &responseMessage, ITable &table,
                                                      Transaction *txn) {
    CHECK(0);
  }

  static void data_migration_response_for_scan_handler(MessagePiece inputPiece,
                                                       Message &responseMessage, ITable &table,
                                                       Transaction *txn) {
    CHECK(0);
  }

  static void data_move_out_hint_handler(MessagePiece inputPiece, Message &responseMessage,
                                         ITable &table, Transaction *txn) {
    CHECK(0);
  }

  static void remote_insert_request_handler(MessagePiece inputPiece, Message &responseMessage,
                                            ITable &table, Transaction *txn) {
    CHECK(0);
  }

  static void remote_insert_response_handler(MessagePiece inputPiece, Message &responseMessage,
                                             ITable &table, Transaction *txn) {
    CHECK(0);
  }

  static void remote_delete_request_handler(MessagePiece inputPiece, Message &responseMessage,
                                            ITable &table, Transaction *txn) {
    CHECK(0);
  }

  static void replication_request_handler(MessagePiece inputPiece, Message &responseMessage,
                                          ITable &table, Transaction *txn) {
    CHECK(0);
  }

  static void replication_response_handler(MessagePiece inputPiece, Message &responseMessage,
                                           ITable &table, Transaction *txn) {
    CHECK(0);
  }

 public:
  static std::vector<std::function<void(MessagePiece, Message &, ITable &, Transaction *)>>
  get_message_handlers() {
    std::vector<std::function<void(MessagePiece, Message &, ITable &, Transaction *)>> v;
    v.resize(static_cast<int>(ControlMessage::NFIELDS));

    v.push_back(data_migration_request_handler);
    v.push_back(data_migration_response_handler);
    v.push_back(data_migration_request_for_scan_handler);
    v.push_back(data_migration_response_for_scan_handler);
    v.push_back(data_move_out_hint_handler);
    v.push_back(remote_insert_request_handler);
    v.push_back(remote_insert_response_handler);
    v.push_back(remote_delete_request_handler);
    return v;
  }
};

}  // namespace star
