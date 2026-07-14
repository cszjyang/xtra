//
// Created by Yi Lu on 7/22/18.
//

#pragma once

#include <iomanip>
#include <sstream>

#include "benchmark/tatp/Database.h"
#include "benchmark/tatp/Query.h"
#include "benchmark/tatp/Schema.h"
#include "benchmark/tatp/Storage.h"
#include "core/Defs.h"
#include "core/Partitioner.h"
#include "glog/logging.h"

namespace star {
namespace tatp {
static thread_local std::vector<Storage *> storage_cache;

static inline Storage *get_storage() {
  if (storage_cache.empty()) {
    for (size_t i = 0; i < 10; ++i) {
      storage_cache.push_back(new Storage());
    }
  }
  Storage *last = storage_cache.back();
  storage_cache.pop_back();
  return last;
}

static inline void put_storage(Storage *s) {
  storage_cache.push_back(s);
}

template <class Transaction>
class GetSubscriberData : public Transaction {
 public:
  using DatabaseType = Database;
  using ContextType = typename DatabaseType::ContextType;
  using RandomType = typename DatabaseType::RandomType;
  using StorageType = Storage;

  GetSubscriberData(std::size_t host_id, std::size_t partition_id,
                   DatabaseType &db, const ContextType &context, RandomType &random,
                   Partitioner &partitioner, std::size_t ith_replica = 0)
      : Transaction(host_id, partition_id, partitioner, ith_replica),
        db(db),
        context(context),
        random(random),
        partition_id(partition_id),
        query(makeGetSubscriberDataQuery()(context, partition_id, random)) {
    storage = get_storage();
  }

  virtual ~GetSubscriberData() {
    put_storage(storage);
    storage = nullptr;
  }

  virtual int32_t get_partition_count() override { return query.number_of_parts(); }

  virtual int32_t get_partition(int ith_partition) override {
    return query.get_part(ith_partition);
  }

  virtual int32_t get_partition_granule_count(int ith_partition) override {
    (void)ith_partition;
    return 0;
  }

  virtual int32_t get_granule(int ith_partition, int j) override {
    (void)ith_partition;
    (void)j;
    return 0;
  }

  virtual bool is_single_partition() override { return query.cross_partition == false; }

  virtual const std::string serialize(std::size_t ith_replica = 0) override {
    std::string res;
    Encoder encoder(res);
    encoder << this->transaction_id << this->straggler_wait_time << ith_replica
            << this->txn_random_seed_start << partition_id << 0;
    encoder << get_partition_count();
    Transaction::serialize_lock_status(encoder);
    return res;
  }

  TransactionResult execute(std::size_t worker_id) override {
    storage->cleanup();
    ScopedTimer t_local_work([&, this](uint64_t us) { this->record_local_work_time(us); });

    uint32_t subscriber_id = query.S_ID;

    CHECK(context.getPartitionID(subscriber_id) == query.get_part(0));

    if (query.is_search_by_sub_nbr) {
      // 65% of queries: Search by SUB_NBR using secondary index
      // Step 1: Look up sec_subscriber to get S_ID from SUB_NBR
      // Note: Use search_for_read instead of search_local_index to support remote partition access
      int secSubscriberTableID = sec_subscriber::tableID;
      storage->sec_subscriber_key.SUB_NBR = query.SUB_NBR;
      this->search_for_read(secSubscriberTableID, context.getPartitionID(subscriber_id),
                            storage->sec_subscriber_key, storage->sec_subscriber_value);

      t_local_work.end();
      if (this->execute_access_requests(worker_id)) {
        return TransactionResult::ABORT;
      }
      t_local_work.reset();

      // Step 2: Use the retrieved S_ID to look up subscriber table
      uint32_t retrieved_s_id = storage->sec_subscriber_value.S_ID;
      int subscriberTableID = subscriber::tableID;
      storage->subscriber_key.S_ID = retrieved_s_id;
      this->search_for_read(subscriberTableID, context.getPartitionID(retrieved_s_id),
                            storage->subscriber_key, storage->subscriber_value);

      t_local_work.end();
      if (this->execute_access_requests(worker_id)) {
        return TransactionResult::ABORT;
      }
      t_local_work.reset();
    } else {
      // 35% of queries: Direct search by S_ID (primary key)
      int subscriberTableID = subscriber::tableID;
      storage->subscriber_key.S_ID = subscriber_id;
      this->search_for_read(subscriberTableID, context.getPartitionID(subscriber_id),
                            storage->subscriber_key, storage->subscriber_value);

      t_local_work.end();
      if (this->execute_access_requests(worker_id)) {
        return TransactionResult::ABORT;
      }
      t_local_work.reset();
    }

    // read the data - already did

    return TransactionResult::READY_TO_COMMIT;
  }

  void reset_query() override {
    query = makeGetSubscriberDataQuery()(context, partition_id, random);
  }

 private:
  DatabaseType &db;
  const ContextType &context;
  RandomType random;
  Storage *storage = nullptr;
  std::size_t partition_id;
  GetSubscriberDataQuery query;
};

template <class Transaction>
class GetAccessData : public Transaction {
 public:
  using DatabaseType = Database;
  using ContextType = typename DatabaseType::ContextType;
  using RandomType = typename DatabaseType::RandomType;
  using StorageType = Storage;

  GetAccessData(std::size_t host_id, std::size_t partition_id,
                DatabaseType &db, const ContextType &context, RandomType &random,
                Partitioner &partitioner, std::size_t ith_replica = 0)
      : Transaction(host_id, partition_id, partitioner, ith_replica),
        db(db),
        context(context),
        random(random),
        partition_id(partition_id),
        query(makeGetAccessDataQuery()(context, partition_id, random)) {
    storage = get_storage();
  }

  virtual ~GetAccessData() {
    put_storage(storage);
    storage = nullptr;
  }

  virtual int32_t get_partition_count() override { return query.number_of_parts(); }

  virtual int32_t get_partition(int ith_partition) override {
    return query.get_part(ith_partition);
  }

  virtual int32_t get_partition_granule_count(int ith_partition) override {
    (void)ith_partition;
    return 0;
  }

  virtual int32_t get_granule(int ith_partition, int j) override {
    (void)ith_partition;
    (void)j;
    return 0;
  }

  virtual bool is_single_partition() override { return query.cross_partition == false; }

  virtual const std::string serialize(std::size_t ith_replica = 0) override {
    std::string res;
    Encoder encoder(res);
    encoder << this->transaction_id << this->straggler_wait_time << ith_replica
            << this->txn_random_seed_start << partition_id << 0;
    encoder << get_partition_count();
    Transaction::serialize_lock_status(encoder);
    return res;
  }

  TransactionResult execute(std::size_t worker_id) override {
    storage->cleanup();
    ScopedTimer t_local_work([&, this](uint64_t us) { this->record_local_work_time(us); });

    uint32_t subscriber_id = query.S_ID;
    uint8_t ai_type = query.AI_TYPE;

    CHECK(context.getPartitionID(subscriber_id) == query.get_part(0));

    int accessInfoTableID = access_info::tableID;
    storage->access_info_key.S_ID = subscriber_id;
    storage->access_info_key.AI_TYPE = ai_type;
    this->search_for_read(accessInfoTableID, context.getPartitionID(subscriber_id),
                          storage->access_info_key, storage->access_info_value);

    t_local_work.end();
    if (this->execute_access_requests(worker_id)) {
      return TransactionResult::ABORT_NORETRY;
    }
    t_local_work.reset();

    // read the data - already did

    return TransactionResult::READY_TO_COMMIT;
  }

  void reset_query() override {
    query = makeGetAccessDataQuery()(context, partition_id, random);
  }

 private:
  DatabaseType &db;
  const ContextType &context;
  RandomType random;
  Storage *storage = nullptr;
  std::size_t partition_id;
  GetAccessDataQuery query;
};

// GetNewDestination - Read special_facility to check IS_ACTIVE, then read call_forwarding
// to get NUMBERX (10% of transactions)
template <class Transaction>
class GetNewDestination : public Transaction {
 public:
  using DatabaseType = Database;
  using ContextType = typename DatabaseType::ContextType;
  using RandomType = typename DatabaseType::RandomType;
  using StorageType = Storage;

  GetNewDestination(std::size_t host_id, std::size_t partition_id,
                    DatabaseType &db, const ContextType &context, RandomType &random,
                    Partitioner &partitioner, std::size_t ith_replica = 0)
      : Transaction(host_id, partition_id, partitioner, ith_replica),
        db(db),
        context(context),
        random(random),
        partition_id(partition_id),
        query(makeGetNewDestinationQuery()(context, partition_id, random)) {
    storage = get_storage();
  }

  virtual ~GetNewDestination() {
    put_storage(storage);
    storage = nullptr;
  }

  virtual int32_t get_partition_count() override { return query.number_of_parts(); }

  virtual int32_t get_partition(int ith_partition) override {
    return query.get_part(ith_partition);
  }

  virtual int32_t get_partition_granule_count(int ith_partition) override {
    (void)ith_partition;
    return 0;
  }

  virtual int32_t get_granule(int ith_partition, int j) override {
    (void)ith_partition;
    (void)j;
    return 0;
  }

  virtual bool is_single_partition() override { return query.cross_partition == false; }

  virtual const std::string serialize(std::size_t ith_replica = 0) override {
    std::string res;
    Encoder encoder(res);
    encoder << this->transaction_id << this->straggler_wait_time << ith_replica
            << this->txn_random_seed_start << partition_id << 0;
    encoder << get_partition_count();
    Transaction::serialize_lock_status(encoder);
    return res;
  }

  TransactionResult execute(std::size_t worker_id) override {
    storage->cleanup();
    ScopedTimer t_local_work([&, this](uint64_t us) { this->record_local_work_time(us); });

    uint32_t s_id = query.S_ID;
    uint8_t sf_type = query.SF_TYPE;
    uint8_t start_time = query.START_TIME;
    uint8_t end_time = query.END_TIME;

    CHECK(context.getPartitionID(s_id) == query.get_part(0));

    // Step 1: Read special_facility to check IS_ACTIVE
    int specialFacilityTableID = special_facility::tableID;
    storage->special_facility_key.S_ID = s_id;
    storage->special_facility_key.SF_TYPE = sf_type;
    this->search_for_read(specialFacilityTableID, context.getPartitionID(s_id),
                          storage->special_facility_key, storage->special_facility_value);

    t_local_work.end();
    if (this->execute_access_requests(worker_id)) {
      return TransactionResult::ABORT;
    }
    t_local_work.reset();

    // Check if IS_ACTIVE == 1
    if (storage->special_facility_value.IS_ACTIVE != 1) {
      // If not active, transaction succeeds but returns no data
      return TransactionResult::READY_TO_COMMIT;
    }

    // Step 2: Read call_forwarding to get NUMBERX
    int callForwardingTableID = call_forwarding::tableID;
    storage->call_forwarding_key.S_ID = s_id;
    storage->call_forwarding_key.SF_TYPE = sf_type;
    storage->call_forwarding_key.START_TIME = start_time;
    this->search_for_read(callForwardingTableID, context.getPartitionID(s_id),
                          storage->call_forwarding_key, storage->call_forwarding_value);

    t_local_work.end();
    if (this->execute_access_requests(worker_id)) {
      // Record may not exist - this is acceptable per TATP spec
      return TransactionResult::ABORT_NORETRY;
    }
    t_local_work.reset();

    // Verify END_TIME matches (per TATP spec: START_TIME <= query.START_TIME < END_TIME)
    // For simplicity, we just read the record

    return TransactionResult::READY_TO_COMMIT;
  }

  void reset_query() override {
    query = makeGetNewDestinationQuery()(context, partition_id, random);
  }

 private:
  DatabaseType &db;
  const ContextType &context;
  RandomType random;
  Storage *storage = nullptr;
  std::size_t partition_id;
  GetNewDestinationQuery query;
};

// UpdateLocation - Update subscriber VLR_LOCATION (14% of transactions)
template <class Transaction>
class UpdateLocation : public Transaction {
 public:
  using DatabaseType = Database;
  using ContextType = typename DatabaseType::ContextType;
  using RandomType = typename DatabaseType::RandomType;
  using StorageType = Storage;

  UpdateLocation(std::size_t host_id, std::size_t partition_id,
                 DatabaseType &db, const ContextType &context, RandomType &random,
                 Partitioner &partitioner, std::size_t ith_replica = 0)
      : Transaction(host_id, partition_id, partitioner, ith_replica),
        db(db),
        context(context),
        random(random),
        partition_id(partition_id),
        query(makeUpdateLocationQuery()(context, partition_id, random)) {
    storage = get_storage();
  }

  virtual ~UpdateLocation() {
    put_storage(storage);
    storage = nullptr;
  }

  virtual int32_t get_partition_count() override { return query.number_of_parts(); }

  virtual int32_t get_partition(int ith_partition) override {
    return query.get_part(ith_partition);
  }

  virtual int32_t get_partition_granule_count(int ith_partition) override {
    (void)ith_partition;
    return 0;
  }

  virtual int32_t get_granule(int ith_partition, int j) override {
    (void)ith_partition;
    (void)j;
    return 0;
  }

  virtual bool is_single_partition() override { return query.cross_partition == false; }

  virtual const std::string serialize(std::size_t ith_replica = 0) override {
    std::string res;
    Encoder encoder(res);
    encoder << this->transaction_id << this->straggler_wait_time << ith_replica
            << this->txn_random_seed_start << partition_id << 0;
    encoder << get_partition_count();
    Transaction::serialize_lock_status(encoder);
    return res;
  }

  TransactionResult execute(std::size_t worker_id) override {
    storage->cleanup();
    ScopedTimer t_local_work([&, this](uint64_t us) { this->record_local_work_time(us); });

    uint32_t s_id = query.S_ID;
    uint32_t vlr_location = query.VLR_LOCATION;

    CHECK(context.getPartitionID(s_id) == query.get_part(0));

    if (query.is_search_by_sub_nbr) {
      // Per TATP spec: Use SUB_NBR (secondary index) for lookup
      // Step 1: Look up sec_subscriber to get S_ID from SUB_NBR
      int secSubscriberTableID = sec_subscriber::tableID;
      storage->sec_subscriber_key.SUB_NBR = query.SUB_NBR;
      this->search_for_read(secSubscriberTableID, context.getPartitionID(s_id),
                            storage->sec_subscriber_key, storage->sec_subscriber_value);

      t_local_work.end();
      if (this->execute_access_requests(worker_id)) {
        return TransactionResult::ABORT;
      }
      t_local_work.reset();

      // Step 2: Use the retrieved S_ID to update subscriber
      uint32_t retrieved_s_id = storage->sec_subscriber_value.S_ID;
      int subscriberTableID = subscriber::tableID;
      storage->subscriber_key.S_ID = retrieved_s_id;
      this->search_for_update(subscriberTableID, context.getPartitionID(retrieved_s_id),
                              storage->subscriber_key, storage->subscriber_value);
      this->update(subscriberTableID, context.getPartitionID(retrieved_s_id),
                   storage->subscriber_key, storage->subscriber_value);

      t_local_work.end();
      if (this->execute_access_requests(worker_id)) {
        return TransactionResult::ABORT;
      }
      t_local_work.reset();
    } else {
      // Direct lookup by S_ID (primary key)
      int subscriberTableID = subscriber::tableID;
      storage->subscriber_key.S_ID = s_id;
      this->search_for_update(subscriberTableID, context.getPartitionID(s_id),
                              storage->subscriber_key, storage->subscriber_value);
      this->update(subscriberTableID, context.getPartitionID(s_id),
                   storage->subscriber_key, storage->subscriber_value);

      t_local_work.end();
      if (this->execute_access_requests(worker_id)) {
        return TransactionResult::ABORT;
      }
      t_local_work.reset();
    }

    // Update VLR_LOCATION
    storage->subscriber_value.VLR_LOCATION = vlr_location;

    return TransactionResult::READY_TO_COMMIT;
  }

  void reset_query() override {
    query = makeUpdateLocationQuery()(context, partition_id, random);
  }

 private:
  DatabaseType &db;
  const ContextType &context;
  RandomType random;
  Storage *storage = nullptr;
  std::size_t partition_id;
  UpdateLocationQuery query;
};

// UpdateSubscriberData - Update subscriber BIT_1 and special_facility DATA_A (2% of transactions)
template <class Transaction>
class UpdateSubscriberData : public Transaction {
 public:
  using DatabaseType = Database;
  using ContextType = typename DatabaseType::ContextType;
  using RandomType = typename DatabaseType::RandomType;
  using StorageType = Storage;

  UpdateSubscriberData(std::size_t host_id, std::size_t partition_id,
                       DatabaseType &db, const ContextType &context, RandomType &random,
                       Partitioner &partitioner, std::size_t ith_replica = 0)
      : Transaction(host_id, partition_id, partitioner, ith_replica),
        db(db),
        context(context),
        random(random),
        partition_id(partition_id),
        query(makeUpdateSubscriberDataQuery()(context, partition_id, random)) {
    storage = get_storage();
  }

  virtual ~UpdateSubscriberData() {
    put_storage(storage);
    storage = nullptr;
  }

  virtual int32_t get_partition_count() override { return query.number_of_parts(); }

  virtual int32_t get_partition(int ith_partition) override {
    return query.get_part(ith_partition);
  }

  virtual int32_t get_partition_granule_count(int ith_partition) override {
    (void)ith_partition;
    return 0;
  }

  virtual int32_t get_granule(int ith_partition, int j) override {
    (void)ith_partition;
    (void)j;
    return 0;
  }

  virtual bool is_single_partition() override { return query.cross_partition == false; }

  virtual const std::string serialize(std::size_t ith_replica = 0) override {
    std::string res;
    Encoder encoder(res);
    encoder << this->transaction_id << this->straggler_wait_time << ith_replica
            << this->txn_random_seed_start << partition_id << 0;
    encoder << get_partition_count();
    Transaction::serialize_lock_status(encoder);
    return res;
  }

  TransactionResult execute(std::size_t worker_id) override {
    storage->cleanup();
    ScopedTimer t_local_work([&, this](uint64_t us) { this->record_local_work_time(us); });

    uint32_t s_id = query.S_ID;
    uint8_t sf_type = query.SF_TYPE;
    uint8_t bit_1 = query.BIT_1;
    uint16_t data_a = query.DATA_A;

    CHECK(context.getPartitionID(s_id) == query.get_part(0));

    // Step 1: Update subscriber's BIT_1 (first byte of BITS field)
    int subscriberTableID = subscriber::tableID;
    storage->subscriber_key.S_ID = s_id;
    this->search_for_update(subscriberTableID, context.getPartitionID(s_id),
                            storage->subscriber_key, storage->subscriber_value);
    this->update(subscriberTableID, context.getPartitionID(s_id),
                 storage->subscriber_key, storage->subscriber_value);

    // Step 2: Update special_facility's DATA_A
    int specialFacilityTableID = special_facility::tableID;
    storage->special_facility_key.S_ID = s_id;
    storage->special_facility_key.SF_TYPE = sf_type;
    this->search_for_update(specialFacilityTableID, context.getPartitionID(s_id),
                            storage->special_facility_key, storage->special_facility_value);
    this->update(specialFacilityTableID, context.getPartitionID(s_id),
                 storage->special_facility_key, storage->special_facility_value);

    t_local_work.end();
    if (this->execute_access_requests(worker_id)) {
      return TransactionResult::ABORT;
    }
    t_local_work.reset();

    // Update BIT_1 (first byte of BITS field)
    // BITS is a FixedString<2>, we modify the first character
    char bits_data[SUBSCRIBER_BITS_SIZE + 1];
    std::memcpy(bits_data, storage->subscriber_value.BITS.c_str(), SUBSCRIBER_BITS_SIZE);
    bits_data[0] = bit_1 ? '1' : '0';
    bits_data[SUBSCRIBER_BITS_SIZE] = '\0';
    storage->subscriber_value.BITS.assign(bits_data);

    // Update DATA_A
    storage->special_facility_value.DATA_A = data_a;

    return TransactionResult::READY_TO_COMMIT;
  }

  void reset_query() override {
    query = makeUpdateSubscriberDataQuery()(context, partition_id, random);
  }

 private:
  DatabaseType &db;
  const ContextType &context;
  RandomType random;
  Storage *storage = nullptr;
  std::size_t partition_id;
  UpdateSubscriberDataQuery query;
};

// InsertCallForwarding - Insert into call_forwarding table (2% of transactions)
template <class Transaction>
class InsertCallForwarding : public Transaction {
 public:
  using DatabaseType = Database;
  using ContextType = typename DatabaseType::ContextType;
  using RandomType = typename DatabaseType::RandomType;
  using StorageType = Storage;

  InsertCallForwarding(std::size_t host_id, std::size_t partition_id,
                       DatabaseType &db, const ContextType &context, RandomType &random,
                       Partitioner &partitioner, std::size_t ith_replica = 0)
      : Transaction(host_id, partition_id, partitioner, ith_replica),
        db(db),
        context(context),
        random(random),
        partition_id(partition_id),
        query(makeInsertCallForwardingQuery()(context, partition_id, random)) {
    storage = get_storage();
  }

  virtual ~InsertCallForwarding() {
    put_storage(storage);
    storage = nullptr;
  }

  virtual int32_t get_partition_count() override { return query.number_of_parts(); }

  virtual int32_t get_partition(int ith_partition) override {
    return query.get_part(ith_partition);
  }

  virtual int32_t get_partition_granule_count(int ith_partition) override {
    (void)ith_partition;
    return 0;
  }

  virtual int32_t get_granule(int ith_partition, int j) override {
    (void)ith_partition;
    (void)j;
    return 0;
  }

  virtual bool is_single_partition() override { return query.cross_partition == false; }

  virtual const std::string serialize(std::size_t ith_replica = 0) override {
    std::string res;
    Encoder encoder(res);
    encoder << this->transaction_id << this->straggler_wait_time << ith_replica
            << this->txn_random_seed_start << partition_id << 0;
    encoder << get_partition_count();
    Transaction::serialize_lock_status(encoder);
    return res;
  }

  TransactionResult execute(std::size_t worker_id) override {
    storage->cleanup();
    ScopedTimer t_local_work([&, this](uint64_t us) { this->record_local_work_time(us); });

    uint32_t s_id = query.S_ID;
    uint8_t sf_type = query.SF_TYPE;
    uint8_t start_time = query.START_TIME;
    uint8_t end_time = query.END_TIME;

    CHECK(context.getPartitionID(s_id) == query.get_part(0));

    // Step 1: Check if special_facility exists (read for validation)
    int specialFacilityTableID = special_facility::tableID;
    storage->special_facility_key.S_ID = s_id;
    storage->special_facility_key.SF_TYPE = sf_type;
    this->search_for_read(specialFacilityTableID, context.getPartitionID(s_id),
                          storage->special_facility_key, storage->special_facility_value);

    t_local_work.end();
    if (this->execute_access_requests(worker_id)) {
      // special_facility doesn't exist - abort
      return TransactionResult::ABORT_NORETRY;
    }
    t_local_work.reset();

    // Step 2: Insert into call_forwarding
    int callForwardingTableID = call_forwarding::tableID;
    storage->call_forwarding_key.S_ID = s_id;
    storage->call_forwarding_key.SF_TYPE = sf_type;
    storage->call_forwarding_key.START_TIME = start_time;
    
    storage->call_forwarding_value.END_TIME = end_time;
    // Generate random NUMBERX
    std::stringstream numberx;
    numberx << std::setw(15) << std::setfill('0') << random.uniform_dist(0, 999999999);
    storage->call_forwarding_value.NUMBERX.assign(numberx.str());

    this->insert_row(callForwardingTableID, context.getPartitionID(s_id),
                     storage->call_forwarding_key, storage->call_forwarding_value, true);

    t_local_work.end();
    if (this->execute_access_requests(worker_id)) {
      // Insert failed (likely duplicate key) - acceptable per TATP spec
      return TransactionResult::ABORT_NORETRY;
    }
    t_local_work.reset();

    return TransactionResult::READY_TO_COMMIT;
  }

  void reset_query() override {
    query = makeInsertCallForwardingQuery()(context, partition_id, random);
  }

 private:
  DatabaseType &db;
  const ContextType &context;
  RandomType random;
  Storage *storage = nullptr;
  std::size_t partition_id;
  InsertCallForwardingQuery query;
};

// DeleteCallForwarding - Delete from call_forwarding table (2% of transactions)
template <class Transaction>
class DeleteCallForwarding : public Transaction {
 public:
  using DatabaseType = Database;
  using ContextType = typename DatabaseType::ContextType;
  using RandomType = typename DatabaseType::RandomType;
  using StorageType = Storage;

  DeleteCallForwarding(std::size_t host_id, std::size_t partition_id,
                       DatabaseType &db, const ContextType &context, RandomType &random,
                       Partitioner &partitioner, std::size_t ith_replica = 0)
      : Transaction(host_id, partition_id, partitioner, ith_replica),
        db(db),
        context(context),
        random(random),
        partition_id(partition_id),
        query(makeDeleteCallForwardingQuery()(context, partition_id, random)) {
    storage = get_storage();
  }

  virtual ~DeleteCallForwarding() {
    put_storage(storage);
    storage = nullptr;
  }

  virtual int32_t get_partition_count() override { return query.number_of_parts(); }

  virtual int32_t get_partition(int ith_partition) override {
    return query.get_part(ith_partition);
  }

  virtual int32_t get_partition_granule_count(int ith_partition) override {
    (void)ith_partition;
    return 0;
  }

  virtual int32_t get_granule(int ith_partition, int j) override {
    (void)ith_partition;
    (void)j;
    return 0;
  }

  virtual bool is_single_partition() override { return query.cross_partition == false; }

  virtual const std::string serialize(std::size_t ith_replica = 0) override {
    std::string res;
    Encoder encoder(res);
    encoder << this->transaction_id << this->straggler_wait_time << ith_replica
            << this->txn_random_seed_start << partition_id << 0;
    encoder << get_partition_count();
    Transaction::serialize_lock_status(encoder);
    return res;
  }

  TransactionResult execute(std::size_t worker_id) override {
    storage->cleanup();
    ScopedTimer t_local_work([&, this](uint64_t us) { this->record_local_work_time(us); });

    uint32_t s_id = query.S_ID;
    uint8_t sf_type = query.SF_TYPE;
    uint8_t start_time = query.START_TIME;

    CHECK(context.getPartitionID(s_id) == query.get_part(0));

    // Delete from call_forwarding
    int callForwardingTableID = call_forwarding::tableID;
    storage->call_forwarding_key.S_ID = s_id;
    storage->call_forwarding_key.SF_TYPE = sf_type;
    storage->call_forwarding_key.START_TIME = start_time;

    // TODO: search_for_delete or scan_for_delete?
    this->delete_row(callForwardingTableID, context.getPartitionID(s_id),
                     storage->call_forwarding_key);

    t_local_work.end();
    if (this->execute_access_requests(worker_id)) {
      // Delete failed (record doesn't exist) - acceptable per TATP spec
      return TransactionResult::ABORT_NORETRY;
    }
    t_local_work.reset();

    return TransactionResult::READY_TO_COMMIT;
  }

  void reset_query() override {
    query = makeDeleteCallForwardingQuery()(context, partition_id, random);
  }

 private:
  DatabaseType &db;
  const ContextType &context;
  RandomType random;
  Storage *storage = nullptr;
  std::size_t partition_id;
  DeleteCallForwardingQuery query;
};

}  // namespace tatp

}  // namespace star
