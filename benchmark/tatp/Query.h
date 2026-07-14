//
// Created by Yi Lu on 7/19/18.
//

#pragma once

#include <iomanip>
#include <sstream>

#include "benchmark/tatp/Context.h"
#include "benchmark/tatp/Random.h"
#include "benchmark/tatp/Schema.h"
#include "common/Zipf.h"

namespace star {
namespace tatp {

struct GetSubscriberDataQuery {
  uint32_t S_ID;
  bool is_search_by_sub_nbr;  // true: search by SUB_NBR (65%), false: search by S_ID (35%)
  FixedString<SUBSCRIBER_SUB_NBR> SUB_NBR;  // used when is_search_by_sub_nbr is true
  
  bool cross_partition;
  int parts[5];
  int num_parts = 0;

  int32_t get_part(int i) {
    DCHECK(i < num_parts);
    return parts[i];
  }


  int number_of_parts() { return num_parts; }
};

class makeGetSubscriberDataQuery {
 public:
  GetSubscriberDataQuery operator()(const Context &context, uint32_t partitionID,
                                   Random &random) const {
    GetSubscriberDataQuery query;
    query.num_parts = 1;

    int crossPartition = random.uniform_dist(1, 100);

    // Decide whether to access a remote partition based on crossPartitionProbability
    if (crossPartition <= context.crossPartitionProbability && context.partition_num > 1) {
      // Force selection of a remote partition (not the local one)
      uint32_t remote_offset = random.uniform_dist(1, static_cast<uint32_t>(context.partition_num) - 1);
      query.parts[0] = (partitionID + remote_offset) % context.partition_num;
      query.cross_partition = true;
    } else {
      // Pick the local partition
      query.parts[0] = partitionID;
      query.cross_partition = false;
    }

    uint32_t subscriber_id = 0;

    // generate a subscriber ID within the selected partition
    if (context.isUniform) {
      subscriber_id =
          random.uniform_dist(0, static_cast<uint32_t>(context.numSubScriberPerPartition) - 1);
    } else {
      subscriber_id = Zipf::globalZipf().value(random.next_double());
    }

    // get the global key based on the selected partition ID
    subscriber_id = context.getGlobalAccountID(subscriber_id, query.parts[0]);

    query.S_ID = subscriber_id;

    // Per TATP spec: 65% of queries use SUB_NBR (secondary index), 35% use S_ID (primary key)
    int lookup_type = random.uniform_dist(1, 100);
    if (lookup_type <= 65) {
      query.is_search_by_sub_nbr = true;
      // Generate SUB_NBR from S_ID (same format as Database.h initialization)
      std::stringstream sub_nbr;
      sub_nbr << std::setw(15) << std::setfill('0') << subscriber_id;
      query.SUB_NBR.assign(sub_nbr.str());
    } else {
      query.is_search_by_sub_nbr = false;
    }

    return query;
  }
};

struct GetAccessDataQuery {
  uint32_t S_ID;
  uint8_t AI_TYPE;

  bool cross_partition;
  int parts[5];
  int num_parts = 0;

  int32_t get_part(int i) {
    DCHECK(i < num_parts);
    return parts[i];
  }


  int number_of_parts() { return num_parts; }
};

class makeGetAccessDataQuery {
 public:
  GetAccessDataQuery operator()(const Context &context, uint32_t partitionID,
                                Random &random) const {
    GetAccessDataQuery query;
    query.num_parts = 1;
    int crossPartition = random.uniform_dist(1, 100);

    // Decide whether to access a remote partition
    if (crossPartition <= context.crossPartitionProbability && context.partition_num > 1) {
      // Force selection of a remote partition (not the local one)
      uint32_t remote_offset = random.uniform_dist(1, static_cast<uint32_t>(context.partition_num) - 1);
      query.parts[0] = (partitionID + remote_offset) % context.partition_num;
      query.cross_partition = true;
    } else {
      query.parts[0] = partitionID;
      query.cross_partition = false;
    }

    uint32_t subscriber_id = 0;

    // generate a subscriber ID within the selected partition
    if (context.isUniform) {
      subscriber_id =
          random.uniform_dist(0, static_cast<uint32_t>(context.numSubScriberPerPartition) - 1);
    } else {
      subscriber_id = Zipf::globalZipf().value(random.next_double());
    }

    // get the global key based on the selected partition ID
    subscriber_id = context.getGlobalAccountID(subscriber_id, query.parts[0]);

    query.S_ID = subscriber_id;

    // generate ai_type
    query.AI_TYPE = random.uniform_dist(1, 4);

    return query;
  }
};

// GetNewDestination - read special_facility and call_forwarding
struct GetNewDestinationQuery {
  uint32_t S_ID;
  uint8_t SF_TYPE;
  uint8_t START_TIME;
  uint8_t END_TIME;

  bool cross_partition;
  int parts[5];
  int num_parts = 0;

  int32_t get_part(int i) {
    DCHECK(i < num_parts);
    return parts[i];
  }
  int number_of_parts() { return num_parts; }
};

class makeGetNewDestinationQuery {
 public:
  GetNewDestinationQuery operator()(const Context &context, uint32_t partitionID,
                                    Random &random) const {
    GetNewDestinationQuery query;
    query.num_parts = 1;

    int crossPartition = random.uniform_dist(1, 100);
    if (crossPartition <= context.crossPartitionProbability && context.partition_num > 1) {
      // Force selection of a remote partition (not the local one)
      uint32_t remote_offset = random.uniform_dist(1, static_cast<uint32_t>(context.partition_num) - 1);
      query.parts[0] = (partitionID + remote_offset) % context.partition_num;
      query.cross_partition = true;
    } else {
      query.parts[0] = partitionID;
      query.cross_partition = false;
    }

    uint32_t subscriber_id = context.isUniform
                                 ? random.uniform_dist(0, static_cast<uint32_t>(context.numSubScriberPerPartition) - 1)
                                 : Zipf::globalZipf().value(random.next_double());
    query.S_ID = context.getGlobalAccountID(subscriber_id, query.parts[0]);
    query.SF_TYPE = random.uniform_dist(1, 4);
    query.START_TIME = random.uniform_dist(0, 2) * 8;  // 0, 8, or 16
    query.END_TIME = query.START_TIME + random.uniform_dist(1, 8);

    return query;
  }
};

// UpdateLocation - update subscriber vlr_location (via secondary index lookup)
struct UpdateLocationQuery {
  uint32_t S_ID;
  uint32_t VLR_LOCATION;
  bool is_search_by_sub_nbr;  // true: search by SUB_NBR (secondary index)
  FixedString<SUBSCRIBER_SUB_NBR> SUB_NBR;  // used when is_search_by_sub_nbr is true

  bool cross_partition;
  int parts[5];
  int num_parts = 0;

  int32_t get_part(int i) {
    DCHECK(i < num_parts);
    return parts[i];
  }
  int number_of_parts() { return num_parts; }
};

class makeUpdateLocationQuery {
 public:
  UpdateLocationQuery operator()(const Context &context, uint32_t partitionID,
                                 Random &random) const {
    UpdateLocationQuery query;
    query.num_parts = 1;

    int crossPartition = random.uniform_dist(1, 100);
    if (crossPartition <= context.crossPartitionProbability && context.partition_num > 1) {
      // Force selection of a remote partition (not the local one)
      uint32_t remote_offset = random.uniform_dist(1, static_cast<uint32_t>(context.partition_num) - 1);
      query.parts[0] = (partitionID + remote_offset) % context.partition_num;
      query.cross_partition = true;
    } else {
      query.parts[0] = partitionID;
      query.cross_partition = false;
    }

    uint32_t subscriber_id = context.isUniform
                                 ? random.uniform_dist(0, static_cast<uint32_t>(context.numSubScriberPerPartition) - 1)
                                 : Zipf::globalZipf().value(random.next_double());
    query.S_ID = context.getGlobalAccountID(subscriber_id, query.parts[0]);
    query.VLR_LOCATION = random.uniform_dist(0, UINT32_MAX);

    // Per TATP spec: UpdateLocation uses SUB_NBR (secondary index) for lookup
    // Using 100% secondary index lookup as per spec
    query.is_search_by_sub_nbr = true;
    std::stringstream sub_nbr;
    sub_nbr << std::setw(15) << std::setfill('0') << query.S_ID;
    query.SUB_NBR.assign(sub_nbr.str());

    return query;
  }
};

// UpdateSubscriberData - update subscriber bit_1 and special_facility data_a
struct UpdateSubscriberDataQuery {
  uint32_t S_ID;
  uint8_t SF_TYPE;
  uint8_t BIT_1;
  uint16_t DATA_A;

  bool cross_partition;
  int parts[5];
  int num_parts = 0;

  int32_t get_part(int i) {
    DCHECK(i < num_parts);
    return parts[i];
  }
  int number_of_parts() { return num_parts; }
};

class makeUpdateSubscriberDataQuery {
 public:
  UpdateSubscriberDataQuery operator()(const Context &context, uint32_t partitionID,
                                       Random &random) const {
    UpdateSubscriberDataQuery query;
    query.num_parts = 1;

    int crossPartition = random.uniform_dist(1, 100);
    if (crossPartition <= context.crossPartitionProbability && context.partition_num > 1) {
      // Force selection of a remote partition (not the local one)
      uint32_t remote_offset = random.uniform_dist(1, static_cast<uint32_t>(context.partition_num) - 1);
      query.parts[0] = (partitionID + remote_offset) % context.partition_num;
      query.cross_partition = true;
    } else {
      query.parts[0] = partitionID;
      query.cross_partition = false;
    }

    uint32_t subscriber_id = context.isUniform
                                 ? random.uniform_dist(0, static_cast<uint32_t>(context.numSubScriberPerPartition) - 1)
                                 : Zipf::globalZipf().value(random.next_double());
    query.S_ID = context.getGlobalAccountID(subscriber_id, query.parts[0]);
    query.SF_TYPE = random.uniform_dist(1, 4);
    query.BIT_1 = random.uniform_dist(0, 1);
    query.DATA_A = random.uniform_dist(0, 255);

    return query;
  }
};

// InsertCallForwarding - insert into call_forwarding
struct InsertCallForwardingQuery {
  uint32_t S_ID;
  uint8_t SF_TYPE;
  uint8_t START_TIME;
  uint8_t END_TIME;

  bool cross_partition;
  int parts[5];
  int num_parts = 0;

  int32_t get_part(int i) {
    DCHECK(i < num_parts);
    return parts[i];
  }
  int number_of_parts() { return num_parts; }
};

class makeInsertCallForwardingQuery {
 public:
  InsertCallForwardingQuery operator()(const Context &context, uint32_t partitionID,
                                       Random &random) const {
    InsertCallForwardingQuery query;
    query.num_parts = 1;

    int crossPartition = random.uniform_dist(1, 100);
    if (crossPartition <= context.crossPartitionProbability && context.partition_num > 1) {
      // Force selection of a remote partition (not the local one)
      uint32_t remote_offset = random.uniform_dist(1, static_cast<uint32_t>(context.partition_num) - 1);
      query.parts[0] = (partitionID + remote_offset) % context.partition_num;
      query.cross_partition = true;
    } else {
      query.parts[0] = partitionID;
      query.cross_partition = false;
    }

    uint32_t subscriber_id = context.isUniform
                                 ? random.uniform_dist(0, static_cast<uint32_t>(context.numSubScriberPerPartition) - 1)
                                 : Zipf::globalZipf().value(random.next_double());
    query.S_ID = context.getGlobalAccountID(subscriber_id, query.parts[0]);
    query.SF_TYPE = random.uniform_dist(1, 4);
    query.START_TIME = random.uniform_dist(0, 2) * 8;  // 0, 8, or 16
    query.END_TIME = query.START_TIME + random.uniform_dist(1, 8);

    return query;
  }
};

// DeleteCallForwarding - delete from call_forwarding
struct DeleteCallForwardingQuery {
  uint32_t S_ID;
  uint8_t SF_TYPE;
  uint8_t START_TIME;

  bool cross_partition;
  int parts[5];
  int num_parts = 0;

  int32_t get_part(int i) {
    DCHECK(i < num_parts);
    return parts[i];
  }
  int number_of_parts() { return num_parts; }
};

class makeDeleteCallForwardingQuery {
 public:
  DeleteCallForwardingQuery operator()(const Context &context, uint32_t partitionID,
                                       Random &random) const {
    DeleteCallForwardingQuery query;
    query.num_parts = 1;

    int crossPartition = random.uniform_dist(1, 100);
    if (crossPartition <= context.crossPartitionProbability && context.partition_num > 1) {
      // Force selection of a remote partition (not the local one)
      uint32_t remote_offset = random.uniform_dist(1, static_cast<uint32_t>(context.partition_num) - 1);
      query.parts[0] = (partitionID + remote_offset) % context.partition_num;
      query.cross_partition = true;
    } else {
      query.parts[0] = partitionID;
      query.cross_partition = false;
    }

    uint32_t subscriber_id = context.isUniform
                                 ? random.uniform_dist(0, static_cast<uint32_t>(context.numSubScriberPerPartition) - 1)
                                 : Zipf::globalZipf().value(random.next_double());
    query.S_ID = context.getGlobalAccountID(subscriber_id, query.parts[0]);
    query.SF_TYPE = random.uniform_dist(1, 4);
    query.START_TIME = random.uniform_dist(0, 2) * 8;  // 0, 8, or 16

    return query;
  }
};

}  // namespace tatp
}  // namespace star
