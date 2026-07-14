//
// Created by Yi Lu on 7/19/18.
//

#pragma once

#include "benchmark/smallbank/Context.h"
#include "benchmark/smallbank/Random.h"
#include "common/Zipf.h"

namespace star {
namespace smallbank {

inline uint64_t zipf_rank_to_balanced_global_account_id(const Context &context, uint64_t zipf_rank) {
  DCHECK(context.partition_num > 0);
  DCHECK(context.accountsPerPartition > 0);
  DCHECK(zipf_rank < context.totalAccounts);

  // Interleave adjacent Zipf ranks across partitions to avoid concentrating low-rank hotspots
  // in partition 0 when global account IDs are laid out in contiguous partition ranges.
  uint64_t partition_id = zipf_rank % context.partition_num;
  uint64_t local_account_id = zipf_rank / context.partition_num;
  DCHECK(local_account_id < context.accountsPerPartition);
  return context.getGlobalAccountID(local_account_id, partition_id);
}

inline uint64_t sample_global_account_id(const Context &context, Random &random) {
  if (context.isUniform) {
    return random.uniform_dist(0, static_cast<uint64_t>(context.totalAccounts) - 1);
  }

  uint64_t zipf_rank = Zipf::globalZipf().value(random.next_double());
  return zipf_rank_to_balanced_global_account_id(context, zipf_rank);
}

struct BalanceQuery {
  uint64_t account_id;
  bool cross_partition;
  int parts[5];
  int num_parts = 0;

  int32_t get_part(int i) {
    DCHECK(i < num_parts);
    return parts[i];
  }


  int number_of_parts() { return num_parts; }
};

class makeBalanceQuery {
 public:
  BalanceQuery operator()(const Context &context, uint32_t partitionID,
                          Random &random) const {
    BalanceQuery query;
    query.num_parts = 1;
    if (context.global_key_space) {
      uint64_t account_id = sample_global_account_id(context, random);

      query.parts[0] = context.getPartitionID(account_id);
      query.cross_partition = query.parts[0] != static_cast<int32_t>(partitionID);
      query.account_id = account_id;
      return query;
    }

    int crossPartition = random.uniform_dist(1, 100);

    // always pick the local partition
    query.parts[0] = partitionID;
    query.cross_partition = false;

    uint64_t account_id = 0;

    // generate an account ID in a partition
    if (context.isUniform) {
      account_id = random.uniform_dist(0, static_cast<uint64_t>(context.accountsPerPartition) - 1);
    } else {
      account_id = Zipf::globalZipf().value(random.next_double());
    }

    // get the global key based on the generated partition ID
    account_id = context.getGlobalAccountID(account_id, query.parts[0]);

    query.account_id = account_id;

    return query;
  }
};

struct DepositCheckingQuery {
  uint64_t account_id;
  float amount;
  bool cross_partition;
  int parts[5];
  int num_parts = 0;

  int32_t get_part(int i) {
    DCHECK(i < num_parts);
    return parts[i];
  }


  int number_of_parts() { return num_parts; }
};

class makeDepositCheckingQuery {
 public:
  DepositCheckingQuery operator()(const Context &context, uint32_t partitionID,
                                  Random &random) const {
    DepositCheckingQuery query;
    query.num_parts = 1;
    if (context.global_key_space) {
      uint64_t account_id = sample_global_account_id(context, random);

      query.parts[0] = context.getPartitionID(account_id);
      query.cross_partition = query.parts[0] != static_cast<int32_t>(partitionID);
      query.account_id = account_id;

      // like Motor, 1.3
      query.amount = 1.3;

      return query;
    }

    int crossPartition = random.uniform_dist(1, 100);

    // always pick the local partition
    query.parts[0] = partitionID;
    query.cross_partition = false;

    uint64_t account_id = 0;

    // generate an account ID in a partition
    if (context.isUniform) {
      account_id = random.uniform_dist(0, static_cast<uint64_t>(context.accountsPerPartition) - 1);
    } else {
      account_id = Zipf::globalZipf().value(random.next_double());
    }

    // get the global key based on the generated partition ID
    account_id = context.getGlobalAccountID(account_id, query.parts[0]);

    query.account_id = account_id;

    // like Motor, 1.3
    query.amount = 1.3;

    return query;
  }
};

struct TransactSavingQuery {
  uint64_t account_id;
  float amount;  // can be negative
  bool cross_partition;
  int parts[5];
  int num_parts = 0;

  int32_t get_part(int i) {
    DCHECK(i < num_parts);
    return parts[i];
  }


  int number_of_parts() { return num_parts; }
};

class makeTransactSavingQuery {
 public:
  TransactSavingQuery operator()(const Context &context, uint32_t partitionID,
                                 Random &random) const {
    TransactSavingQuery query;
    query.num_parts = 1;
    if (context.global_key_space) {
      uint64_t account_id = sample_global_account_id(context, random);

      query.parts[0] = context.getPartitionID(account_id);
      query.cross_partition = query.parts[0] != static_cast<int32_t>(partitionID);
      query.account_id = account_id;

      // like Motor, 20.20
      query.amount = 20.20;

      return query;
    }

    int crossPartition = random.uniform_dist(1, 100);

    // always pick the local partition
    query.parts[0] = partitionID;
    query.cross_partition = false;

    uint64_t account_id = 0;

    // generate an account ID in a partition
    if (context.isUniform) {
      account_id = random.uniform_dist(0, static_cast<uint64_t>(context.accountsPerPartition) - 1);
    } else {
      account_id = Zipf::globalZipf().value(random.next_double());
    }

    // get the global key based on the generated partition ID
    account_id = context.getGlobalAccountID(account_id, query.parts[0]);

    query.account_id = account_id;

    // like Motor, 20.20
    query.amount = 20.20;

    return query;
  }
};

struct AmalgamateQuery {
  uint64_t first_account_id;
  uint64_t second_account_id;
  bool cross_partition;
  int parts[5];
  int num_parts = 0;

  int32_t get_part(int i) {
    DCHECK(i < num_parts);
    return parts[i];
  }


  int number_of_parts() { return num_parts; }
};

class makeAmalgamateQuery {
 public:
  AmalgamateQuery operator()(const Context &context, uint32_t partitionID,
                             Random &random) const {
    AmalgamateQuery query;
    if (context.global_key_space) {
      uint64_t first_account_id = 0, second_account_id = 0;

      first_account_id = sample_global_account_id(context, random);
      while (true) {
        second_account_id = sample_global_account_id(context, random);
        if (second_account_id != first_account_id) {
          break;
        }
      }

      query.parts[0] = context.getPartitionID(first_account_id);
      query.parts[1] = context.getPartitionID(second_account_id);
      query.cross_partition = query.parts[0] != static_cast<int32_t>(partitionID) ||
                              query.parts[0] != query.parts[1];
      query.num_parts = query.cross_partition ? 2 : 1;
      query.first_account_id = first_account_id;
      query.second_account_id = second_account_id;
      return query;
    }

    int crossPartition = random.uniform_dist(1, 100);

    // the first account is always chosen from local partition
    query.parts[0] = partitionID;

    // pick the second partition
    if (crossPartition <= context.crossPartitionProbability && context.partition_num > 1) {
      // choose a different partition
      int32_t pid = -1;
      while (true) {
        pid = random.uniform_dist(0, context.partition_num - 1);
        if (pid != partitionID) {
          break;
        }
      }
      query.parts[1] = pid;
      query.cross_partition = true;
      query.num_parts = 2;
    } else {
      // choose local partition
      query.parts[1] = partitionID;
      query.cross_partition = false;
      query.num_parts = 1;
    }

    uint64_t first_account_id = 0, second_account_id = 0;

    // generate two distinct account IDs
    if (context.isUniform) {
      first_account_id =
          random.uniform_dist(0, static_cast<uint64_t>(context.accountsPerPartition) - 1);
      first_account_id = context.getGlobalAccountID(first_account_id, query.parts[0]);
      while (true) {
        second_account_id =
            random.uniform_dist(0, static_cast<uint64_t>(context.accountsPerPartition) - 1);
        second_account_id = context.getGlobalAccountID(second_account_id, query.parts[1]);
        if (second_account_id != first_account_id) {
          break;
        }
      }
    } else {
      first_account_id = Zipf::globalZipf().value(random.next_double());
      first_account_id = context.getGlobalAccountID(first_account_id, query.parts[0]);
      while (true) {
        second_account_id = Zipf::globalZipf().value(random.next_double());
        second_account_id = context.getGlobalAccountID(second_account_id, query.parts[1]);
        if (second_account_id != first_account_id) {
          break;
        }
      }
    }

    query.first_account_id = first_account_id;
    query.second_account_id = second_account_id;

    return query;
  }
};

struct WriteCheckQuery {
  uint64_t account_id;
  float amount;  // can be negative
  bool cross_partition;
  int parts[5];
  int num_parts = 0;

  int32_t get_part(int i) {
    DCHECK(i < num_parts);
    return parts[i];
  }


  int number_of_parts() { return num_parts; }
};

class makeWriteCheckQuery {
 public:
  WriteCheckQuery operator()(const Context &context, uint32_t partitionID,
                             Random &random) const {
    WriteCheckQuery query;
    query.num_parts = 1;
    if (context.global_key_space) {
      uint64_t account_id = sample_global_account_id(context, random);

      query.parts[0] = context.getPartitionID(account_id);
      query.cross_partition = query.parts[0] != static_cast<int32_t>(partitionID);
      query.account_id = account_id;

      // like Motor, 5.0
      query.amount = 5.0;

      return query;
    }

    int crossPartition = random.uniform_dist(1, 100);

    // always pick the local partition
    query.parts[0] = partitionID;
    query.cross_partition = false;

    uint64_t account_id = 0;

    // generate an account ID in a partition
    if (context.isUniform) {
      account_id = random.uniform_dist(0, static_cast<uint64_t>(context.accountsPerPartition) - 1);
    } else {
      account_id = Zipf::globalZipf().value(random.next_double());
    }

    // get the global key based on the generated partition ID
    account_id = context.getGlobalAccountID(account_id, query.parts[0]);

    query.account_id = account_id;

    // like Motor, 5.0
    query.amount = 5.0;

    return query;
  }
};

struct SendPaymentQuery {
  uint64_t first_account_id;
  uint64_t second_account_id;
  float amount;
  bool cross_partition;
  int parts[5];
  int num_parts = 0;

  int32_t get_part(int i) {
    DCHECK(i < num_parts);
    return parts[i];
  }


  int number_of_parts() { return num_parts; }
};

class makeSendPaymentQuery {
 public:
  SendPaymentQuery operator()(const Context &context, uint32_t partitionID,
                              Random &random) const {
    SendPaymentQuery query;
    if (context.global_key_space) {
      uint64_t first_account_id = 0, second_account_id = 0;

      first_account_id = sample_global_account_id(context, random);
      while (true) {
        second_account_id = sample_global_account_id(context, random);
        if (second_account_id != first_account_id) {
          break;
        }
      }

      query.parts[0] = context.getPartitionID(first_account_id);
      query.parts[1] = context.getPartitionID(second_account_id);
      query.cross_partition = query.parts[0] != static_cast<int32_t>(partitionID) ||
                              query.parts[0] != query.parts[1];
      query.num_parts = query.cross_partition ? 2 : 1;
      query.first_account_id = first_account_id;
      query.second_account_id = second_account_id;

      // like Motor, 5.0
      query.amount = 5.0;

      return query;
    }

    int crossPartition = random.uniform_dist(1, 100);

    // the first account is always chosen from local partition
    query.parts[0] = partitionID;

    // pick the second partition
    if (crossPartition <= context.crossPartitionProbability && context.partition_num > 1) {
      // choose a different partition
      int32_t pid = -1;
      while (true) {
        pid = random.uniform_dist(0, context.partition_num - 1);
        if (pid != partitionID) {
          break;
        }
      }
      query.parts[1] = pid;
      query.cross_partition = true;
      query.num_parts = 2;
    } else {
      // choose local partition
      query.parts[1] = partitionID;
      query.cross_partition = false;
      query.num_parts = 1;
    }

    uint64_t first_account_id = 0, second_account_id = 0;

    // generate two distinct account IDs
    if (context.isUniform) {
      first_account_id =
          random.uniform_dist(0, static_cast<uint64_t>(context.accountsPerPartition) - 1);
      first_account_id = context.getGlobalAccountID(first_account_id, query.parts[0]);
      while (true) {
        second_account_id =
            random.uniform_dist(0, static_cast<uint64_t>(context.accountsPerPartition) - 1);
        second_account_id = context.getGlobalAccountID(second_account_id, query.parts[1]);
        if (second_account_id != first_account_id) {
          break;
        }
      }
    } else {
      first_account_id = Zipf::globalZipf().value(random.next_double());
      first_account_id = context.getGlobalAccountID(first_account_id, query.parts[0]);
      while (true) {
        second_account_id = Zipf::globalZipf().value(random.next_double());
        second_account_id = context.getGlobalAccountID(second_account_id, query.parts[1]);
        if (second_account_id != first_account_id) {
          break;
        }
      }
    }

    query.first_account_id = first_account_id;
    query.second_account_id = second_account_id;

    // like Motor, 5.0
    query.amount = 5.0;

    return query;
  }
};

}  // namespace smallbank
}  // namespace star
