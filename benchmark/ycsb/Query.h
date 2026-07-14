//
// Created by Yi Lu on 7/19/18.
//

#pragma once

#include "benchmark/ycsb/Context.h"
#include "benchmark/ycsb/Random.h"
#include "common/Zipf.h"
#include "core/Partitioner.h"

namespace star {

extern bool warmed_up;

namespace ycsb {

inline uint32_t zipf_rank_to_balanced_global_key_id(const Context &context, uint32_t zipf_rank) {
  DCHECK(context.partition_num > 0);
  DCHECK(context.keysPerPartition > 0);
  DCHECK(zipf_rank < context.total_keys());

  if (context.strategy == PartitionStrategy::ROUND_ROBIN) {
    // ROUND_ROBIN already interleaves adjacent key IDs across partitions.
    return zipf_rank;
  }

  // RANGE layout stores contiguous key ranges per partition. Interleave Zipf ranks across
  // partitions so low-rank hotspots do not collapse into partition 0.
  uint32_t partition_id = zipf_rank % context.partition_num;
  uint32_t local_key = zipf_rank / context.partition_num;
  DCHECK(local_key < context.keysPerPartition);
  return static_cast<uint32_t>(context.getGlobalKeyID(local_key, partition_id));
}

inline uint32_t sample_global_key_id(const Context &context, Random &random) {
  const auto total_keys = context.total_keys();
  DCHECK(total_keys > 0);

  if (context.isUniform) {
    return static_cast<uint32_t>(random.uniform_dist(0, static_cast<uint64_t>(total_keys) - 1));
  }

  uint32_t zipf_rank = Zipf::globalZipf().value(random.next_double());
  return zipf_rank_to_balanced_global_key_id(context, zipf_rank);
}

template <std::size_t N>
struct RMWQuery {
  int32_t Y_KEY[N];
  bool UPDATE[N];
  bool cross_partition;
};

template <std::size_t N>
class makeRMWQuery {
 public:
  RMWQuery<N> operator()(const Context &context, uint32_t partitionID, Random &random,
                         const Partitioner &) const {
    RMWQuery<N> query;
    query.cross_partition = false;
    int readOnly = random.uniform_dist(1, 100);
    if (context.global_key_space) {
      for (auto i = 0u; i < N; i++) {
        // read or write
        if (readOnly <= context.readOnlyTransaction) {
          query.UPDATE[i] = false;
        } else {
          int readOrWrite = random.uniform_dist(1, 100);
          if (readOrWrite <= context.readWriteRatio) {
            query.UPDATE[i] = false;
          } else {
            query.UPDATE[i] = true;
          }
        }

        bool retry;
        do {
          retry = false;
          query.Y_KEY[i] = sample_global_key_id(context, random);
          for (auto k = 0u; k < i; k++) {
            if (query.Y_KEY[k] == query.Y_KEY[i]) {
              retry = true;
              break;
            }
          }
        } while (retry);

        if (!query.cross_partition && context.getPartitionID(query.Y_KEY[i]) != partitionID) {
          query.cross_partition = true;
        }
      }
      return query;
    }

    int crossPartition = random.uniform_dist(1, 100);
    // int crossPartitionPartNum = context.crossPartitionPartNum;
    // int crossPartitionPartNum = random.uniform_dist(2, context.crossPartitionPartNum);
    for (auto i = 0u; i < N; i++) {
      // read or write

      if (readOnly <= context.readOnlyTransaction) {
        query.UPDATE[i] = false;
      } else {
        int readOrWrite = random.uniform_dist(1, 100);
        if (readOrWrite <= context.readWriteRatio) {
          query.UPDATE[i] = false;
        } else {
          query.UPDATE[i] = true;
        }
      }

      uint32_t key;

      // generate a key in a partition
      bool retry;
      do {
        retry = false;

        if (context.isUniform) {
          key = random.uniform_dist(0, static_cast<uint32_t>(context.keysPerPartition) - 1);
        } else {
          key = Zipf::globalZipf().value(random.next_double());
        }

        int32_t newPartitionID = partitionID;
        if (crossPartition <= context.crossPartitionProbability && context.partition_num > 1) {
          newPartitionID = random.uniform_dist(0, context.partition_num - 1);
        }

        // get the global key based on the generated partition ID
        query.Y_KEY[i] = context.getGlobalKeyID(key, newPartitionID);
        if (!query.cross_partition && newPartitionID != partitionID) {
          query.cross_partition = true;
        }

        for (auto k = 0u; k < i; k++) {
          if (query.Y_KEY[k] == query.Y_KEY[i]) {
            retry = true;
            break;
          }
        }
      } while (retry);
    }
    return query;
  }
};

template <std::size_t N>
struct ScanQuery {
  int32_t Y_KEY[N];
  uint64_t scan_len;
  bool cross_partition;
};

template <std::size_t N>
class makeScanQuery {
 public:
  ScanQuery<N> operator()(const Context &context, uint32_t partitionID, Random &random,
                          const Partitioner &) const {
    ScanQuery<N> query;
    query.scan_len = 10;  // scan len is 10
    query.cross_partition = false;
    if (context.global_key_space) {
      for (auto i = 0u; i < N; i++) {
        bool retry;
        do {
          retry = false;
          query.Y_KEY[i] = sample_global_key_id(context, random);
          for (auto k = 0u; k < i; k++) {
            if (query.Y_KEY[k] == query.Y_KEY[i]) {
              retry = true;
              break;
            }
          }
        } while (retry);

        if (!query.cross_partition && context.getPartitionID(query.Y_KEY[i]) != partitionID) {
          query.cross_partition = true;
        }
      }
      return query;
    }

    int crossPartition = random.uniform_dist(1, 100);
    // int crossPartitionPartNum = context.crossPartitionPartNum;
    // int crossPartitionPartNum = random.uniform_dist(2, context.crossPartitionPartNum);
    for (auto i = 0u; i < N; i++) {
      uint32_t key;

      // generate a key in a partition
      bool retry;
      do {
        retry = false;

        if (context.isUniform) {
          key = random.uniform_dist(0, static_cast<uint32_t>(context.keysPerPartition) - 1);
        } else {
          key = Zipf::globalZipf().value(random.next_double());
        }

        int32_t newPartitionID = partitionID;
        if (crossPartition <= context.crossPartitionProbability && context.partition_num > 1) {
          newPartitionID = random.uniform_dist(0, context.partition_num - 1);
        }

        // get the global key based on the generated partition ID
        query.Y_KEY[i] = context.getGlobalKeyID(key, newPartitionID);
        if (!query.cross_partition && newPartitionID != partitionID) {
          query.cross_partition = true;
        }

        for (auto k = 0u; k < i; k++) {
          if (query.Y_KEY[k] == query.Y_KEY[i]) {
            retry = true;
            break;
          }
        }
      } while (retry);
    }
    return query;
  }
};

template <std::size_t N>
struct InsertQuery {
  int32_t Y_KEY[N];
  uint64_t scan_len;
  bool cross_partition;
};

template <std::size_t N>
class makeInsertQuery {
 public:
  InsertQuery<N> operator()(const Context &context, uint32_t partitionID, Random &random,
                            const Partitioner &) const {
    InsertQuery<N> query;
    query.scan_len = 10;  // scan len is 10
    query.cross_partition = false;
    if (context.global_key_space) {
      for (auto i = 0u; i < N; i++) {
        bool retry = false;
        do {
          retry = false;
          uint32_t candidate_key = sample_global_key_id(context, random);
          auto candidate_local_key = context.getLocalKeyID(candidate_key);
          if ((candidate_local_key + query.scan_len) >= context.keysPerPartition) {
            retry = true;
            continue;
          }

          for (auto k = 0u; k < i; k++) {
            if (query.Y_KEY[k] == candidate_key) {
              retry = true;
              break;
            }
          }

          if (!retry) {
            query.Y_KEY[i] = candidate_key;
            if (!query.cross_partition && context.getPartitionID(candidate_key) != partitionID) {
              query.cross_partition = true;
            }
          }
        } while (retry);
      }

      return query;
    }

    int crossPartition = random.uniform_dist(1, 100);

    for (auto i = 0u; i < N; i++) {
      bool retry = false;
      do {
        retry = false;

        uint32_t key = 0;

        // generate a key in a partition
        while (true) {
          if (context.isUniform) {
            key = random.uniform_dist(0, static_cast<uint32_t>(context.keysPerPartition) - 1);
          } else {
            key = Zipf::globalZipf().value(random.next_double());
          }

          // we do not want to insert extra keys into the database
          // we just want to fix missing holes
          if ((key + query.scan_len) >= context.keysPerPartition) {
            continue;
          } else {
            break;
          }
        }
        CHECK((key + query.scan_len) < context.keysPerPartition);

        int32_t newPartitionID = partitionID;
        if (crossPartition <= context.crossPartitionProbability && context.partition_num > 1) {
          newPartitionID = random.uniform_dist(0, context.partition_num - 1);
        }

        auto candidate_key = context.getGlobalKeyID(key, newPartitionID);
        for (auto k = 0u; k < i; k++) {
          if (query.Y_KEY[k] == candidate_key) {
            retry = true;
            break;
          }
        }

        if (!retry) {
          query.Y_KEY[i] = candidate_key;
          if (!query.cross_partition && newPartitionID != partitionID) {
            query.cross_partition = true;
          }
        }
      } while (retry);
    }

    return query;
  }
};

template <std::size_t N>
struct DeleteQuery {
  int32_t Y_KEY[N];
  uint64_t scan_len;
  bool cross_partition;
};

template <std::size_t N>
class makeDeleteQuery {
 public:
  DeleteQuery<N> operator()(const Context &context, uint32_t partitionID, Random &random,
                            const Partitioner &) const {
    DeleteQuery<N> query;
    query.scan_len = 1;  // scan len is 1, since we delete the first tuple only
    query.cross_partition = false;
    if (context.global_key_space) {
      for (auto i = 0u; i < N; i++) {
        bool retry = false;
        do {
          retry = false;
          uint32_t candidate_key = sample_global_key_id(context, random);
          for (auto k = 0u; k < i; k++) {
            if (query.Y_KEY[k] == candidate_key) {
              retry = true;
              break;
            }
          }

          if (!retry) {
            query.Y_KEY[i] = candidate_key;
            if (!query.cross_partition && context.getPartitionID(candidate_key) != partitionID) {
              query.cross_partition = true;
            }
          }
        } while (retry);
      }

      return query;
    }

    int crossPartition = random.uniform_dist(1, 100);

    for (auto i = 0u; i < N; i++) {
      bool retry = false;
      do {
        retry = false;

        uint32_t key = 0;

        // generate a key in a partition
        if (context.isUniform) {
          key = random.uniform_dist(0, static_cast<uint32_t>(context.keysPerPartition) - 1);
        } else {
          key = Zipf::globalZipf().value(random.next_double());
        }

        int32_t newPartitionID = partitionID;
        if (crossPartition <= context.crossPartitionProbability && context.partition_num > 1) {
          newPartitionID = random.uniform_dist(0, context.partition_num - 1);
        }

        auto candidate_key = context.getGlobalKeyID(key, newPartitionID);
        for (auto k = 0u; k < i; k++) {
          if (query.Y_KEY[k] == candidate_key) {
            retry = true;
            break;
          }
        }

        if (!retry) {
          query.Y_KEY[i] = candidate_key;
          if (!query.cross_partition && newPartitionID != partitionID) {
            query.cross_partition = true;
          }
        }
      } while (retry);
    }

    return query;
  }
};

}  // namespace ycsb
}  // namespace star
