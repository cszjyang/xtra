//
// Created by Yi Lu on 8/31/18.
//

#pragma once

#include <glog/logging.h>

#include <memory>
#include <numeric>
#include <string>
#define ALL_GRANULES ((1 << 12) - 1)
namespace star {

class Partitioner {
 public:
  Partitioner(std::size_t host_id, std::size_t host_num) {
    DCHECK(host_id < host_num);
    this->host_id = host_id;
    this->host_num = host_num;
  }

  virtual ~Partitioner() = default;

  std::size_t total_hosts() const { return host_num; }

  virtual std::size_t replica_num() const = 0;

  virtual bool is_replicated() const = 0;

  std::size_t get_host_id() { return host_id; }

  virtual bool has_master_partition(std::size_t partition_id) const = 0;

  virtual std::size_t num_host_for_one_replica() const { return total_hosts(); }

  virtual std::size_t master_host(std::size_t partition_id) const = 0;

  virtual std::size_t get_ith_replica_host(std::size_t partition_id, std::size_t ith) const {
    return 0;
  }

  virtual std::vector<std::size_t> get_replica_hosts(std::size_t partition_id) const {
    return {};
  }

  virtual bool is_partition_replicated_on(std::size_t partition_id,
                                          std::size_t host_id) const = 0;

  bool is_partition_replicated_on_me(std::size_t partition_id) const {
    return is_partition_replicated_on(partition_id, host_id);
  }

  virtual bool is_backup() const = 0;

 protected:
  std::size_t host_id;
  std::size_t host_num;
};

/*
 * N is the total number of replicas.
 * N is always larger than 0.
 * The N hosts from the master host have the replication for a
 * given partition.
 */

template <std::size_t N>
class HashReplicatedPartitioner : public Partitioner {
 public:
  HashReplicatedPartitioner(std::size_t host_id, std::size_t host_num)
      : Partitioner(host_id, host_num) {
    CHECK(N > 0 && N <= host_num);
  }

  ~HashReplicatedPartitioner() override = default;

  std::size_t replica_num() const override { return N; }

  bool is_replicated() const override { return N > 1; }

  bool has_master_partition(std::size_t partition_id) const override {
    return master_host(partition_id) == host_id;
  }

  std::size_t master_host(std::size_t partition_id) const override {
    return partition_id % host_num;
  }

  std::size_t get_ith_replica_host(std::size_t partition_id,
                                   std::size_t ith) const override {
    DCHECK(ith < replica_num());
    std::size_t first_replica = master_host(partition_id);
    if (ith == 0)
      return first_replica;
    std::size_t last_replica = (first_replica + N - 1) % host_num;
    if (last_replica >= first_replica) {
      return first_replica + ith;
    } else {
      return (first_replica + ith) % host_num;
      // if (first_replica + ith < host_num)
      //   return first_replica + ith;
      // else
      //   return 0 + host_num - first_replica - ith;
    }
  }

  std::vector<std::size_t> get_replica_hosts(std::size_t partition_id) const override {
    std::size_t first_replica = master_host(partition_id);
    std::size_t last_replica = (first_replica + N - 1) % host_num;
    std::vector<std::size_t> res;
    if (last_replica >= first_replica) {
      for (std::size_t i = first_replica; i <= last_replica; ++i) {
        res.push_back(i);
      }
      return res;
    } else {
      for (std::size_t i = first_replica; i < host_num; ++i) {
        res.push_back(i);
      }
      for (std::size_t i = 0; i <= last_replica; ++i) {
        res.push_back(i);
      }
    }
    DCHECK(res.size() == replica_num());
    return res;
  }

  bool is_partition_replicated_on(std::size_t partition_id,
                                  std::size_t host_id) const override {
    DCHECK(host_id < host_num);
    std::size_t first_replica = master_host(partition_id);
    std::size_t last_replica = (first_replica + N - 1) % host_num;

    if (last_replica >= first_replica) {
      return first_replica <= host_id && host_id <= last_replica;
    } else {
      return host_id >= first_replica || host_id <= last_replica;
    }
  }

  bool is_backup() const override { return false; }
};

class HStorePBPartitioner : public Partitioner {
 public:
  HStorePBPartitioner(std::size_t host_id, std::size_t host_num)
      : Partitioner(host_id, host_num) {
    CHECK(total_hosts() % 2 == 0);
    DCHECK(total_hosts() > 1);
  }

  size_t current_replica() const {
    return host_id < num_host_for_one_replica() ? 0 : 1;
  }

  std::size_t num_host_for_one_replica() const override { return total_hosts() / 2; }

  ~HStorePBPartitioner() override = default;

  std::size_t replica_num() const override { return 2; }

  bool is_replicated() const override { return true; }

  bool has_master_partition(std::size_t partition_id) const override { CHECK(false); }

  std::size_t master_host(std::size_t partition_id) const override { CHECK(false); }

  std::size_t get_ith_replica_host(std::size_t partition_id,
                                   std::size_t ith) const override {
    DCHECK(ith < replica_num());
    return partition_id % num_host_for_one_replica() +
           ith * num_host_for_one_replica();
    // std::size_t first_replica = master_host(partition_id);
    // if (ith == 0)
    //   return first_replica;
    // std::size_t last_replica = (first_replica + N - 1) % host_num;
    // if (last_replica >= first_replica) {
    //   return first_replica + ith;
    // } else {
    //   return (first_replica + ith) % host_num;
    //   // if (first_replica + ith < host_num)
    //   //   return first_replica + ith;
    //   // else
    //   //   return 0 + host_num - first_replica - ith;
    // }
  }

  std::vector<std::size_t> get_replica_hosts(std::size_t partition_id) const override {
    CHECK(false);
    return {};
  }

  bool is_partition_replicated_on(std::size_t partition_id,
                                  std::size_t host_id) const override {
    DCHECK(host_id < host_num);
    return partition_id % num_host_for_one_replica() ==
               host_id ||  // either on primary
           partition_id % num_host_for_one_replica() + num_host_for_one_replica() ==
               host_id;  // or on secondary
  }

  bool is_backup() const override { return false; }
};

using HashPartitioner = HashReplicatedPartitioner<1>;

class PrimaryBackupPartitioner : public Partitioner {
 public:
  PrimaryBackupPartitioner(std::size_t host_id, std::size_t host_num)
      : Partitioner(host_id, host_num) {
    CHECK(host_num == 2);
  }

  ~PrimaryBackupPartitioner() override = default;

  std::size_t replica_num() const override { return 2; }

  bool is_replicated() const override { return true; }

  bool has_master_partition(std::size_t partition_id) const override { return host_id == 0; }

  std::vector<std::size_t> get_replica_hosts(std::size_t partition_id) const override {
    return {0, 1};
  }

  std::size_t master_host(std::size_t partition_id) const override { return 0; }

  bool is_partition_replicated_on(std::size_t partition_id,
                                  std::size_t host_id) const override {
    DCHECK(host_id < host_num);
    return true;
  }

  bool is_backup() const override { return host_id == 1; }
};

/*
 * There are 2 replicas in the system with N hosts.
 * Host 0 has a full replica.
 * The other replica is partitioned across host 1 and host N - 1
 *
 *
 * The master partition is partition id % N.
 *
 * case 1
 * If the master partition is from host 1 to host N - 1,
 * the secondary partition is on host 0.
 *
 * case 2
 * If the master partition is on host 0,
 * the secondary partition is from host 1 to host N - 1.
 *
 */

class StarSPartitioner : public Partitioner {
 public:
  StarSPartitioner(std::size_t host_id, std::size_t host_num)
      : Partitioner(host_id, host_num) {
    CHECK(host_num >= 2);
  }

  ~StarSPartitioner() override = default;

  std::size_t replica_num() const override { return 2; }

  bool is_replicated() const override { return true; }

  bool has_master_partition(std::size_t partition_id) const override {
    return master_host(partition_id) == host_id;
  }

  std::size_t master_host(std::size_t partition_id) const override {
    return partition_id % host_num;
  }

  bool is_partition_replicated_on(std::size_t partition_id,
                                  std::size_t host_id) const override {
    DCHECK(host_id < host_num);

    auto master_id = master_host(partition_id);
    auto secondary_id = 0u;  // case 1
    if (master_id == 0) {
      secondary_id = partition_id % (host_num - 1) + 1;  // case 2
    }
    return host_id == master_id || host_id == secondary_id;
  }

  bool is_backup() const override { return false; }
};

class StarCPartitioner : public Partitioner {
 public:
  StarCPartitioner(std::size_t host_id, std::size_t host_num)
      : Partitioner(host_id, host_num) {
    CHECK(host_num >= 2);
  }

  ~StarCPartitioner() override = default;

  std::size_t replica_num() const override { return 2; }

  bool is_replicated() const override { return true; }

  bool has_master_partition(std::size_t partition_id) const override { return host_id == 0; }

  std::size_t master_host(std::size_t partition_id) const override { return 0; }

  bool is_partition_replicated_on(std::size_t partition_id,
                                  std::size_t host_id) const override {
    DCHECK(host_id < host_num);

    if (host_id == 0)
      return true;

    return host_id == (partition_id % (host_num - 1)) + 1;
  }

  bool is_backup() const override { return host_id != 0; }
};

class CalvinPartitioner : public Partitioner {
 public:
  CalvinPartitioner(std::size_t host_id, std::size_t host_num,
                    std::vector<std::size_t> replica_group_sizes)
      : Partitioner(host_id, host_num) {
    std::size_t size = 0;
    for (auto i = 0u; i < replica_group_sizes.size(); i++) {
      CHECK(replica_group_sizes[i] > 0);
      size += replica_group_sizes[i];

      if (host_id < size) {
        host_start_id = size - replica_group_sizes[i];
        replica_group_id = i;
        replica_group_size = replica_group_sizes[i];
        break;
      }
    }
    CHECK(std::accumulate(replica_group_sizes.begin(), replica_group_sizes.end(), 0u) ==
          host_num);
  }

  ~CalvinPartitioner() override = default;

  std::size_t replica_num() const override { return replica_group_size; }

  bool is_replicated() const override {
    // replica group in calvin is independent
    return false;
  }

  bool has_master_partition(std::size_t partition_id) const override {
    return master_host(partition_id) == host_id;
  }

  std::size_t master_host(std::size_t partition_id) const override {
    return partition_id % replica_group_size + host_start_id;
  }

  bool is_partition_replicated_on(std::size_t partition_id,
                                  std::size_t host_id) const override {
    // replica group in calvin is independent
    return false;
  }

  bool is_backup() const override { return false; }

 public:
  std::size_t replica_group_id;
  std::size_t replica_group_size;

 private:
  // the first host in this replica group
  std::size_t host_start_id;
};

class PartitionerFactory {
 public:
  static std::unique_ptr<Partitioner> create_partitioner(const std::string &part,
                                                         std::size_t host_id,
                                                         std::size_t host_num) {
    if (part == "hash") {
      return std::make_unique<HashPartitioner>(host_id, host_num);
    } else if (part == "hash2") {
      return std::make_unique<HashReplicatedPartitioner<2>>(host_id, host_num);
    } else if (part == "hash3") {
      return std::make_unique<HashReplicatedPartitioner<3>>(host_id, host_num);
    } else if (part == "hash4") {
      return std::make_unique<HashReplicatedPartitioner<4>>(host_id, host_num);
    } else if (part == "hash5") {
      return std::make_unique<HashReplicatedPartitioner<5>>(host_id, host_num);
    } else if (part == "hash6") {
      return std::make_unique<HashReplicatedPartitioner<6>>(host_id, host_num);
    } else if (part == "hash7") {
      return std::make_unique<HashReplicatedPartitioner<7>>(host_id, host_num);
    } else if (part == "hash8") {
      return std::make_unique<HashReplicatedPartitioner<8>>(host_id, host_num);
    } else if (part == "pb") {
      return std::make_unique<PrimaryBackupPartitioner>(host_id, host_num);
    } else if (part == "StarS") {
      return std::make_unique<StarSPartitioner>(host_id, host_num);
    } else if (part == "StarC") {
      return std::make_unique<StarCPartitioner>(host_id, host_num);
    } else if (part == "hpb") {
      return std::make_unique<HStorePBPartitioner>(host_id, host_num);
    } else if (part == "lotus") {
      return std::make_unique<HStorePBPartitioner>(host_id, host_num);
    } else {
      CHECK(false);
      return nullptr;
    }
  }
};

}  // namespace star