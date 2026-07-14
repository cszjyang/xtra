/**
 * Coordination Directory Hash Collision Simulator
 *
 * This program simulates hash collisions in the coordination directory to help validate
 * the design and understand load factor behavior under different configurations.
 *
 * Features:
 * - Adjustable coordination directory size (e.g., 100MB, 50MB)
 * - Adjustable lock entry size (e.g., 8B, 4B)
 * - Multiple hash functions (MurmurHash3, identity, modulo, etc.)
 * - Configurable stride/stripe for address generation
 * - Statistics: collisions, max chain length, load factor
 */

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <iomanip>
#include <iostream>
#include <unordered_map>
#include <vector>

// ============================================================================
// Hash Functions
// ============================================================================

/**
 * MurmurHash3 64-bit finalizer (from CoordDir.h)
 */
uint64_t hash_murmur3_finalizer(uint64_t key) {
  key ^= key >> 33;
  key *= 0xff51afd7ed558ccdULL;
  key ^= key >> 29;
  key *= 0xc4ceb9fe1a85ec53ULL;
  key ^= key >> 32;
  return key;
}

/**
 * Identity hash (no hashing, just return the key)
 */
uint64_t hash_identity(uint64_t key) {
  return key;
}

/**
 * Simple modulo hash (key % large_prime)
 */
uint64_t hash_modulo(uint64_t key) {
  return key % 1000000007ULL;
}

/**
 * FNV-1a hash (alternative hash function)
 */
uint64_t hash_fnv1a(uint64_t key) {
  const uint64_t FNV_offset_basis = 14695981039346656037ULL;
  const uint64_t FNV_prime = 1099511628211ULL;

  uint64_t hash = FNV_offset_basis;
  for (int i = 0; i < 8; i++) {
    hash ^= (key & 0xFF);
    hash *= FNV_prime;
    key >>= 8;
  }
  return hash;
}

/**
 * xxHash-inspired simple hash
 */
uint64_t hash_xxhash_simple(uint64_t key) {
  const uint64_t PRIME64_1 = 11400714785074694791ULL;
  const uint64_t PRIME64_2 = 14029467366897019727ULL;
  const uint64_t PRIME64_3 = 1609587929392839161ULL;

  key ^= key >> 33;
  key *= PRIME64_2;
  key ^= key >> 29;
  key *= PRIME64_3;
  key ^= key >> 32;
  return key;
}

/**
 * xxHash3 64-bit hash function
 */
static inline uint64_t xxhash3_64bits(uint64_t key) {
  // Constants derived from the secret used by the reference xxHash3 implementation.
  const uint64_t PRIME1 = 0x9E3779B185EBCA87ULL;
  const uint64_t PRIME2 = 0xC2B2AE3D27D4EB4FULL;
  const uint64_t PRIME3 = 0x165667B19E3779F9ULL;
  const uint64_t PRIME4 = 0x85EBCA77C2B2AE63ULL;
  const uint64_t PRIME5 = 0x27D4EB2F165667C5ULL;

  uint64_t acc = PRIME5 + 8;  // Model seed plus input length.

  // Mix the input word.
  acc += key * PRIME3;
  acc = (acc << 31) | (acc >> (64 - 31));
  acc *= PRIME1;

  // Apply the avalanche step to improve bit dispersion.
  acc ^= acc >> 33;
  acc *= PRIME2;
  acc ^= acc >> 29;
  acc *= PRIME3;
  acc ^= acc >> 32;

  return acc;
}

// ============================================================================
// Hash Function Registry
// ============================================================================

struct HashFunction {
  const char *name;
  uint64_t (*func)(uint64_t);
};

HashFunction hash_functions[] = {
    {"murmur3", hash_murmur3_finalizer},
    {"identity", hash_identity},
    {"modulo", hash_modulo},
    {"fnv1a", hash_fnv1a},
    {"xxhash", hash_xxhash_simple},
    {"xxhash3", xxhash3_64bits},
};

const int num_hash_functions = sizeof(hash_functions) / sizeof(hash_functions[0]);

// ============================================================================
// Configuration
// ============================================================================

struct Config {
  // Coordination Directory parameters
  size_t table_size_mb;     // Total table size in MB
  size_t entry_size_bytes;  // Size of each simulated coordination slot (4B or 8B)

  // Hash function
  int hash_function_index;  // Index into hash_functions array

  // Address generation parameters
  uint64_t start_address;  // Starting address (default: 0)
  uint64_t stride;         // Stride between addresses (e.g., 4KB, 8KB)
  uint64_t num_addresses;  // Number of addresses to test

  // Display options
  bool verbose;         // Print detailed statistics
  bool show_histogram;  // Show collision histogram

  Config()
      : table_size_mb(100),
        entry_size_bytes(8),
        hash_function_index(0),
        start_address(0),
        stride(4096),  // 4KB default
        num_addresses(1000000),
        verbose(false),
        show_histogram(true) {}

  size_t get_num_entries() const {
    return (table_size_mb * 1024 * 1024) / entry_size_bytes;
  }

  void print() const {
    std::cout << "Configuration:\n";
    std::cout << "  Table size:     " << table_size_mb << " MB\n";
    std::cout << "  Entry size:     " << entry_size_bytes << " bytes\n";
    std::cout << "  Num entries:    " << get_num_entries() << "\n";
    std::cout << "  Hash function:  " << hash_functions[hash_function_index].name << "\n";
    std::cout << "  Start address:  0x" << std::hex << start_address << std::dec << "\n";
    std::cout << "  Stride:         " << stride << " bytes (0x"
              << std::hex << stride << std::dec << ")\n";
    std::cout << "  Num addresses:  " << num_addresses << "\n";
    std::cout << std::endl;
  }
};

// ============================================================================
// Statistics
// ============================================================================

struct Statistics {
  size_t total_addresses;
  size_t unique_slots_used;
  size_t total_collisions;
  size_t max_collisions_per_slot;
  double load_factor;

  std::unordered_map<size_t, size_t> collision_histogram;  // slot -> count

  Statistics()
      : total_addresses(0),
        unique_slots_used(0),
        total_collisions(0),
        max_collisions_per_slot(0),
        load_factor(0.0) {}

  void compute_from_histogram(size_t num_entries) {
    unique_slots_used = collision_histogram.size();
    load_factor = static_cast<double>(unique_slots_used) / num_entries;

    total_collisions = 0;
    max_collisions_per_slot = 0;

    for (const auto &pair : collision_histogram) {
      size_t count = pair.second;
      if (count > 1) {
        total_collisions += (count - 1);  // First entry is not a collision
      }
      max_collisions_per_slot = std::max(max_collisions_per_slot, count);
    }
  }

  void print(bool show_histogram) const {
    std::cout << "\nStatistics:\n";
    std::cout << "  Total addresses tested: " << total_addresses << "\n";
    std::cout << "  Unique slots used:      " << unique_slots_used << "\n";
    std::cout << "  Load factor:            " << std::fixed << std::setprecision(6)
              << load_factor << " (" << (load_factor * 100) << "%)\n";
    std::cout << "  Total collisions:       " << total_collisions << "\n";
    std::cout << "  Max per slot:           " << max_collisions_per_slot << "\n";
    std::cout << "  Collision rate:         " << std::fixed << std::setprecision(2)
              << (static_cast<double>(total_collisions) / total_addresses * 100) << "%\n";

    if (show_histogram && !collision_histogram.empty()) {
      print_histogram();
    }
  }

  void print_histogram() const {
    // Build frequency distribution: count -> how many slots have that count
    std::unordered_map<size_t, size_t> freq_dist;
    for (const auto &pair : collision_histogram) {
      freq_dist[pair.second]++;
    }

    std::cout << "\nCollision Histogram:\n";
    std::cout << "  Entries/Slot | Num Slots | Percentage\n";
    std::cout << "  -------------|-----------|------------\n";

    // Sort by count
    std::vector<std::pair<size_t, size_t>> sorted_freq(freq_dist.begin(), freq_dist.end());
    std::sort(sorted_freq.begin(), sorted_freq.end());

    for (const auto &pair : sorted_freq) {
      size_t count = pair.first;
      size_t num_slots = pair.second;
      double percentage = static_cast<double>(num_slots) / unique_slots_used * 100;

      std::cout << "  " << std::setw(12) << count
                << " | " << std::setw(9) << num_slots
                << " | " << std::fixed << std::setprecision(2)
                << std::setw(9) << percentage << "%\n";
    }
  }
};

// ============================================================================
// Simulator
// ============================================================================

class CoordDirSimulator {
 public:
  CoordDirSimulator(const Config &config)
      : config_(config),
        num_entries_(config.get_num_entries()),
        hash_func_(hash_functions[config.hash_function_index].func) {}

  Statistics run() {
    Statistics stats;
    stats.total_addresses = config_.num_addresses;

    auto start_time = std::chrono::high_resolution_clock::now();

    // Generate addresses and compute hash slots
    for (uint64_t i = 0; i < config_.num_addresses; i++) {
      uint64_t address = config_.start_address + i * config_.stride;

      // Apply hash function
      uint64_t hash = hash_func_(address);

      // Map to table slot
      size_t slot = hash % num_entries_;

      // Record in histogram
      stats.collision_histogram[slot]++;

      // Progress indicator for large runs
      if (config_.verbose && i > 0 && i % 1000000 == 0) {
        std::cout << "  Processed " << i << " addresses...\n";
      }
    }

    auto end_time = std::chrono::high_resolution_clock::now();
    auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(end_time - start_time);

    // Compute statistics
    stats.compute_from_histogram(num_entries_);

    std::cout << "\nExecution time: " << duration.count() << " ms\n";

    return stats;
  }

 private:
  Config config_;
  size_t num_entries_;
  uint64_t (*hash_func_)(uint64_t);
};

// ============================================================================
// Main Program
// ============================================================================

void print_usage(const char *program_name) {
  std::cout << "Usage: " << program_name << " [options]\n\n";
  std::cout << "Options:\n";
  std::cout << "  -s, --size <MB>          Coordination Directory size in MB (default: 100)\n";
  std::cout << "  -e, --entry <bytes>      Entry size in bytes (default: 8)\n";
  std::cout << "  -h, --hash <name>        Hash function (default: murmur3)\n";
  std::cout << "                           Available: ";
  for (int i = 0; i < num_hash_functions; i++) {
    std::cout << hash_functions[i].name;
    if (i < num_hash_functions - 1)
      std::cout << ", ";
  }
  std::cout << "\n";
  std::cout << "  -a, --start <addr>       Start address in hex (default: 0)\n";
  std::cout << "  -t, --stride <bytes>     Stride between addresses (default: 4096)\n";
  std::cout << "  -n, --num <count>        Number of addresses to test (default: 1000000)\n";
  std::cout << "  -v, --verbose            Enable verbose output\n";
  std::cout << "  --no-histogram           Disable histogram display\n";
  std::cout << "  --help                   Show this help message\n\n";
  std::cout << "Examples:\n";
  std::cout << "  # Test with 100MB table, 8B entries, 4KB stride\n";
  std::cout << "  " << program_name << " -s 100 -e 8 -t 4096 -n 1000000\n\n";
  std::cout << "  # Test with 50MB table, 4B entries, 8KB stride, different hash\n";
  std::cout << "  " << program_name << " -s 50 -e 4 -t 8192 -h fnv1a\n\n";
  std::cout << "  # Simulate CXL nodes starting at 0x100000000 with 2MB stride\n";
  std::cout << "  " << program_name << " -a 100000000 -t 2097152 -n 500000\n";
}

int main(int argc, char *argv[]) {
  Config config;

  // Parse command line arguments
  for (int i = 1; i < argc; i++) {
    std::string arg = argv[i];

    if (arg == "--help") {
      print_usage(argv[0]);
      return 0;
    } else if (arg == "-s" || arg == "--size") {
      if (i + 1 < argc) {
        config.table_size_mb = std::stoull(argv[++i]);
      }
    } else if (arg == "-e" || arg == "--entry") {
      if (i + 1 < argc) {
        config.entry_size_bytes = std::stoull(argv[++i]);
      }
    } else if (arg == "-h" || arg == "--hash") {
      if (i + 1 < argc) {
        std::string hash_name = argv[++i];
        bool found = false;
        for (int j = 0; j < num_hash_functions; j++) {
          if (hash_name == hash_functions[j].name) {
            config.hash_function_index = j;
            found = true;
            break;
          }
        }
        if (!found) {
          std::cerr << "Error: Unknown hash function '" << hash_name << "'\n";
          return 1;
        }
      }
    } else if (arg == "-a" || arg == "--start") {
      if (i + 1 < argc) {
        config.start_address = std::stoull(argv[++i], nullptr, 16);
      }
    } else if (arg == "-t" || arg == "--stride") {
      if (i + 1 < argc) {
        config.stride = std::stoull(argv[++i]);
      }
    } else if (arg == "-n" || arg == "--num") {
      if (i + 1 < argc) {
        config.num_addresses = std::stoull(argv[++i]);
      }
    } else if (arg == "-v" || arg == "--verbose") {
      config.verbose = true;
    } else if (arg == "--no-histogram") {
      config.show_histogram = false;
    } else {
      std::cerr << "Error: Unknown option '" << arg << "'\n";
      print_usage(argv[0]);
      return 1;
    }
  }

  // Print configuration
  std::cout << "Coordination Directory Hash Collision Simulator\n";
  std::cout << "====================================\n\n";
  config.print();

  // Run simulation
  CoordDirSimulator simulator(config);
  Statistics stats = simulator.run();

  // Print results
  stats.print(config.show_histogram);

  return 0;
}
