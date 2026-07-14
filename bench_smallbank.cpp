#include "benchmark/smallbank/Database.h"
#include "core/Host.h"
#include "core/Macros.h"

DEFINE_int32(cross_ratio, 0, "cross-partition probability for two-account transactions");
DEFINE_int32(keys, 10000000, "number of accounts in a partition");
DEFINE_double(zipf, 0, "skew factor");
DEFINE_bool(global_key_space, true, "use a single global key space across partitions");

bool do_tid_check = false;

void check_context(star::smallbank::Context &context) {
  // CXL transport supports single consumer only
  if (context.use_cxl_transport == true)
    DCHECK(context.io_thread_num == 1);
}

int main(int argc, char *argv[]) {
  google::InitGoogleLogging(argv[0]);
  google::InstallFailureSignalHandler();
  google::ParseCommandLineFlags(&argc, &argv, true);

  star::smallbank::Context context;
  SETUP_CONTEXT(context);

  context.crossPartitionProbability = FLAGS_cross_ratio;
  CHECK_GT(FLAGS_keys, 0);
  CHECK_GT(context.partition_num, 0);
  context.global_key_space = FLAGS_global_key_space;
  context.accountsPerPartition = static_cast<std::size_t>(FLAGS_keys);
  CHECK_GT(context.accountsPerPartition, 0);
  context.totalAccounts = context.accountsPerPartition * context.partition_num;

  if (FLAGS_zipf > 0) {
    context.isUniform = false;
    if (context.global_key_space) {
      star::Zipf::globalZipf().init(context.totalAccounts, FLAGS_zipf);
    } else {
      star::Zipf::globalZipf().init(context.accountsPerPartition, FLAGS_zipf);
    }
  }

  LOG(INFO) << "SmallBank Workload Parameters:";
  LOG(INFO) << "  global_key_space: " << context.global_key_space;
  LOG(INFO) << "  crossPartitionProbability: " << context.crossPartitionProbability;
  LOG(INFO) << "  accountsPerPartition: " << context.accountsPerPartition;
  LOG(INFO) << "  totalAccounts: " << context.totalAccounts;
  LOG(INFO) << "  Zipf Theta: " << FLAGS_zipf;
  if (context.global_key_space && context.crossPartitionProbability != 0) {
    LOG(WARNING) << "--cross_ratio is ignored when --global_key_space=true; cross-partition "
                    "behavior is determined by sampled global keys.";
  }

  check_context(context);

  star::smallbank::Database db;
  db.initialize(context);

  do_tid_check = false;
  star::Host c(FLAGS_id, db, context);
  c.connectToPeers();
  c.start();
  return 0;
}
