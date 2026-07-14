#! /bin/bash

set -uo pipefail
# set -x

typeset SCRIPT_DIR=$( cd -- "$( dirname -- "${BASH_SOURCE[0]}" )" &> /dev/null && pwd )
typeset PROJECT_ROOT=$(cd "$SCRIPT_DIR/.." && pwd)
typeset current_date_time="`date +%Y%m%d%H%M`"
typeset -a BENCHMARK_TARGETS=(bench_ycsb bench_tpcc bench_smallbank bench_tatp)
typeset RUNTIME_PROTOCOL=""
typeset BENCHMARK_EXECUTABLE=""

source "$SCRIPT_DIR/utilities.sh"

function print_usage {
        echo "[usage] ./run.sh [TPCC/YCSB/KILL/COMPILE/COMPILE_SYNC/CI/COLLECT_OUTPUTS] EXP-SPECIFIC"
        echo "TPCC: [SundialPasha/Sundial/TwoPLPasha/TwoPLPashaPhantom/TwoPL/XTRA/XTRA-NHCC] HOST_NUM WORKER_NUM PARTITION_NUM_PER_HOST QUERY_TYPE REMOTE_NEWORDER_PERC REMOTE_PAYMENT_PERC USE_CXL_TRANS USE_OUTPUT_THREAD ENABLE_MIGRATION_OPTIMIZATION MIGRATION_POLICY WHEN_TO_MOVE_OUT HW_CC_BUDGET ENABLE_SCC SCC_MECH PRE_MIGRATE TIME_TO_RUN TIME_TO_WARMUP LOGGING_TYPE EPOCH_LEN MODEL_CXL_SEARCH GATHER_OUTPUTS"
        echo "YCSB: [SundialPasha/Sundial/TwoPLPasha/TwoPLPashaPhantom/TwoPL/XTRA/XTRA-NHCC] HOST_NUM WORKER_NUM QUERY_TYPE KEYS RW_RATIO ZIPF_THETA CROSS_RATIO USE_CXL_TRANS USE_OUTPUT_THREAD ENABLE_MIGRATION_OPTIMIZATION MIGRATION_POLICY WHEN_TO_MOVE_OUT HW_CC_BUDGET ENABLE_SCC SCC_MECH PRE_MIGRATE TIME_TO_RUN TIME_TO_WARMUP LOGGING_TYPE EPOCH_LEN MODEL_CXL_SEARCH GATHER_OUTPUTS [KEYS_PER_TXN(optional, default=10)] [GLOBAL_KEY_SPACE(optional, default=true)]"
        echo "SmallBank: [SundialPasha/Sundial/TwoPLPasha/TwoPLPashaPhantom/TwoPL/XTRA/XTRA-NHCC] HOST_NUM WORKER_NUM KEYS ZIPF_THETA CROSS_RATIO USE_CXL_TRANS USE_OUTPUT_THREAD ENABLE_MIGRATION_OPTIMIZATION MIGRATION_POLICY WHEN_TO_MOVE_OUT HW_CC_BUDGET ENABLE_SCC SCC_MECH PRE_MIGRATE TIME_TO_RUN TIME_TO_WARMUP LOGGING_TYPE EPOCH_LEN MODEL_CXL_SEARCH GATHER_OUTPUTS [GLOBAL_KEY_SPACE(optional, default=true)]"
        echo "TATP: [SundialPasha/Sundial/TwoPLPasha/TwoPLPashaPhantom/TwoPL/XTRA/XTRA-NHCC] HOST_NUM WORKER_NUM KEYS CROSS_RATIO USE_CXL_TRANS USE_OUTPUT_THREAD ENABLE_MIGRATION_OPTIMIZATION MIGRATION_POLICY WHEN_TO_MOVE_OUT HW_CC_BUDGET ENABLE_SCC SCC_MECH PRE_MIGRATE TIME_TO_RUN TIME_TO_WARMUP LOGGING_TYPE EPOCH_LEN MODEL_CXL_SEARCH GATHER_OUTPUTS"
        echo "KILL: None"
        echo "COMPILE: None (builds HCC and NHCC)"
        echo "COMPILE_SYNC: HOST_NUM (builds and deploys HCC and NHCC)"
        echo "CI: HOST_NUM WORKER_NUM"
        echo "COLLECT_OUTPUTS: HOST_NUM"
}

function select_runtime_configuration {
        typeset WORKLOAD=$1
        typeset SYSTEM_NAME=$2
        typeset BASE_EXECUTABLE=""

        case "$WORKLOAD" in
                TPCC)
                        BASE_EXECUTABLE=bench_tpcc
                        ;;
                YCSB)
                        BASE_EXECUTABLE=bench_ycsb
                        ;;
                SmallBank)
                        BASE_EXECUTABLE=bench_smallbank
                        ;;
                TATP)
                        BASE_EXECUTABLE=bench_tatp
                        ;;
                *)
                        echo "Unsupported workload for binary selection: $WORKLOAD"
                        return 1
                        ;;
        esac

        RUNTIME_PROTOCOL=$SYSTEM_NAME
        BENCHMARK_EXECUTABLE=$BASE_EXECUTABLE
        if [ "$SYSTEM_NAME" = "XTRA-NHCC" ]; then
                RUNTIME_PROTOCOL=XTRA
                BENCHMARK_EXECUTABLE="${BASE_EXECUTABLE}_nhcc"
        fi
}

function build_variant {
        typeset VARIANT=$1
        typeset LAMPORT_FAST=$2
        typeset BUILD_DIR="$PROJECT_ROOT/build/$VARIANT"
        typeset JOB_NUM

        JOB_NUM=$(nproc) || {
                echo "Failed to determine the build parallelism."
                return 1
        }

        echo "Configuring $VARIANT build..."
        cmake -S "$PROJECT_ROOT" -B "$BUILD_DIR" \
                -DENABLE_LAMPORT_FAST="$LAMPORT_FAST" || return 1

        echo "Building $VARIANT benchmarks..."
        cmake --build "$BUILD_DIR" --target "${BENCHMARK_TARGETS[@]}" \
                -- -j"$JOB_NUM" || return 1
}

function validate_local_binaries {
        typeset TARGET

        for TARGET in "${BENCHMARK_TARGETS[@]}"
        do
                if [ ! -x "$PROJECT_ROOT/build/hcc/$TARGET" ]; then
                        echo "Missing HCC executable: build/hcc/$TARGET"
                        return 1
                fi
                if [ ! -x "$PROJECT_ROOT/build/nhcc/${TARGET}_nhcc" ]; then
                        echo "Missing NHCC executable: build/nhcc/${TARGET}_nhcc"
                        return 1
                fi
        done
}

function build_all_variants {
        build_variant hcc OFF || return 1
        build_variant nhcc ON || return 1
        validate_local_binaries || return 1
        echo "HCC and NHCC builds completed successfully."
}

function kill_prev_exps {
        typeset HOST_NUM=$1
        typeset i=0
        typeset PROCESS_PATTERN='(^|/)bench_(tpcc|ycsb|smallbank|tatp)(_nhcc)?([[:space:]]|$)'

        echo "killing previous experiments..."
        for (( i=0; i < $HOST_NUM; ++i ))
        do
                ssh_command "pkill -9 -f '$PROCESS_PATTERN'; status=\$?; [ \$status -eq 0 ] || [ \$status -eq 1 ]" "$i" || return 1
        done
}

function delete_log_files {
        typeset MAX_HOST_NUM=8
        typeset LOG_FILE_NAME=pasha_log_non_group_commit.txt
        typeset i=0

        echo "deleting log files..."
        # for (( i=0; i < $MAX_HOST_NUM; ++i ))
        # do
        #         ssh_command "[ -e $LOG_FILE_NAME ] && rm $LOG_FILE_NAME" $i
        #         ssh_command "echo 1 > /proc/sys/vm/drop_caches" $i
        #         ssh_command "sync" $i
        # done
}

function gather_other_output {
        typeset HOST_NUM=$1

        typeset i=0

        mkdir -p results/vm_log

        for (( i=1; i < $HOST_NUM; ++i ))
        do
                ssh_command "cat pasha/output.txt" $i > results/vm_log/$i.txt
        done
}

function sync_binaries {
        typeset HOST_NUM=$1
        typeset TARGET
        typeset i=0

        validate_local_binaries || return 1

        # Step 1: Kill all processes first to ensure files are not in use.
        echo "Killing all benchmark processes before sync..."
        kill_prev_exps "$HOST_NUM" || return 1

        # Step 2: Delete old HCC and NHCC binaries to ensure clean state.
        echo "Deleting old binaries..."
        for TARGET in "${BENCHMARK_TARGETS[@]}"
        do
                rm_files_for_vms "/root/pasha/$TARGET" "$HOST_NUM" || return 1
                rm_files_for_vms "/root/pasha/${TARGET}_nhcc" "$HOST_NUM" || return 1
        done

        # Step 3: Ensure the destination directory exists.
        echo "Creating pasha directory..."
        for (( i=0; i < $HOST_NUM; ++i ))
        do
                ssh_command "mkdir -p /root/pasha" "$i" || return 1
        done

        # Step 4: Sync both complete build variants.
        echo "Syncing executables and configs..."
        for TARGET in "${BENCHMARK_TARGETS[@]}"
        do
                sync_files "$PROJECT_ROOT/build/hcc/$TARGET" /root/pasha/ "$HOST_NUM" || return 1
                sync_files "$PROJECT_ROOT/build/nhcc/${TARGET}_nhcc" /root/pasha/ "$HOST_NUM" || return 1
        done

        echo "Binary sync completed successfully!"
}

function print_server_string {
        typeset HOST_NUM=$1

        typeset base=2
        typeset i=0

        for (( i=0; i < $HOST_NUM; ++i ))
        do
                typeset ip=$(expr $base + $i)
                if [ $i = 0 ]; then
                        echo -n "192.168.100.$ip:1234"
                else
                        echo -n ";192.168.100.$ip:1234"
                fi
        done
}

function run_exp_tpcc {
        if [ $# != 26 ]; then
                print_usage
                exit -1
        fi
        typeset PROTOCOL=$1
        typeset HOST_NUM=$2
        typeset WORKER_NUM=$3
        typeset PARTITION_NUM_PER_HOST=$4
        typeset QUERY_TYPE=$5
        typeset REMOTE_NEWORDER_PERC=$6
        typeset REMOTE_PAYMENT_PERC=$7
        typeset USE_CXL_TRANS=$8
        typeset USE_OUTPUT_THREAD=$9
        typeset CXL_TRANS_ENTRY_STRUCT_SIZE=${10}
        typeset CXL_TRANS_ENTRY_NUM=${11}
        typeset ENABLE_MIGRATION_OPTIMIZATION=${12}
        typeset MIGRATION_POLICY=${13}
        typeset WHEN_TO_MOVE_OUT=${14}
        typeset HW_CC_BUDGET=${15}
        typeset ENABLE_SCC=${16}
        typeset SCC_MECH=${17}
        typeset PRE_MIGRATE=${18}
        typeset TIME_TO_RUN=${19}
        typeset TIME_TO_WARMUP=${20}
        typeset LOG_PATH=${21}
        typeset LOTUS_CHECKPOINT=${22}
        typeset WAL_GROUP_COMMIT_TIME=${23}
        typeset WAL_GROUP_COMMIT_BATCH_SIZE=${24}
        typeset MODEL_CXL_SEARCH_OVERHEAD=${25}
        typeset GATHER_OUTPUT=${26}

        # Fixed-scale mode: partition count is defined per host.
        typeset PARTITION_NUM=$(expr $HOST_NUM \* $PARTITION_NUM_PER_HOST)
        typeset SERVER_STRING=$(print_server_string $HOST_NUM)
        typeset i=0

        kill_prev_exps $HOST_NUM
        delete_log_files
        init_cxl_for_vms $HOST_NUM

        if [ $PROTOCOL = "SundialPasha" ]; then
                # launch 1-$HOST_NUM processes
                for (( i=1; i < $HOST_NUM; ++i ))
                do
                        ssh_command "cd pasha; nohup ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=$i --servers=\"$SERVER_STRING\"
                                --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                                --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                                --partitioner=hash --hstore_command_logging=false
                                --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                                --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM
                                --enable_migration_optimization=$ENABLE_MIGRATION_OPTIMIZATION --migration_policy=$MIGRATION_POLICY --when_to_move_out=$WHEN_TO_MOVE_OUT --hw_cc_budget=$HW_CC_BUDGET
                                --enable_scc=$ENABLE_SCC --scc_mechanism=$SCC_MECH
                                --pre_migrate=$PRE_MIGRATE
                                --protocol=SundialPasha --query=$QUERY_TYPE --neworder_dist=$REMOTE_NEWORDER_PERC --payment_dist=$REMOTE_PAYMENT_PERC &> output.txt < /dev/null &" $i
                done

                # launch the first process
                ssh_command "cd pasha; ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=0 --servers=\"$SERVER_STRING\"
                        --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                        --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                        --partitioner=hash --hstore_command_logging=false
                        --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                        --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM
                        --enable_migration_optimization=$ENABLE_MIGRATION_OPTIMIZATION --migration_policy=$MIGRATION_POLICY --when_to_move_out=$WHEN_TO_MOVE_OUT --hw_cc_budget=$HW_CC_BUDGET
                        --enable_scc=$ENABLE_SCC --scc_mechanism=$SCC_MECH
                        --pre_migrate=$PRE_MIGRATE
                        --protocol=SundialPasha --query=$QUERY_TYPE --neworder_dist=$REMOTE_NEWORDER_PERC --payment_dist=$REMOTE_PAYMENT_PERC" 0

        elif [ $PROTOCOL = "Sundial" ]; then
                # launch 1-$HOST_NUM processes
                for (( i=1; i < $HOST_NUM; ++i ))
                do
                        ssh_command "cd pasha; nohup ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=$i --servers=\"$SERVER_STRING\"
                                --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                                --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                                --partitioner=hash --hstore_command_logging=false
                                --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                                --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM

                                --protocol=Sundial --query=$QUERY_TYPE --neworder_dist=$REMOTE_NEWORDER_PERC --payment_dist=$REMOTE_PAYMENT_PERC &> output.txt < /dev/null &" $i
                done

                # launch the first process
                ssh_command "cd pasha; ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=0 --servers=\"$SERVER_STRING\"
                        --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                        --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                        --partitioner=hash --hstore_command_logging=false
                        --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                        --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM

                        --protocol=Sundial --query=$QUERY_TYPE --neworder_dist=$REMOTE_NEWORDER_PERC --payment_dist=$REMOTE_PAYMENT_PERC" 0

        elif [ $PROTOCOL = "TwoPLPasha" ]; then
                # launch 1-$HOST_NUM processes
                for (( i=1; i < $HOST_NUM; ++i ))
                do
                        ssh_command "cd pasha; nohup ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=$i --servers=\"$SERVER_STRING\"
                                --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                                --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                                --partitioner=hash --hstore_command_logging=false
                                --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                                --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM
                                --enable_migration_optimization=$ENABLE_MIGRATION_OPTIMIZATION --migration_policy=$MIGRATION_POLICY --when_to_move_out=$WHEN_TO_MOVE_OUT --hw_cc_budget=$HW_CC_BUDGET
                                --enable_scc=$ENABLE_SCC --scc_mechanism=$SCC_MECH --model_cxl_search_overhead=$MODEL_CXL_SEARCH_OVERHEAD
                                --pre_migrate=$PRE_MIGRATE
                                --protocol=TwoPLPasha --query=$QUERY_TYPE --neworder_dist=$REMOTE_NEWORDER_PERC --payment_dist=$REMOTE_PAYMENT_PERC &> output.txt < /dev/null &" $i
                done

                # launch the first process
                ssh_command "cd pasha; ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=0 --servers=\"$SERVER_STRING\"
                        --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                        --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                        --partitioner=hash --hstore_command_logging=false
                        --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                        --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM
                        --enable_migration_optimization=$ENABLE_MIGRATION_OPTIMIZATION --migration_policy=$MIGRATION_POLICY --when_to_move_out=$WHEN_TO_MOVE_OUT --hw_cc_budget=$HW_CC_BUDGET
                        --enable_scc=$ENABLE_SCC --scc_mechanism=$SCC_MECH --model_cxl_search_overhead=$MODEL_CXL_SEARCH_OVERHEAD
                        --pre_migrate=$PRE_MIGRATE
                        --protocol=TwoPLPasha --query=$QUERY_TYPE --neworder_dist=$REMOTE_NEWORDER_PERC --payment_dist=$REMOTE_PAYMENT_PERC" 0

        elif [ $PROTOCOL = "TwoPLPashaPhantom" ]; then
                # launch 1-$HOST_NUM processes
                for (( i=1; i < $HOST_NUM; ++i ))
                do
                        ssh_command "cd pasha; nohup ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=$i --servers=\"$SERVER_STRING\"
                                --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                                --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                                --partitioner=hash --hstore_command_logging=false
                                --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                                --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM
                                --enable_migration_optimization=$ENABLE_MIGRATION_OPTIMIZATION --migration_policy=$MIGRATION_POLICY --when_to_move_out=$WHEN_TO_MOVE_OUT --hw_cc_budget=$HW_CC_BUDGET
                                --enable_scc=$ENABLE_SCC --scc_mechanism=$SCC_MECH --enable_phantom_detection=false --model_cxl_search_overhead=$MODEL_CXL_SEARCH_OVERHEAD
                                --pre_migrate=$PRE_MIGRATE
                                --protocol=TwoPLPasha --query=$QUERY_TYPE --neworder_dist=$REMOTE_NEWORDER_PERC --payment_dist=$REMOTE_PAYMENT_PERC &> output.txt < /dev/null &" $i
                done

                # launch the first process
                ssh_command "cd pasha; ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=0 --servers=\"$SERVER_STRING\"
                        --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                        --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                        --partitioner=hash --hstore_command_logging=false
                        --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                        --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM
                        --enable_migration_optimization=$ENABLE_MIGRATION_OPTIMIZATION --migration_policy=$MIGRATION_POLICY --when_to_move_out=$WHEN_TO_MOVE_OUT --hw_cc_budget=$HW_CC_BUDGET
                        --enable_scc=$ENABLE_SCC --scc_mechanism=$SCC_MECH --enable_phantom_detection=false --model_cxl_search_overhead=$MODEL_CXL_SEARCH_OVERHEAD
                        --pre_migrate=$PRE_MIGRATE
                        --protocol=TwoPLPasha --query=$QUERY_TYPE --neworder_dist=$REMOTE_NEWORDER_PERC --payment_dist=$REMOTE_PAYMENT_PERC" 0

        elif [ $PROTOCOL = "TwoPL" ]; then
                # launch 1-$HOST_NUM processes
                for (( i=1; i < $HOST_NUM; ++i ))
                do
                        ssh_command "cd pasha; nohup ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=$i --servers=\"$SERVER_STRING\"
                                --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                                --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                                --partitioner=hash --hstore_command_logging=false
                                --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                                --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM

                                --protocol=TwoPL --query=$QUERY_TYPE --neworder_dist=$REMOTE_NEWORDER_PERC --payment_dist=$REMOTE_PAYMENT_PERC &> output.txt < /dev/null &" $i
                done

                # launch the first process
                ssh_command "cd pasha; ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=0 --servers=\"$SERVER_STRING\"
                        --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                        --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                        --partitioner=hash --hstore_command_logging=false
                        --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                        --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM

                        --protocol=TwoPL --query=$QUERY_TYPE --neworder_dist=$REMOTE_NEWORDER_PERC --payment_dist=$REMOTE_PAYMENT_PERC" 0
        
        elif [ $PROTOCOL = "XTRA" ]; then
                # launch 1-$HOST_NUM processes
                for (( i=1; i < $HOST_NUM; ++i ))
                do
                        ssh_command "cd pasha; nohup ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=$i --servers=\"$SERVER_STRING\"
                                --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                                --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                                --partitioner=hash --hstore_command_logging=false
                                --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                                --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM
                                --enable_migration_optimization=$ENABLE_MIGRATION_OPTIMIZATION --migration_policy=$MIGRATION_POLICY --when_to_move_out=$WHEN_TO_MOVE_OUT --hw_cc_budget=$HW_CC_BUDGET
                                --enable_scc=$ENABLE_SCC --scc_mechanism=$SCC_MECH --model_cxl_search_overhead=$MODEL_CXL_SEARCH_OVERHEAD
                                --pre_migrate=$PRE_MIGRATE
                                --protocol=XTRA --query=$QUERY_TYPE --neworder_dist=$REMOTE_NEWORDER_PERC --payment_dist=$REMOTE_PAYMENT_PERC &> output.txt < /dev/null &" $i
                done

                # launch the first process
                ssh_command "cd pasha; ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=0 --servers=\"$SERVER_STRING\"
                        --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                        --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                        --partitioner=hash --hstore_command_logging=false
                        --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                        --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM
                        --enable_migration_optimization=$ENABLE_MIGRATION_OPTIMIZATION --migration_policy=$MIGRATION_POLICY --when_to_move_out=$WHEN_TO_MOVE_OUT --hw_cc_budget=$HW_CC_BUDGET
                        --enable_scc=$ENABLE_SCC --scc_mechanism=$SCC_MECH --model_cxl_search_overhead=$MODEL_CXL_SEARCH_OVERHEAD
                        --pre_migrate=$PRE_MIGRATE
                        --protocol=XTRA --query=$QUERY_TYPE --neworder_dist=$REMOTE_NEWORDER_PERC --payment_dist=$REMOTE_PAYMENT_PERC" 0

        else
                echo "Protocol not supported!"
                exit -1
        fi

        if [ $GATHER_OUTPUT == 1 ]; then
                gather_other_output $HOST_NUM
        fi

        kill_prev_exps $HOST_NUM
}

function run_exp_ycsb {
        if [ $# -ne 29 ]; then
                print_usage
                exit -1
        fi
        typeset PROTOCOL=$1
        typeset HOST_NUM=$2
        typeset WORKER_NUM=$3
        typeset QUERY_TYPE=$4
        typeset KEYS=$5
        typeset RW_RATIO=$6
        typeset ZIPF_THETA=$7
        typeset CROSS_RATIO=$8
        typeset USE_CXL_TRANS=$9
        typeset USE_OUTPUT_THREAD=${10}
        typeset CXL_TRANS_ENTRY_STRUCT_SIZE=${11}
        typeset CXL_TRANS_ENTRY_NUM=${12}
        typeset ENABLE_MIGRATION_OPTIMIZATION=${13}
        typeset MIGRATION_POLICY=${14}
        typeset WHEN_TO_MOVE_OUT=${15}
        typeset HW_CC_BUDGET=${16}
        typeset ENABLE_SCC=${17}
        typeset SCC_MECH=${18}
        typeset PRE_MIGRATE=${19}
        typeset TIME_TO_RUN=${20}
        typeset TIME_TO_WARMUP=${21}
        typeset LOG_PATH=${22}
        typeset LOTUS_CHECKPOINT=${23}
        typeset WAL_GROUP_COMMIT_TIME=${24}
        typeset WAL_GROUP_COMMIT_BATCH_SIZE=${25}
        typeset MODEL_CXL_SEARCH_OVERHEAD=${26}
        typeset GATHER_OUTPUT=${27}
        typeset KEYS_PER_TXN=${28}
        typeset GLOBAL_KEY_SPACE=${29}

        typeset PARTITION_NUM=$(expr $HOST_NUM) # YCSB uses one partition per host
        typeset SERVER_STRING=$(print_server_string $HOST_NUM)
        typeset i=0

        kill_prev_exps $HOST_NUM
        delete_log_files
        init_cxl_for_vms $HOST_NUM

        if [ $PROTOCOL = "SundialPasha" ]; then
                # launch 1-$HOST_NUM processes
                for (( i=1; i < $HOST_NUM; ++i ))
                do
                        ssh_command "cd pasha; nohup ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=$i --servers=\"$SERVER_STRING\"
                                --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                                --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                                --partitioner=hash --hstore_command_logging=false
                                --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                                --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM
                                --enable_migration_optimization=$ENABLE_MIGRATION_OPTIMIZATION --migration_policy=$MIGRATION_POLICY --when_to_move_out=$WHEN_TO_MOVE_OUT --hw_cc_budget=$HW_CC_BUDGET
                                --enable_scc=$ENABLE_SCC --scc_mechanism=$SCC_MECH
                                --pre_migrate=$PRE_MIGRATE
                                --protocol=SundialPasha --query=$QUERY_TYPE --keys=$KEYS --read_write_ratio=$RW_RATIO --zipf=$ZIPF_THETA --cross_ratio=$CROSS_RATIO --cross_part_num=2 --keys_per_txn=$KEYS_PER_TXN --global_key_space=$GLOBAL_KEY_SPACE &> output.txt < /dev/null &" $i
                done

                # launch the first process
                ssh_command "cd pasha; ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=0 --servers=\"$SERVER_STRING\"
                        --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                        --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                        --partitioner=hash --hstore_command_logging=false
                        --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                        --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM
                        --enable_migration_optimization=$ENABLE_MIGRATION_OPTIMIZATION --migration_policy=$MIGRATION_POLICY --when_to_move_out=$WHEN_TO_MOVE_OUT --hw_cc_budget=$HW_CC_BUDGET
                        --enable_scc=$ENABLE_SCC --scc_mechanism=$SCC_MECH
                        --pre_migrate=$PRE_MIGRATE
                        --protocol=SundialPasha --query=$QUERY_TYPE --keys=$KEYS --read_write_ratio=$RW_RATIO --zipf=$ZIPF_THETA --cross_ratio=$CROSS_RATIO --cross_part_num=2 --keys_per_txn=$KEYS_PER_TXN --global_key_space=$GLOBAL_KEY_SPACE" 0

        elif [ $PROTOCOL = "Sundial" ]; then
                # launch 1-$HOST_NUM processes
                for (( i=1; i < $HOST_NUM; ++i ))
                do
                        ssh_command "cd pasha; nohup ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=$i --servers=\"$SERVER_STRING\"
                                --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                                --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                                --partitioner=hash --hstore_command_logging=false
                                --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                                --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM

                                --protocol=Sundial --query=$QUERY_TYPE --keys=$KEYS --read_write_ratio=$RW_RATIO --zipf=$ZIPF_THETA --cross_ratio=$CROSS_RATIO --cross_part_num=2 --keys_per_txn=$KEYS_PER_TXN --global_key_space=$GLOBAL_KEY_SPACE &> output.txt < /dev/null &" $i
                done

                # launch the first process
                ssh_command "cd pasha; ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=0 --servers=\"$SERVER_STRING\"
                        --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                        --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                        --partitioner=hash --hstore_command_logging=false
                        --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                        --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM

                        --protocol=Sundial --query=$QUERY_TYPE --keys=$KEYS --read_write_ratio=$RW_RATIO --zipf=$ZIPF_THETA --cross_ratio=$CROSS_RATIO --cross_part_num=2 --keys_per_txn=$KEYS_PER_TXN --global_key_space=$GLOBAL_KEY_SPACE" 0

        elif [ $PROTOCOL = "TwoPLPasha" ]; then
                # launch 1-$HOST_NUM processes
                for (( i=1; i < $HOST_NUM; ++i ))
                do
                        ssh_command "cd pasha; nohup ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=$i --servers=\"$SERVER_STRING\"
                                --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                                --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                                --partitioner=hash --hstore_command_logging=false
                                --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                                --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM
                                --enable_migration_optimization=$ENABLE_MIGRATION_OPTIMIZATION --migration_policy=$MIGRATION_POLICY --when_to_move_out=$WHEN_TO_MOVE_OUT --hw_cc_budget=$HW_CC_BUDGET
                                --enable_scc=$ENABLE_SCC --scc_mechanism=$SCC_MECH --model_cxl_search_overhead=$MODEL_CXL_SEARCH_OVERHEAD
                                --pre_migrate=$PRE_MIGRATE
                                --protocol=TwoPLPasha --query=$QUERY_TYPE --keys=$KEYS --read_write_ratio=$RW_RATIO --zipf=$ZIPF_THETA --cross_ratio=$CROSS_RATIO --cross_part_num=2 --keys_per_txn=$KEYS_PER_TXN --global_key_space=$GLOBAL_KEY_SPACE &> output.txt < /dev/null &" $i
                done

                # launch the first process
                ssh_command "cd pasha; ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=0 --servers=\"$SERVER_STRING\"
                        --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                        --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                        --partitioner=hash --hstore_command_logging=false
                        --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                        --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM
                        --enable_migration_optimization=$ENABLE_MIGRATION_OPTIMIZATION --migration_policy=$MIGRATION_POLICY --when_to_move_out=$WHEN_TO_MOVE_OUT --hw_cc_budget=$HW_CC_BUDGET
                        --enable_scc=$ENABLE_SCC --scc_mechanism=$SCC_MECH --model_cxl_search_overhead=$MODEL_CXL_SEARCH_OVERHEAD
                        --pre_migrate=$PRE_MIGRATE
                        --protocol=TwoPLPasha --query=$QUERY_TYPE --keys=$KEYS --read_write_ratio=$RW_RATIO --zipf=$ZIPF_THETA --cross_ratio=$CROSS_RATIO --cross_part_num=2 --keys_per_txn=$KEYS_PER_TXN --global_key_space=$GLOBAL_KEY_SPACE" 0

        elif [ $PROTOCOL = "TwoPLPashaPhantom" ]; then
                # launch 1-$HOST_NUM processes
                for (( i=1; i < $HOST_NUM; ++i ))
                do
                        ssh_command "cd pasha; nohup ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=$i --servers=\"$SERVER_STRING\"
                                --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                                --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                                --partitioner=hash --hstore_command_logging=false
                                --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                                --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM
                                --enable_migration_optimization=$ENABLE_MIGRATION_OPTIMIZATION --migration_policy=$MIGRATION_POLICY --when_to_move_out=$WHEN_TO_MOVE_OUT --hw_cc_budget=$HW_CC_BUDGET
                                --enable_scc=$ENABLE_SCC --scc_mechanism=$SCC_MECH --enable_phantom_detection=false --model_cxl_search_overhead=$MODEL_CXL_SEARCH_OVERHEAD
                                --pre_migrate=$PRE_MIGRATE
                                --protocol=TwoPLPasha --query=$QUERY_TYPE --keys=$KEYS --read_write_ratio=$RW_RATIO --zipf=$ZIPF_THETA --cross_ratio=$CROSS_RATIO --cross_part_num=2 --keys_per_txn=$KEYS_PER_TXN --global_key_space=$GLOBAL_KEY_SPACE &> output.txt < /dev/null &" $i
                done

                # launch the first process
                ssh_command "cd pasha; ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=0 --servers=\"$SERVER_STRING\"
                        --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                        --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                        --partitioner=hash --hstore_command_logging=false
                        --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                        --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM
                        --enable_migration_optimization=$ENABLE_MIGRATION_OPTIMIZATION --migration_policy=$MIGRATION_POLICY --when_to_move_out=$WHEN_TO_MOVE_OUT --hw_cc_budget=$HW_CC_BUDGET
                        --enable_scc=$ENABLE_SCC --scc_mechanism=$SCC_MECH --enable_phantom_detection=false --model_cxl_search_overhead=$MODEL_CXL_SEARCH_OVERHEAD
                        --pre_migrate=$PRE_MIGRATE
                        --protocol=TwoPLPasha --query=$QUERY_TYPE --keys=$KEYS --read_write_ratio=$RW_RATIO --zipf=$ZIPF_THETA --cross_ratio=$CROSS_RATIO --cross_part_num=2 --keys_per_txn=$KEYS_PER_TXN --global_key_space=$GLOBAL_KEY_SPACE" 0

        elif [ $PROTOCOL = "TwoPL" ]; then
                # launch 1-$HOST_NUM processes
                for (( i=1; i < $HOST_NUM; ++i ))
                do
                        ssh_command "cd pasha; nohup ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=$i --servers=\"$SERVER_STRING\"
                                --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                                --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                                --partitioner=hash --hstore_command_logging=false
                                --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                                --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM

                                --protocol=TwoPL --query=$QUERY_TYPE --keys=$KEYS --read_write_ratio=$RW_RATIO --zipf=$ZIPF_THETA --cross_ratio=$CROSS_RATIO --cross_part_num=2 --keys_per_txn=$KEYS_PER_TXN --global_key_space=$GLOBAL_KEY_SPACE &> output.txt < /dev/null &" $i
                done

                # launch the first process
                ssh_command "cd pasha; ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=0 --servers=\"$SERVER_STRING\"
                        --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                        --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                        --partitioner=hash --hstore_command_logging=false
                        --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                        --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM

                        --protocol=TwoPL --query=$QUERY_TYPE --keys=$KEYS --read_write_ratio=$RW_RATIO --zipf=$ZIPF_THETA --cross_ratio=$CROSS_RATIO --cross_part_num=2 --keys_per_txn=$KEYS_PER_TXN --global_key_space=$GLOBAL_KEY_SPACE" 0
        
        elif [ $PROTOCOL = "XTRA" ]; then
                # launch 1-$HOST_NUM processes
                for (( i=1; i < $HOST_NUM; ++i ))
                do
                        ssh_command "cd pasha; nohup ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=$i --servers=\"$SERVER_STRING\"
                                --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                                --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                                --partitioner=hash --hstore_command_logging=false
                                --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                                --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM
                                --enable_migration_optimization=$ENABLE_MIGRATION_OPTIMIZATION --migration_policy=$MIGRATION_POLICY --when_to_move_out=$WHEN_TO_MOVE_OUT --hw_cc_budget=$HW_CC_BUDGET
                                --enable_scc=$ENABLE_SCC --scc_mechanism=$SCC_MECH --model_cxl_search_overhead=$MODEL_CXL_SEARCH_OVERHEAD
                                --pre_migrate=$PRE_MIGRATE
                                --protocol=XTRA --query=$QUERY_TYPE --keys=$KEYS --read_write_ratio=$RW_RATIO --zipf=$ZIPF_THETA --cross_ratio=$CROSS_RATIO --cross_part_num=2 --keys_per_txn=$KEYS_PER_TXN --global_key_space=$GLOBAL_KEY_SPACE &> output.txt < /dev/null &" $i
                done

                # launch the first process
                ssh_command "cd pasha; ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=0 --servers=\"$SERVER_STRING\"
                        --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                        --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                        --partitioner=hash --hstore_command_logging=false
                        --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                        --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM
                        --enable_migration_optimization=$ENABLE_MIGRATION_OPTIMIZATION --migration_policy=$MIGRATION_POLICY --when_to_move_out=$WHEN_TO_MOVE_OUT --hw_cc_budget=$HW_CC_BUDGET
                        --enable_scc=$ENABLE_SCC --scc_mechanism=$SCC_MECH --model_cxl_search_overhead=$MODEL_CXL_SEARCH_OVERHEAD
                        --pre_migrate=$PRE_MIGRATE
                        --protocol=XTRA --query=$QUERY_TYPE --keys=$KEYS --read_write_ratio=$RW_RATIO --zipf=$ZIPF_THETA --cross_ratio=$CROSS_RATIO --cross_part_num=2 --keys_per_txn=$KEYS_PER_TXN --global_key_space=$GLOBAL_KEY_SPACE" 0

        else
                echo "Protocol not supported!"
                exit -1
        fi

        if [ $GATHER_OUTPUT == 1 ]; then
                gather_other_output $HOST_NUM
        fi

        kill_prev_exps $HOST_NUM
}

function run_exp_smallbank {
        if [ $# != 26 ]; then
                print_usage
                exit -1
        fi
        typeset PROTOCOL=$1
        typeset HOST_NUM=$2
        typeset WORKER_NUM=$3
        typeset KEYS=$4
        typeset ZIPF_THETA=$5
        typeset CROSS_RATIO=$6
        typeset USE_CXL_TRANS=$7
        typeset USE_OUTPUT_THREAD=$8
        typeset CXL_TRANS_ENTRY_STRUCT_SIZE=$9
        typeset CXL_TRANS_ENTRY_NUM=${10}
        typeset ENABLE_MIGRATION_OPTIMIZATION=${11}
        typeset MIGRATION_POLICY=${12}
        typeset WHEN_TO_MOVE_OUT=${13}
        typeset HW_CC_BUDGET=${14}
        typeset ENABLE_SCC=${15}
        typeset SCC_MECH=${16}
        typeset PRE_MIGRATE=${17}
        typeset TIME_TO_RUN=${18}
        typeset TIME_TO_WARMUP=${19}
        typeset LOG_PATH=${20}
        typeset LOTUS_CHECKPOINT=${21}
        typeset WAL_GROUP_COMMIT_TIME=${22}
        typeset WAL_GROUP_COMMIT_BATCH_SIZE=${23}
        typeset MODEL_CXL_SEARCH_OVERHEAD=${24}
        typeset GATHER_OUTPUT=${25}
        typeset GLOBAL_KEY_SPACE=${26}


        typeset PARTITION_NUM=$(expr $HOST_NUM) # one partition per host
        typeset SERVER_STRING=$(print_server_string $HOST_NUM)
        typeset i=0

        kill_prev_exps $HOST_NUM
        delete_log_files
        init_cxl_for_vms $HOST_NUM

        if [ $PROTOCOL = "SundialPasha" ]; then
                # launch 1-$HOST_NUM processes
                for (( i=1; i < $HOST_NUM; ++i ))
                do
                        ssh_command "cd pasha; nohup ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=$i --servers=\"$SERVER_STRING\"
                                --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                                --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                                --partitioner=hash --hstore_command_logging=false
                                --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                                --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM
                                --enable_migration_optimization=$ENABLE_MIGRATION_OPTIMIZATION --migration_policy=$MIGRATION_POLICY --when_to_move_out=$WHEN_TO_MOVE_OUT --hw_cc_budget=$HW_CC_BUDGET
                                --enable_scc=$ENABLE_SCC --scc_mechanism=$SCC_MECH
                                --pre_migrate=$PRE_MIGRATE
                                --protocol=SundialPasha --keys=$KEYS --zipf=$ZIPF_THETA --cross_ratio=$CROSS_RATIO --global_key_space=$GLOBAL_KEY_SPACE &> output.txt < /dev/null &" $i
                done

                # launch the first process
                ssh_command "cd pasha; ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=0 --servers=\"$SERVER_STRING\"
                        --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                        --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                        --partitioner=hash --hstore_command_logging=false
                        --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                        --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM
                        --enable_migration_optimization=$ENABLE_MIGRATION_OPTIMIZATION --migration_policy=$MIGRATION_POLICY --when_to_move_out=$WHEN_TO_MOVE_OUT --hw_cc_budget=$HW_CC_BUDGET
                        --enable_scc=$ENABLE_SCC --scc_mechanism=$SCC_MECH
                        --pre_migrate=$PRE_MIGRATE
                        --protocol=SundialPasha --keys=$KEYS --zipf=$ZIPF_THETA --cross_ratio=$CROSS_RATIO --global_key_space=$GLOBAL_KEY_SPACE" 0

        elif [ $PROTOCOL = "Sundial" ]; then
                # launch 1-$HOST_NUM processes
                for (( i=1; i < $HOST_NUM; ++i ))
                do
                        ssh_command "cd pasha; nohup ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=$i --servers=\"$SERVER_STRING\"
                                --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                                --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                                --partitioner=hash --hstore_command_logging=false
                                --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                                --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM

                                --protocol=Sundial --keys=$KEYS --zipf=$ZIPF_THETA --cross_ratio=$CROSS_RATIO --global_key_space=$GLOBAL_KEY_SPACE &> output.txt < /dev/null &" $i
                done

                # launch the first process
                ssh_command "cd pasha; ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=0 --servers=\"$SERVER_STRING\"
                        --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                        --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                        --partitioner=hash --hstore_command_logging=false
                        --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                        --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM

                        --protocol=Sundial --keys=$KEYS --zipf=$ZIPF_THETA --cross_ratio=$CROSS_RATIO --global_key_space=$GLOBAL_KEY_SPACE" 0

        elif [ $PROTOCOL = "TwoPLPasha" ]; then
                # launch 1-$HOST_NUM processes
                for (( i=1; i < $HOST_NUM; ++i ))
                do
                        ssh_command "cd pasha; nohup ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=$i --servers=\"$SERVER_STRING\"
                                --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                                --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                                --partitioner=hash --hstore_command_logging=false
                                --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                                --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM
                                --enable_migration_optimization=$ENABLE_MIGRATION_OPTIMIZATION --migration_policy=$MIGRATION_POLICY --when_to_move_out=$WHEN_TO_MOVE_OUT --hw_cc_budget=$HW_CC_BUDGET
                                --enable_scc=$ENABLE_SCC --scc_mechanism=$SCC_MECH --model_cxl_search_overhead=$MODEL_CXL_SEARCH_OVERHEAD
                                --pre_migrate=$PRE_MIGRATE
                                --protocol=TwoPLPasha --keys=$KEYS --zipf=$ZIPF_THETA --cross_ratio=$CROSS_RATIO --global_key_space=$GLOBAL_KEY_SPACE &> output.txt < /dev/null &" $i
                done

                # launch the first process
                ssh_command "cd pasha; ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=0 --servers=\"$SERVER_STRING\"
                        --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                        --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                        --partitioner=hash --hstore_command_logging=false
                        --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                        --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM
                        --enable_migration_optimization=$ENABLE_MIGRATION_OPTIMIZATION --migration_policy=$MIGRATION_POLICY --when_to_move_out=$WHEN_TO_MOVE_OUT --hw_cc_budget=$HW_CC_BUDGET
                        --enable_scc=$ENABLE_SCC --scc_mechanism=$SCC_MECH --model_cxl_search_overhead=$MODEL_CXL_SEARCH_OVERHEAD
                        --pre_migrate=$PRE_MIGRATE
                        --protocol=TwoPLPasha --keys=$KEYS --zipf=$ZIPF_THETA --cross_ratio=$CROSS_RATIO --global_key_space=$GLOBAL_KEY_SPACE" 0

        elif [ $PROTOCOL = "TwoPLPashaPhantom" ]; then
                # launch 1-$HOST_NUM processes
                for (( i=1; i < $HOST_NUM; ++i ))
                do
                        ssh_command "cd pasha; nohup ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=$i --servers=\"$SERVER_STRING\"
                                --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                                --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                                --partitioner=hash --hstore_command_logging=false
                                --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                                --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM
                                --enable_migration_optimization=$ENABLE_MIGRATION_OPTIMIZATION --migration_policy=$MIGRATION_POLICY --when_to_move_out=$WHEN_TO_MOVE_OUT --hw_cc_budget=$HW_CC_BUDGET
                                --enable_scc=$ENABLE_SCC --scc_mechanism=$SCC_MECH --enable_phantom_detection=false --model_cxl_search_overhead=$MODEL_CXL_SEARCH_OVERHEAD
                                --pre_migrate=$PRE_MIGRATE
                                --protocol=TwoPLPasha --keys=$KEYS --zipf=$ZIPF_THETA --cross_ratio=$CROSS_RATIO --global_key_space=$GLOBAL_KEY_SPACE &> output.txt < /dev/null &" $i
                done

                # launch the first process
                ssh_command "cd pasha; ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=0 --servers=\"$SERVER_STRING\"
                        --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                        --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                        --partitioner=hash --hstore_command_logging=false
                        --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                        --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM
                        --enable_migration_optimization=$ENABLE_MIGRATION_OPTIMIZATION --migration_policy=$MIGRATION_POLICY --when_to_move_out=$WHEN_TO_MOVE_OUT --hw_cc_budget=$HW_CC_BUDGET
                        --enable_scc=$ENABLE_SCC --scc_mechanism=$SCC_MECH --enable_phantom_detection=false --model_cxl_search_overhead=$MODEL_CXL_SEARCH_OVERHEAD
                        --pre_migrate=$PRE_MIGRATE
                        --protocol=TwoPLPasha --keys=$KEYS --zipf=$ZIPF_THETA --cross_ratio=$CROSS_RATIO --global_key_space=$GLOBAL_KEY_SPACE" 0

        elif [ $PROTOCOL = "TwoPL" ]; then
                # launch 1-$HOST_NUM processes
                for (( i=1; i < $HOST_NUM; ++i ))
                do
                        ssh_command "cd pasha; nohup ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=$i --servers=\"$SERVER_STRING\"
                                --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                                --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                                --partitioner=hash --hstore_command_logging=false
                                --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                                --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM

                                --protocol=TwoPL --keys=$KEYS --zipf=$ZIPF_THETA --cross_ratio=$CROSS_RATIO --global_key_space=$GLOBAL_KEY_SPACE &> output.txt < /dev/null &" $i
                done

                # launch the first process
                ssh_command "cd pasha; ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=0 --servers=\"$SERVER_STRING\"
                        --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                        --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                        --partitioner=hash --hstore_command_logging=false
                        --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                        --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM

                        --protocol=TwoPL --keys=$KEYS --zipf=$ZIPF_THETA --cross_ratio=$CROSS_RATIO --global_key_space=$GLOBAL_KEY_SPACE" 0
        
        elif [ $PROTOCOL = "XTRA" ]; then
                # launch 1-$HOST_NUM processes
                for (( i=1; i < $HOST_NUM; ++i ))
                do
                        ssh_command "cd pasha; nohup ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=$i --servers=\"$SERVER_STRING\"
                                --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                                --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                                --partitioner=hash --hstore_command_logging=false
                                --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                                --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM
                                --enable_migration_optimization=$ENABLE_MIGRATION_OPTIMIZATION --migration_policy=$MIGRATION_POLICY --when_to_move_out=$WHEN_TO_MOVE_OUT --hw_cc_budget=$HW_CC_BUDGET
                                --enable_scc=$ENABLE_SCC --scc_mechanism=$SCC_MECH --model_cxl_search_overhead=$MODEL_CXL_SEARCH_OVERHEAD
                                --pre_migrate=$PRE_MIGRATE
                                --protocol=XTRA --keys=$KEYS --zipf=$ZIPF_THETA --cross_ratio=$CROSS_RATIO --global_key_space=$GLOBAL_KEY_SPACE &> output.txt < /dev/null &" $i
                done

                # launch the first process
                ssh_command "cd pasha; ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=0 --servers=\"$SERVER_STRING\"
                        --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                        --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                        --partitioner=hash --hstore_command_logging=false
                        --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                        --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM
                        --enable_migration_optimization=$ENABLE_MIGRATION_OPTIMIZATION --migration_policy=$MIGRATION_POLICY --when_to_move_out=$WHEN_TO_MOVE_OUT --hw_cc_budget=$HW_CC_BUDGET
                        --enable_scc=$ENABLE_SCC --scc_mechanism=$SCC_MECH --model_cxl_search_overhead=$MODEL_CXL_SEARCH_OVERHEAD
                        --pre_migrate=$PRE_MIGRATE
                        --protocol=XTRA --keys=$KEYS --zipf=$ZIPF_THETA --cross_ratio=$CROSS_RATIO --global_key_space=$GLOBAL_KEY_SPACE" 0

        else
                echo "Protocol not supported!"
                exit -1
        fi

        if [ $GATHER_OUTPUT == 1 ]; then
                gather_other_output $HOST_NUM
        fi

        kill_prev_exps $HOST_NUM
}

function run_exp_tatp {
        if [ $# != 25 ]; then
                print_usage
                exit -1
        fi
        typeset PROTOCOL=$1
        typeset HOST_NUM=$2
        typeset WORKER_NUM=$3
        typeset KEYS=$4
        typeset ZIPF_THETA=$5
        typeset CROSS_RATIO=$6
        typeset USE_CXL_TRANS=$7
        typeset USE_OUTPUT_THREAD=$8
        typeset CXL_TRANS_ENTRY_STRUCT_SIZE=$9
        typeset CXL_TRANS_ENTRY_NUM=${10}
        typeset ENABLE_MIGRATION_OPTIMIZATION=${11}
        typeset MIGRATION_POLICY=${12}
        typeset WHEN_TO_MOVE_OUT=${13}
        typeset HW_CC_BUDGET=${14}
        typeset ENABLE_SCC=${15}
        typeset SCC_MECH=${16}
        typeset PRE_MIGRATE=${17}
        typeset TIME_TO_RUN=${18}
        typeset TIME_TO_WARMUP=${19}
        typeset LOG_PATH=${20}
        typeset LOTUS_CHECKPOINT=${21}
        typeset WAL_GROUP_COMMIT_TIME=${22}
        typeset WAL_GROUP_COMMIT_BATCH_SIZE=${23}
        typeset MODEL_CXL_SEARCH_OVERHEAD=${24}
        typeset GATHER_OUTPUT=${25}

        typeset PARTITION_NUM=$(expr $HOST_NUM \* 1)    # one partition per host
        typeset SERVER_STRING=$(print_server_string $HOST_NUM)
        typeset i=0

        kill_prev_exps $HOST_NUM
        delete_log_files
        init_cxl_for_vms $HOST_NUM

        if [ $PROTOCOL = "SundialPasha" ]; then
                # launch 1-$HOST_NUM processes
                for (( i=1; i < $HOST_NUM; ++i ))
                do
                        ssh_command "cd pasha; nohup ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=$i --servers=\"$SERVER_STRING\"
                                --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                                --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                                --partitioner=hash --hstore_command_logging=false
                                --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                                --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM
                                --enable_migration_optimization=$ENABLE_MIGRATION_OPTIMIZATION --migration_policy=$MIGRATION_POLICY --when_to_move_out=$WHEN_TO_MOVE_OUT --hw_cc_budget=$HW_CC_BUDGET
                                --enable_scc=$ENABLE_SCC --scc_mechanism=$SCC_MECH
                                --pre_migrate=$PRE_MIGRATE
                                --protocol=SundialPasha --keys=$KEYS --zipf=$ZIPF_THETA --cross_ratio=$CROSS_RATIO &> output.txt < /dev/null &" $i
                done

                # launch the first process
                ssh_command "cd pasha; ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=0 --servers=\"$SERVER_STRING\"
                        --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                        --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                        --partitioner=hash --hstore_command_logging=false
                        --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                        --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM
                        --enable_migration_optimization=$ENABLE_MIGRATION_OPTIMIZATION --migration_policy=$MIGRATION_POLICY --when_to_move_out=$WHEN_TO_MOVE_OUT --hw_cc_budget=$HW_CC_BUDGET
                        --enable_scc=$ENABLE_SCC --scc_mechanism=$SCC_MECH
                        --pre_migrate=$PRE_MIGRATE
                        --protocol=SundialPasha --keys=$KEYS --zipf=$ZIPF_THETA --cross_ratio=$CROSS_RATIO" 0

        elif [ $PROTOCOL = "Sundial" ]; then
                # launch 1-$HOST_NUM processes
                for (( i=1; i < $HOST_NUM; ++i ))
                do
                        ssh_command "cd pasha; nohup ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=$i --servers=\"$SERVER_STRING\"
                                --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                                --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                                --partitioner=hash --hstore_command_logging=false
                                --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                                --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM
                                --protocol=Sundial --keys=$KEYS --zipf=$ZIPF_THETA --cross_ratio=$CROSS_RATIO &> output.txt < /dev/null &" $i
                done

                # launch the first process
                ssh_command "cd pasha; ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=0 --servers=\"$SERVER_STRING\"
                        --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                        --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                        --partitioner=hash --hstore_command_logging=false
                        --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                        --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM
                        --protocol=Sundial --keys=$KEYS --zipf=$ZIPF_THETA --cross_ratio=$CROSS_RATIO" 0

        elif [ $PROTOCOL = "TwoPLPasha" ]; then
                # launch 1-$HOST_NUM processes
                for (( i=1; i < $HOST_NUM; ++i ))
                do
                        ssh_command "cd pasha; nohup ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=$i --servers=\"$SERVER_STRING\"
                                --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                                --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                                --partitioner=hash --hstore_command_logging=false
                                --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                                --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM
                                --enable_migration_optimization=$ENABLE_MIGRATION_OPTIMIZATION --migration_policy=$MIGRATION_POLICY --when_to_move_out=$WHEN_TO_MOVE_OUT --hw_cc_budget=$HW_CC_BUDGET
                                --enable_scc=$ENABLE_SCC --scc_mechanism=$SCC_MECH --model_cxl_search_overhead=$MODEL_CXL_SEARCH_OVERHEAD
                                --pre_migrate=$PRE_MIGRATE
                                --protocol=TwoPLPasha --keys=$KEYS --zipf=$ZIPF_THETA --cross_ratio=$CROSS_RATIO &> output.txt < /dev/null &" $i
                done

                # launch the first process
                ssh_command "cd pasha; ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=0 --servers=\"$SERVER_STRING\"
                        --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                        --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                        --partitioner=hash --hstore_command_logging=false
                        --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                        --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM
                        --enable_migration_optimization=$ENABLE_MIGRATION_OPTIMIZATION --migration_policy=$MIGRATION_POLICY --when_to_move_out=$WHEN_TO_MOVE_OUT --hw_cc_budget=$HW_CC_BUDGET
                        --enable_scc=$ENABLE_SCC --scc_mechanism=$SCC_MECH --model_cxl_search_overhead=$MODEL_CXL_SEARCH_OVERHEAD
                        --pre_migrate=$PRE_MIGRATE
                        --protocol=TwoPLPasha --keys=$KEYS --zipf=$ZIPF_THETA --cross_ratio=$CROSS_RATIO" 0

        elif [ $PROTOCOL = "TwoPLPashaPhantom" ]; then
                # launch 1-$HOST_NUM processes
                for (( i=1; i < $HOST_NUM; ++i ))
                do
                        ssh_command "cd pasha; nohup ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=$i --servers=\"$SERVER_STRING\"
                                --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                                --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                                --partitioner=hash --hstore_command_logging=false
                                --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                                --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM
                                --enable_migration_optimization=$ENABLE_MIGRATION_OPTIMIZATION --migration_policy=$MIGRATION_POLICY --when_to_move_out=$WHEN_TO_MOVE_OUT --hw_cc_budget=$HW_CC_BUDGET
                                --enable_scc=$ENABLE_SCC --scc_mechanism=$SCC_MECH --enable_phantom_detection=false --model_cxl_search_overhead=$MODEL_CXL_SEARCH_OVERHEAD
                                --pre_migrate=$PRE_MIGRATE
                                --protocol=TwoPLPasha --keys=$KEYS --zipf=$ZIPF_THETA --cross_ratio=$CROSS_RATIO &> output.txt < /dev/null &" $i
                done

                # launch the first process
                ssh_command "cd pasha; ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=0 --servers=\"$SERVER_STRING\"
                        --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                        --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                        --partitioner=hash --hstore_command_logging=false
                        --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                        --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM
                        --enable_migration_optimization=$ENABLE_MIGRATION_OPTIMIZATION --migration_policy=$MIGRATION_POLICY --when_to_move_out=$WHEN_TO_MOVE_OUT --hw_cc_budget=$HW_CC_BUDGET
                        --enable_scc=$ENABLE_SCC --scc_mechanism=$SCC_MECH --enable_phantom_detection=false --model_cxl_search_overhead=$MODEL_CXL_SEARCH_OVERHEAD
                        --pre_migrate=$PRE_MIGRATE
                        --protocol=TwoPLPasha --keys=$KEYS --zipf=$ZIPF_THETA --cross_ratio=$CROSS_RATIO" 0

        elif [ $PROTOCOL = "TwoPL" ]; then
                # launch 1-$HOST_NUM processes
                for (( i=1; i < $HOST_NUM; ++i ))
                do
                        ssh_command "cd pasha; nohup ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=$i --servers=\"$SERVER_STRING\"
                                --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                                --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                                --partitioner=hash --hstore_command_logging=false
                                --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                                --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM
                                --protocol=TwoPL --keys=$KEYS --zipf=$ZIPF_THETA --cross_ratio=$CROSS_RATIO &> output.txt < /dev/null &" $i
                done

                # launch the first process
                ssh_command "cd pasha; ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=0 --servers=\"$SERVER_STRING\"
                        --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                        --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                        --partitioner=hash --hstore_command_logging=false
                        --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                        --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM
                        --protocol=TwoPL --keys=$KEYS --zipf=$ZIPF_THETA --cross_ratio=$CROSS_RATIO" 0
        
        elif [ $PROTOCOL = "XTRA" ]; then
                # launch 1-$HOST_NUM processes
                for (( i=1; i < $HOST_NUM; ++i ))
                do
                        ssh_command "cd pasha; nohup ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=$i --servers=\"$SERVER_STRING\"
                                --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                                --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                                --partitioner=hash --hstore_command_logging=false
                                --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                                --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM
                                --enable_migration_optimization=$ENABLE_MIGRATION_OPTIMIZATION --migration_policy=$MIGRATION_POLICY --when_to_move_out=$WHEN_TO_MOVE_OUT --hw_cc_budget=$HW_CC_BUDGET
                                --enable_scc=$ENABLE_SCC --scc_mechanism=$SCC_MECH --model_cxl_search_overhead=$MODEL_CXL_SEARCH_OVERHEAD
                                --pre_migrate=$PRE_MIGRATE
                                --protocol=XTRA --keys=$KEYS --zipf=$ZIPF_THETA --cross_ratio=$CROSS_RATIO &> output.txt < /dev/null &" $i
                done

                # launch the first process
                ssh_command "cd pasha; ./$BENCHMARK_EXECUTABLE --logtostderr=1 --id=0 --servers=\"$SERVER_STRING\"
                        --threads=$WORKER_NUM --partition_num=$PARTITION_NUM --granule_count=2000
                        --log_path=$LOG_PATH --lotus_checkpoint=$LOTUS_CHECKPOINT --persist_latency=0 --wal_group_commit_time=$WAL_GROUP_COMMIT_TIME --wal_group_commit_size=$WAL_GROUP_COMMIT_BATCH_SIZE
                        --partitioner=hash --hstore_command_logging=false
                        --replica_group=1 --lock_manager=0 --batch_flush=1 --lotus_async_repl=true --batch_size=0 --time_to_run=$TIME_TO_RUN --time_to_warmup=$TIME_TO_WARMUP
                        --use_cxl_transport=$USE_CXL_TRANS --use_output_thread=$USE_OUTPUT_THREAD --cxl_trans_entry_struct_size=$CXL_TRANS_ENTRY_STRUCT_SIZE --cxl_trans_entry_num=$CXL_TRANS_ENTRY_NUM
                        --enable_migration_optimization=$ENABLE_MIGRATION_OPTIMIZATION --migration_policy=$MIGRATION_POLICY --when_to_move_out=$WHEN_TO_MOVE_OUT --hw_cc_budget=$HW_CC_BUDGET
                        --enable_scc=$ENABLE_SCC --scc_mechanism=$SCC_MECH --model_cxl_search_overhead=$MODEL_CXL_SEARCH_OVERHEAD
                        --pre_migrate=$PRE_MIGRATE
                        --protocol=XTRA --keys=$KEYS --zipf=$ZIPF_THETA --cross_ratio=$CROSS_RATIO" 0

        else
                echo "Protocol not supported!"
                exit -1
        fi

        if [ $GATHER_OUTPUT == 1 ]; then
                gather_other_output $HOST_NUM
        fi

        kill_prev_exps $HOST_NUM
}

# process arguments
if [ $# -lt 1 ]; then
        print_usage
        exit -1
fi

typeset RUN_TYPE=$1

# global configurations
typeset PASHA_CXL_TRANS_ENTRY_STRUCT_SIZE=2048
typeset PASHA_CXL_TRANS_ENTRY_NUM=8192

typeset BASELINE_CXL_TRANS_ENTRY_STRUCT_SIZE=65536
typeset BASELINE_CXL_TRANS_ENTRY_NUM=8192

if [ $RUN_TYPE = "TPCC" ]; then
        if [ $# != 23 ]; then
                print_usage
                exit -1
        fi

        typeset SYSTEM_NAME=$2
        select_runtime_configuration "$RUN_TYPE" "$SYSTEM_NAME" || exit 1
        typeset PROTOCOL=$RUNTIME_PROTOCOL
        typeset HOST_NUM=$3
        typeset WORKER_NUM=$4
        typeset PARTITION_NUM_PER_HOST=$5
        typeset QUERY_TYPE=$6
        typeset REMOTE_NEWORDER_PERC=$7
        typeset REMOTE_PAYMENT_PERC=$8
        typeset USE_CXL_TRANS=$9
        typeset USE_OUTPUT_THREAD=${10}
        typeset ENABLE_MIGRATION_OPTIMIZATION=${11}
        typeset MIGRATION_POLICY=${12}
        typeset WHEN_TO_MOVE_OUT=${13}
        typeset HW_CC_BUDGET=${14}
        typeset ENABLE_SCC=${15}
        typeset SCC_MECH=${16}
        typeset PRE_MIGRATE=${17}
        typeset TIME_TO_RUN=${18}
        typeset TIME_TO_WARMUP=${19}
        typeset LOGGING_TYPE=${20}
        typeset EPOCH_LEN=${21}
        typeset MODEL_CXL_SEARCH_OVERHEAD=${22}
        typeset GATHER_OUTPUT=${23}

        if [ $PROTOCOL = "SundialPasha" ] || [ $PROTOCOL = "TwoPLPasha" ] || [ $PROTOCOL = "XTRA" ]; then
                typeset CXL_TRANS_ENTRY_STRUCT_SIZE=$PASHA_CXL_TRANS_ENTRY_STRUCT_SIZE
                typeset CXL_TRANS_ENTRY_NUM=$PASHA_CXL_TRANS_ENTRY_NUM
        else
                typeset CXL_TRANS_ENTRY_STRUCT_SIZE=$BASELINE_CXL_TRANS_ENTRY_STRUCT_SIZE
                typeset CXL_TRANS_ENTRY_NUM=$BASELINE_CXL_TRANS_ENTRY_NUM
        fi

        typeset LOG_PATH="/root/pasha_log"
        if [ $LOGGING_TYPE = "CXL_WAL" ]; then
                typeset LOTUS_CHECKPOINT=1
                typeset WAL_GROUP_COMMIT_TIME=0
                typeset WAL_GROUP_COMMIT_BATCH_SIZE=0

        elif [ $LOGGING_TYPE = "GROUP_WAL" ]; then
                typeset LOTUS_CHECKPOINT=1
                typeset WAL_GROUP_COMMIT_TIME=$EPOCH_LEN     # SiloR uses 40ms
                typeset WAL_GROUP_COMMIT_BATCH_SIZE=10

        elif [ $LOGGING_TYPE = "BLACKHOLE" ]; then
                typeset LOTUS_CHECKPOINT=0
                typeset WAL_GROUP_COMMIT_TIME=0
                typeset WAL_GROUP_COMMIT_BATCH_SIZE=0
        else
                print_usage
                exit -1
        fi

        run_exp_tpcc $PROTOCOL $HOST_NUM $WORKER_NUM $PARTITION_NUM_PER_HOST $QUERY_TYPE $REMOTE_NEWORDER_PERC $REMOTE_PAYMENT_PERC $USE_CXL_TRANS $USE_OUTPUT_THREAD $CXL_TRANS_ENTRY_STRUCT_SIZE $CXL_TRANS_ENTRY_NUM $ENABLE_MIGRATION_OPTIMIZATION $MIGRATION_POLICY $WHEN_TO_MOVE_OUT $HW_CC_BUDGET $ENABLE_SCC $SCC_MECH $PRE_MIGRATE $TIME_TO_RUN $TIME_TO_WARMUP $LOG_PATH $LOTUS_CHECKPOINT $WAL_GROUP_COMMIT_TIME $WAL_GROUP_COMMIT_BATCH_SIZE $MODEL_CXL_SEARCH_OVERHEAD $GATHER_OUTPUT
        exit 0
elif [ $RUN_TYPE = "YCSB" ]; then
        if [ $# -ne 24 ] && [ $# -ne 25 ] && [ $# -ne 26 ]; then
                print_usage
                exit -1
        fi

        typeset SYSTEM_NAME=$2
        select_runtime_configuration "$RUN_TYPE" "$SYSTEM_NAME" || exit 1
        typeset PROTOCOL=$RUNTIME_PROTOCOL
        typeset HOST_NUM=$3
        typeset WORKER_NUM=$4
        typeset QUERY_TYPE=$5
        typeset KEYS=$6
        typeset RW_RATIO=$7
        typeset ZIPF_THETA=$8
        typeset CROSS_RATIO=$9
        typeset USE_CXL_TRANS=${10}
        typeset USE_OUTPUT_THREAD=${11}
        typeset ENABLE_MIGRATION_OPTIMIZATION=${12}
        typeset MIGRATION_POLICY=${13}
        typeset WHEN_TO_MOVE_OUT=${14}
        typeset HW_CC_BUDGET=${15}
        typeset ENABLE_SCC=${16}
        typeset SCC_MECH=${17}
        typeset PRE_MIGRATE=${18}
        typeset TIME_TO_RUN=${19}
        typeset TIME_TO_WARMUP=${20}
        typeset LOGGING_TYPE=${21}
        typeset EPOCH_LEN=${22}
        typeset MODEL_CXL_SEARCH_OVERHEAD=${23}
        typeset GATHER_OUTPUT=${24}
        typeset KEYS_PER_TXN=10
        typeset GLOBAL_KEY_SPACE=true
        if [ $# -ge 25 ]; then
                KEYS_PER_TXN=${25}
        fi
        if [ $# -eq 26 ]; then
                GLOBAL_KEY_SPACE=${26}
        fi

        case "$GLOBAL_KEY_SPACE" in
                true|1)
                        GLOBAL_KEY_SPACE=true
                        ;;
                false|0)
                        GLOBAL_KEY_SPACE=false
                        ;;
                *)
                        echo "GLOBAL_KEY_SPACE must be true or false."
                        exit -1
                        ;;
        esac

        if [ "$GLOBAL_KEY_SPACE" = true ] && [ "$CROSS_RATIO" -ne 0 ]; then
                echo "CROSS_RATIO must be 0 when GLOBAL_KEY_SPACE=true."
                exit -1
        fi

        if [ $PROTOCOL = "SundialPasha" ] || [ $PROTOCOL = "TwoPLPasha" ] || [ $PROTOCOL = "XTRA" ]; then
                typeset CXL_TRANS_ENTRY_STRUCT_SIZE=$PASHA_CXL_TRANS_ENTRY_STRUCT_SIZE
                typeset CXL_TRANS_ENTRY_NUM=$PASHA_CXL_TRANS_ENTRY_NUM
        else
                typeset CXL_TRANS_ENTRY_STRUCT_SIZE=$BASELINE_CXL_TRANS_ENTRY_STRUCT_SIZE
                typeset CXL_TRANS_ENTRY_NUM=$BASELINE_CXL_TRANS_ENTRY_NUM
        fi

        typeset LOG_PATH="/root/pasha_log"
        if [ $LOGGING_TYPE = "CXL_WAL" ]; then
                typeset LOTUS_CHECKPOINT=1
                typeset WAL_GROUP_COMMIT_TIME=0
                typeset WAL_GROUP_COMMIT_BATCH_SIZE=0

        elif [ $LOGGING_TYPE = "GROUP_WAL" ]; then
                typeset LOTUS_CHECKPOINT=1
                typeset WAL_GROUP_COMMIT_TIME=$EPOCH_LEN   # SiloR uses 40ms
                typeset WAL_GROUP_COMMIT_BATCH_SIZE=10

        elif [ $LOGGING_TYPE = "BLACKHOLE" ]; then
                typeset LOTUS_CHECKPOINT=0
                typeset WAL_GROUP_COMMIT_TIME=0
                typeset WAL_GROUP_COMMIT_BATCH_SIZE=0
        else
                print_usage
                exit -1
        fi

        run_exp_ycsb $PROTOCOL $HOST_NUM $WORKER_NUM $QUERY_TYPE $KEYS $RW_RATIO $ZIPF_THETA $CROSS_RATIO $USE_CXL_TRANS $USE_OUTPUT_THREAD $CXL_TRANS_ENTRY_STRUCT_SIZE $CXL_TRANS_ENTRY_NUM $ENABLE_MIGRATION_OPTIMIZATION $MIGRATION_POLICY $WHEN_TO_MOVE_OUT $HW_CC_BUDGET $ENABLE_SCC $SCC_MECH $PRE_MIGRATE $TIME_TO_RUN $TIME_TO_WARMUP $LOG_PATH $LOTUS_CHECKPOINT $WAL_GROUP_COMMIT_TIME $WAL_GROUP_COMMIT_BATCH_SIZE $MODEL_CXL_SEARCH_OVERHEAD $GATHER_OUTPUT $KEYS_PER_TXN $GLOBAL_KEY_SPACE
        exit 0
elif [ $RUN_TYPE = "SmallBank" ]; then
        if [ $# -ne 22 ] && [ $# -ne 23 ]; then
                print_usage
                exit -1
        fi

        typeset SYSTEM_NAME=$2
        select_runtime_configuration "$RUN_TYPE" "$SYSTEM_NAME" || exit 1
        typeset PROTOCOL=$RUNTIME_PROTOCOL
        typeset HOST_NUM=$3
        typeset WORKER_NUM=$4
        typeset KEYS=$5
        typeset ZIPF_THETA=$6
        typeset CROSS_RATIO=$7
        typeset USE_CXL_TRANS=$8
        typeset USE_OUTPUT_THREAD=$9
        typeset ENABLE_MIGRATION_OPTIMIZATION=${10}
        typeset MIGRATION_POLICY=${11}
        typeset WHEN_TO_MOVE_OUT=${12}
        typeset HW_CC_BUDGET=${13}
        typeset ENABLE_SCC=${14}
        typeset SCC_MECH=${15}
        typeset PRE_MIGRATE=${16}
        typeset TIME_TO_RUN=${17}
        typeset TIME_TO_WARMUP=${18}
        typeset LOGGING_TYPE=${19}
        typeset EPOCH_LEN=${20}
        typeset MODEL_CXL_SEARCH_OVERHEAD=${21}
        typeset GATHER_OUTPUT=${22}
        typeset GLOBAL_KEY_SPACE=true
        if [ $# -eq 23 ]; then
                GLOBAL_KEY_SPACE=${23}
        fi

        case "$GLOBAL_KEY_SPACE" in
                true|1)
                        GLOBAL_KEY_SPACE=true
                        ;;
                false|0)
                        GLOBAL_KEY_SPACE=false
                        ;;
                *)
                        echo "GLOBAL_KEY_SPACE must be true or false."
                        exit -1
                        ;;
        esac

        if [ "$GLOBAL_KEY_SPACE" = true ] && [ "$CROSS_RATIO" -ne 0 ]; then
                echo "CROSS_RATIO must be 0 when GLOBAL_KEY_SPACE=true."
                exit -1
        fi

        if [ $PROTOCOL = "SundialPasha" ] || [ $PROTOCOL = "TwoPLPasha" ] || [ $PROTOCOL = "XTRA" ]; then
                typeset CXL_TRANS_ENTRY_STRUCT_SIZE=$PASHA_CXL_TRANS_ENTRY_STRUCT_SIZE
                typeset CXL_TRANS_ENTRY_NUM=$PASHA_CXL_TRANS_ENTRY_NUM
        else
                typeset CXL_TRANS_ENTRY_STRUCT_SIZE=$BASELINE_CXL_TRANS_ENTRY_STRUCT_SIZE
                typeset CXL_TRANS_ENTRY_NUM=$BASELINE_CXL_TRANS_ENTRY_NUM
        fi

        typeset LOG_PATH="/root/pasha_log"
        if [ $LOGGING_TYPE = "CXL_WAL" ]; then
                typeset LOTUS_CHECKPOINT=1
                typeset WAL_GROUP_COMMIT_TIME=0
                typeset WAL_GROUP_COMMIT_BATCH_SIZE=0

        elif [ $LOGGING_TYPE = "GROUP_WAL" ]; then
                typeset LOTUS_CHECKPOINT=1
                typeset WAL_GROUP_COMMIT_TIME=$EPOCH_LEN   # SiloR uses 40ms
                typeset WAL_GROUP_COMMIT_BATCH_SIZE=10

        elif [ $LOGGING_TYPE = "BLACKHOLE" ]; then
                typeset LOTUS_CHECKPOINT=0
                typeset WAL_GROUP_COMMIT_TIME=0
                typeset WAL_GROUP_COMMIT_BATCH_SIZE=0
        else
                print_usage
                exit -1
        fi

        run_exp_smallbank $PROTOCOL $HOST_NUM $WORKER_NUM $KEYS $ZIPF_THETA $CROSS_RATIO $USE_CXL_TRANS $USE_OUTPUT_THREAD $CXL_TRANS_ENTRY_STRUCT_SIZE $CXL_TRANS_ENTRY_NUM $ENABLE_MIGRATION_OPTIMIZATION $MIGRATION_POLICY $WHEN_TO_MOVE_OUT $HW_CC_BUDGET $ENABLE_SCC $SCC_MECH $PRE_MIGRATE $TIME_TO_RUN $TIME_TO_WARMUP $LOG_PATH $LOTUS_CHECKPOINT $WAL_GROUP_COMMIT_TIME $WAL_GROUP_COMMIT_BATCH_SIZE $MODEL_CXL_SEARCH_OVERHEAD $GATHER_OUTPUT $GLOBAL_KEY_SPACE
        exit 0

elif [ $RUN_TYPE = "TATP" ]; then
        if [ $# != 22 ]; then
                print_usage
                exit -1
        fi

        typeset SYSTEM_NAME=$2
        select_runtime_configuration "$RUN_TYPE" "$SYSTEM_NAME" || exit 1
        typeset PROTOCOL=$RUNTIME_PROTOCOL
        typeset HOST_NUM=$3
        typeset WORKER_NUM=$4
        typeset KEYS=$5
        typeset ZIPF_THETA=$6
        typeset CROSS_RATIO=$7
        typeset USE_CXL_TRANS=$8
        typeset USE_OUTPUT_THREAD=$9
        typeset ENABLE_MIGRATION_OPTIMIZATION=${10}
        typeset MIGRATION_POLICY=${11}
        typeset WHEN_TO_MOVE_OUT=${12}
        typeset HW_CC_BUDGET=${13}
        typeset ENABLE_SCC=${14}
        typeset SCC_MECH=${15}
        typeset PRE_MIGRATE=${16}
        typeset TIME_TO_RUN=${17}
        typeset TIME_TO_WARMUP=${18}
        typeset LOGGING_TYPE=${19}
        typeset EPOCH_LEN=${20}
        typeset MODEL_CXL_SEARCH_OVERHEAD=${21}
        typeset GATHER_OUTPUT=${22}

        if [ $PROTOCOL = "SundialPasha" ] || [ $PROTOCOL = "TwoPLPasha" ] || [ $PROTOCOL = "XTRA" ]; then
                typeset CXL_TRANS_ENTRY_STRUCT_SIZE=$PASHA_CXL_TRANS_ENTRY_STRUCT_SIZE
                typeset CXL_TRANS_ENTRY_NUM=$PASHA_CXL_TRANS_ENTRY_NUM
        else
                typeset CXL_TRANS_ENTRY_STRUCT_SIZE=$BASELINE_CXL_TRANS_ENTRY_STRUCT_SIZE
                typeset CXL_TRANS_ENTRY_NUM=$BASELINE_CXL_TRANS_ENTRY_NUM
        fi

        typeset LOG_PATH="/root/pasha_log"
        if [ $LOGGING_TYPE = "CXL_WAL" ]; then
                typeset LOTUS_CHECKPOINT=1
                typeset WAL_GROUP_COMMIT_TIME=0
                typeset WAL_GROUP_COMMIT_BATCH_SIZE=0

        elif [ $LOGGING_TYPE = "GROUP_WAL" ]; then
                typeset LOTUS_CHECKPOINT=1
                typeset WAL_GROUP_COMMIT_TIME=$EPOCH_LEN   # SiloR uses 40ms
                typeset WAL_GROUP_COMMIT_BATCH_SIZE=10

        elif [ $LOGGING_TYPE = "BLACKHOLE" ]; then
                typeset LOTUS_CHECKPOINT=0
                typeset WAL_GROUP_COMMIT_TIME=0
                typeset WAL_GROUP_COMMIT_BATCH_SIZE=0
        else
                print_usage
                exit -1
        fi

        run_exp_tatp $PROTOCOL $HOST_NUM $WORKER_NUM $KEYS $ZIPF_THETA $CROSS_RATIO $USE_CXL_TRANS $USE_OUTPUT_THREAD $CXL_TRANS_ENTRY_STRUCT_SIZE $CXL_TRANS_ENTRY_NUM $ENABLE_MIGRATION_OPTIMIZATION $MIGRATION_POLICY $WHEN_TO_MOVE_OUT $HW_CC_BUDGET $ENABLE_SCC $SCC_MECH $PRE_MIGRATE $TIME_TO_RUN $TIME_TO_WARMUP $LOG_PATH $LOTUS_CHECKPOINT $WAL_GROUP_COMMIT_TIME $WAL_GROUP_COMMIT_BATCH_SIZE $MODEL_CXL_SEARCH_OVERHEAD $GATHER_OUTPUT
        exit 0
elif [ $RUN_TYPE = "KILL" ]; then
        if [ $# != 2 ]; then
                print_usage
                exit -1
        fi

        typeset HOST_NUM=$2

        kill_prev_exps "$HOST_NUM" || exit 1

        exit 0
elif [ $RUN_TYPE = "COMPILE" ]; then
        if [ $# != 1 ]; then
                print_usage
                exit -1
        fi

        build_all_variants || exit 1
        exit 0
elif [ $RUN_TYPE = "COMPILE_SYNC" ]; then
        if [ $# != 2 ]; then
                print_usage
                exit -1
        fi

        typeset HOST_NUM=$2

        build_all_variants || exit 1
        sync_binaries "$HOST_NUM" || exit 1

        exit 0
elif [ $RUN_TYPE = "CI" ]; then
        if [ $# != 3 ]; then
                print_usage
                exit -1
        fi

        typeset HOST_NUM=$2
        typeset WORKER_NUM=$3

        echo "CI under construction!"

        exit -1
elif [ $RUN_TYPE = "COLLECT_OUTPUTS" ]; then
        if [ $# != 2 ]; then
                print_usage
                exit -1
        fi

        typeset HOST_NUM=$2

        gather_other_output $HOST_NUM

        exit 0
else
        print_usage
        exit -1
fi
