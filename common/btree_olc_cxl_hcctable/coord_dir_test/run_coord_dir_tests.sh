#!/bin/bash

# Comprehensive test suite for coordination directory hash collision simulator
# This script runs multiple scenarios to validate the design

OUTPUT_DIR="coord_dir_test_results"
SIMULATOR="./test_coord_dir_hash"

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

echo "======================================"
echo "Coordination Directory Hash Collision Test Suite"
echo "======================================"
echo ""

# Check if simulator exists
if [ ! -f "$SIMULATOR" ]; then
    echo -e "${RED}Error: Simulator not found!${NC}"
    echo "Please run: bash build_test_coord_dir_hash.sh"
    exit 1
fi

# Create output directory
mkdir -p "$OUTPUT_DIR"

# Function to run a test
run_test() {
    local test_name=$1
    shift
    local args="$@"
    
    echo -e "${YELLOW}Running: $test_name${NC}"
    echo "Command: $SIMULATOR $args"
    echo ""
    
    $SIMULATOR $args | tee "$OUTPUT_DIR/${test_name}.txt"
    echo ""
    echo "----------------------------------------"
    echo ""
}

# Test 1: Baseline - 100MB table, 8B entries, 4KB stride (similar to real scenario)
run_test "test1_baseline_100MB_8B_4KB" \
    -s 100 -e 8 -t 4096 -n 1000000 -h murmur3

# Test 2: Smaller table - 50MB to see higher load factor
run_test "test2_smaller_50MB_8B_4KB" \
    -s 50 -e 8 -t 4096 -n 1000000 -h murmur3

# Test 3: Smaller entries - 4B entries (tighter packing)
run_test "test3_baseline_100MB_4B_4KB" \
    -s 100 -e 4 -t 4096 -n 1000000 -h murmur3

# Test 4: Larger stride - 8KB (typical page size on some systems)
run_test "test4_baseline_100MB_8B_8KB" \
    -s 100 -e 8 -t 8192 -n 1000000 -h murmur3

# Test 5: Very large stride - 2MB (huge pages)
run_test "test5_baseline_100MB_8B_2MB" \
    -s 100 -e 8 -t 2097152 -n 1000000 -h murmur3

# Test 6: Different hash function - FNV1a
run_test "test6_fnv1a_100MB_8B_4KB" \
    -s 100 -e 8 -t 4096 -n 1000000 -h fnv1a

# Test 7: Different hash function - xxHash
run_test "test7_xxhash_100MB_8B_4KB" \
    -s 100 -e 8 -t 4096 -n 1000000 -h xxhash

# Test 8: Identity hash (worst case - no hashing)
run_test "test8_identity_100MB_8B_4KB" \
    -s 100 -e 8 -t 4096 -n 100000 -h identity

# Test 9: High load scenario - many addresses, small table
run_test "test9_high_load_10MB_8B_4KB" \
    -s 10 -e 8 -t 4096 -n 5000000 -h murmur3

# Test 10: Realistic CXL scenario - nodes starting at high address
run_test "test10_cxl_realistic_100MB_8B_4KB" \
    -s 100 -e 8 -t 4096 -n 1000000 -h murmur3 -a 100000000

# Test 11: Stress test - very small table
run_test "test11_stress_1MB_8B_4KB" \
    -s 1 -e 8 -t 4096 -n 500000 -h murmur3

# Test 12: Compare all hash functions side by side
echo -e "${GREEN}Comparison: All hash functions (100MB, 8B, 4KB stride)${NC}"
echo ""
for hash_func in murmur3 fnv1a xxhash modulo; do
    echo "=== Hash: $hash_func ==="
    $SIMULATOR -s 100 -e 8 -t 4096 -n 1000000 -h $hash_func --no-histogram | grep -E "(Load factor|Total collisions|Max per slot)"
    echo ""
done | tee "$OUTPUT_DIR/test12_hash_comparison.txt"

echo "----------------------------------------"
echo ""

# Test 13: Vary table sizes
echo -e "${GREEN}Comparison: Varying table sizes (8B entries, 4KB stride, murmur3)${NC}"
echo ""
for size in 10 25 50 100 200; do
    echo "=== Table size: ${size}MB ==="
    $SIMULATOR -s $size -e 8 -t 4096 -n 1000000 -h murmur3 --no-histogram | grep -E "(Num entries|Load factor|Total collisions|Collision rate)"
    echo ""
done | tee "$OUTPUT_DIR/test13_table_size_comparison.txt"

echo "----------------------------------------"
echo ""

# Test 14: Vary strides (alignment patterns)
echo -e "${GREEN}Comparison: Varying strides (100MB, 8B entries, murmur3)${NC}"
echo ""
for stride in 512 1024 2048 4096 8192 16384 65536; do
    echo "=== Stride: ${stride} bytes ==="
    $SIMULATOR -s 100 -e 8 -t $stride -n 1000000 -h murmur3 --no-histogram | grep -E "(Load factor|Total collisions|Collision rate)"
    echo ""
done | tee "$OUTPUT_DIR/test14_stride_comparison.txt"

echo "----------------------------------------"
echo ""

echo -e "${GREEN}All tests completed!${NC}"
echo "Results saved in: $OUTPUT_DIR/"
echo ""
echo "Summary of key findings:"
echo "  - Check test12 for hash function comparison"
echo "  - Check test13 for optimal table size"
echo "  - Check test14 for stride/alignment impact"
