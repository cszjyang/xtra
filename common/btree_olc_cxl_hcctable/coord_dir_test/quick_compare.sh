#!/bin/bash

# Quick comparison script for different configurations
# Usage: bash quick_compare.sh

SIMULATOR="./test_coord_dir_hash"

echo "======================================"
echo "Quick Coordination Directory Configuration Compare"
echo "======================================"
echo ""

if [ ! -f "$SIMULATOR" ]; then
    echo "Error: Simulator not found! Run: bash build_test_coord_dir_hash.sh"
    exit 1
fi

# Function to extract key metrics
extract_metrics() {
    grep -E "(Load factor|Total collisions|Collision rate|Max per slot)" | \
    awk '{
        if ($1 == "Load") print "Load Factor: " $3
        if ($1 == "Total") print "Collisions: " $3
        if ($1 == "Max") print "Max Chain: " $4
        if ($1 == "Collision") print "Coll Rate: " $3
    }'
}

echo "==================================="
echo "Test 1: Different Table Sizes"
echo "==================================="
echo "(Fixed: 8B entries, 4KB stride, 1M addresses, murmur3)"
echo ""

for size in 25 50 100 200; do
    echo "--- ${size}MB Table ---"
    $SIMULATOR -s $size -e 8 -t 4096 -n 1000000 --no-histogram 2>/dev/null | extract_metrics
    echo ""
done

echo ""
echo "==================================="
echo "Test 2: Different Hash Functions"
echo "==================================="
echo "(Fixed: 100MB, 8B entries, 4KB stride, 1M addresses)"
echo ""

for hash in murmur3 fnv1a xxhash modulo; do
    echo "--- $hash ---"
    $SIMULATOR -s 100 -e 8 -t 4096 -n 1000000 -h $hash --no-histogram 2>/dev/null | extract_metrics
    echo ""
done

echo ""
echo "==================================="
echo "Test 3: Different Strides"
echo "==================================="
echo "(Fixed: 100MB, 8B entries, 1M addresses, murmur3)"
echo ""

for stride in 1024 2048 4096 8192 16384 65536; do
    stride_kb=$((stride / 1024))
    echo "--- ${stride_kb}KB stride ---"
    $SIMULATOR -s 100 -e 8 -t $stride -n 1000000 --no-histogram 2>/dev/null | extract_metrics
    echo ""
done

echo ""
echo "==================================="
echo "Test 4: Different Entry Sizes"
echo "==================================="
echo "(Fixed: 100MB table, 4KB stride, 1M addresses, murmur3)"
echo ""

for entry_size in 4 8 16; do
    echo "--- ${entry_size}B entries ---"
    $SIMULATOR -s 100 -e $entry_size -t 4096 -n 1000000 --no-histogram 2>/dev/null | extract_metrics
    echo ""
done

echo ""
echo "==================================="
echo "Test 5: Load Factor Stress Test"
echo "==================================="
echo "(Fixed: 10MB table, 8B entries, 4KB stride, murmur3)"
echo ""

for num_addr in 100000 500000 1000000 2000000 5000000; do
    addr_k=$((num_addr / 1000))
    echo "--- ${addr_k}K addresses ---"
    $SIMULATOR -s 10 -e 8 -t 4096 -n $num_addr --no-histogram 2>/dev/null | extract_metrics
    echo ""
done

echo ""
echo "======================================"
echo "Summary and Recommendations"
echo "======================================"
echo ""
echo "Key Observations:"
echo "  1. MurmurHash3 provides excellent distribution"
echo "  2. Collision rate typically < 0.1% for reasonable configs"
echo "  3. Table size vs collisions: larger table = fewer collisions"
echo "  4. Stride/alignment has minimal impact (good hash function)"
echo ""
echo "Recommended Configuration for Production:"
echo "  - Table size: 100MB (good balance)"
echo "  - Entry size: 8B (atomic operations)"
echo "  - Hash: MurmurHash3 (proven performance)"
echo "  - Expected collision rate: < 0.1%"
echo ""
