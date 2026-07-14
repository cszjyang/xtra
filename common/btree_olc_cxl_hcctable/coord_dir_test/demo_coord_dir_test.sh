#!/bin/bash

# Visual demonstration script - shows the simulator in action with different configs

SIMULATOR="./test_coord_dir_hash"

echo "╔════════════════════════════════════════════════════════════════════╗"
echo "║     Coordination Directory Hash Collision Simulator - Visual Demo             ║"
echo "╚════════════════════════════════════════════════════════════════════╝"
echo ""

if [ ! -f "$SIMULATOR" ]; then
    echo "❌ Error: Simulator not found!"
    echo "   Run: bash build_test_coord_dir_hash.sh"
    exit 1
fi

echo "This demo will run several quick tests to showcase the simulator's capabilities."
echo "Press Enter to continue..."
read

# Demo 1: Basic test
echo ""
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "📋 Demo 1: Basic Test"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "Configuration: 100MB table, 8B entries, 4KB stride, 100K addresses"
echo ""
$SIMULATOR -s 100 -e 8 -t 4096 -n 100000

echo ""
echo "Press Enter for next demo..."
read

# Demo 2: Comparing hash functions
echo ""
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "🔍 Demo 2: Hash Function Comparison"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo ""

for hash in murmur3 fnv1a xxhash; do
    echo "--- Testing: $hash ---"
    $SIMULATOR -s 100 -e 8 -t 4096 -n 50000 -h $hash --no-histogram | \
        grep -E "(Hash function|Load factor|Collision rate)"
    echo ""
done

echo "Press Enter for next demo..."
read

# Demo 3: Table size impact
echo ""
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "📊 Demo 3: Table Size Impact"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "Fixed: 8B entries, 4KB stride, 50K addresses"
echo ""

for size in 25 50 100; do
    echo "--- Table size: ${size}MB ---"
    $SIMULATOR -s $size -e 8 -t 4096 -n 50000 --no-histogram | \
        grep -E "(Num entries|Load factor|Collision rate|Max per slot)"
    echo ""
done

echo "Press Enter for next demo..."
read

# Demo 4: Stride variation
echo ""
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "📏 Demo 4: Stride/Alignment Impact"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "Fixed: 100MB, 8B entries, 50K addresses"
echo ""

for stride in 4096 8192 16384; do
    stride_kb=$((stride / 1024))
    echo "--- Stride: ${stride_kb}KB ---"
    $SIMULATOR -s 100 -e 8 -t $stride -n 50000 --no-histogram | \
        grep -E "(Stride|Load factor|Collision rate)"
    echo ""
done

echo "Press Enter for final demo..."
read

# Demo 5: Stress test with visualization
echo ""
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "⚡ Demo 5: Stress Test with Histogram"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "Configuration: Small 10MB table, 100K addresses (high load)"
echo ""
$SIMULATOR -s 10 -e 8 -t 4096 -n 100000

echo ""
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "✅ Demo Complete!"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo ""
echo "Key Takeaways:"
echo "  ✓ MurmurHash3 provides excellent distribution"
echo "  ✓ Collision rates typically < 1% for reasonable configurations"
echo "  ✓ Table size significantly impacts collision rate"
echo "  ✓ Hash function quality is more important than stride alignment"
echo ""
echo "Next Steps:"
echo "  • Run full test suite: bash run_coord_dir_tests.sh"
echo "  • Quick comparison: bash quick_compare.sh"
echo "  • Custom test: ./test_coord_dir_hash --help"
echo "  • Read documentation: COORD_DIR_HASH_TEST_README.md"
echo ""
