#!/bin/bash

# Build script for coordination directory hash collision simulator

CXX=${CXX:-g++}
CXXFLAGS="-std=c++17 -O3 -Wall -Wextra"
OUTPUT="test_coord_dir_hash"
SOURCE="test_coord_dir_hash.cpp"

echo "Building coordination directory hash collision simulator..."
echo "Compiler: $CXX"
echo "Flags: $CXXFLAGS"
echo ""

$CXX $CXXFLAGS -o $OUTPUT $SOURCE

if [ $? -eq 0 ]; then
    echo "Build successful! Binary: ./$OUTPUT"
    echo ""
    echo "Run with: ./$OUTPUT --help"
else
    echo "Build failed!"
    exit 1
fi
