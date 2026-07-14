# Coordination Directory 哈希冲突模拟测试程序 - 使用指南

## 📋 文件清单

```
test_coord_dir_hash.cpp              # 主程序源代码
build_test_coord_dir_hash.sh         # 编译脚本
run_coord_dir_tests.sh               # 完整测试套件
quick_compare.sh                      # 快速对比脚本
COORD_DIR_HASH_TEST_README.md        # 详细文档
```

## 🚀 快速开始

### 1. 编译程序
```bash
bash build_test_coord_dir_hash.sh
```

### 2. 运行基本测试
```bash
# 查看帮助
./test_coord_dir_hash --help

# 基本测试 (100MB表, 8B条目, 4KB步长, 100万地址)
./test_coord_dir_hash -s 100 -e 8 -t 4096 -n 1000000
```

### 3. 快速对比不同配置
```bash
# 自动测试多种配置并对比
bash quick_compare.sh
```

### 4. 运行完整测试套件
```bash
# 运行所有预定义的测试场景
bash run_coord_dir_tests.sh
```

## 🎯 核心功能

### 可调参数

| 参数 | 选项 | 说明 | 示例 |
|------|------|------|------|
| 表大小 | `-s <MB>` | Coordination Directory 大小 (MB) | `-s 100` |
| 条目大小 | `-e <bytes>` | 每个条目字节数 | `-e 8` |
| 哈希函数 | `-h <name>` | murmur3/fnv1a/xxhash/modulo/identity | `-h murmur3` |
| 起始地址 | `-a <hex>` | 起始地址 (十六进制) | `-a 100000000` |
| 步长 | `-t <bytes>` | 地址间隔 | `-t 4096` |
| 地址数量 | `-n <count>` | 测试地址总数 | `-n 1000000` |
| 详细输出 | `-v` | 显示进度 | `-v` |
| 关闭直方图 | `--no-histogram` | 不显示碰撞分布 | `--no-histogram` |

### 支持的哈希函数

1. **murmur3** (默认) - MurmurHash3 64-bit finalizer
   - 来自 CoordDir.h 的实现
   - 优秀的雪崩效应
   - 对齐友好

2. **fnv1a** - FNV-1a hash
   - 经典哈希算法
   - 简单高效

3. **xxhash** - xxHash inspired
   - 高性能
   - 良好的分布

4. **modulo** - Simple modulo
   - 基础取模
   - 用于对比

5. **identity** - No hashing
   - 无哈希
   - 测试最坏情况

## 📊 输出解读

### 配置信息
```
Configuration:
  Table size:     100 MB
  Entry size:     8 bytes
  Num entries:    13107200       # 总条目数 = 100MB / 8B
  Hash function:  murmur3
  Start address:  0x0
  Stride:         4096 bytes (0x1000)
  Num addresses:  1000000
```

### 关键指标
```
Statistics:
  Total addresses tested: 1000000        # 测试的地址数
  Unique slots used:      999891         # 使用的唯一槽位
  Load factor:            0.076267       # 负载因子 (7.6%)
  Total collisions:       109            # 碰撞总数
  Max per slot:           2              # 最大链长
  Collision rate:         0.01%          # 碰撞率
```

### 碰撞直方图
```
Collision Histogram:
  Entries/Slot | Num Slots | Percentage
  -------------|-----------|------------
            1  |    999782 |     99.99%  # 无碰撞的槽位
            2  |       109 |      0.01%  # 有1次碰撞的槽位
```

## 🔬 典型测试场景

### 场景 1: 验证默认配置
```bash
./test_coord_dir_hash -s 100 -e 8 -t 4096 -n 1000000 -h murmur3
```
**目的**: 验证当前 CoordDir.h 的设计是否合理
**预期**: 碰撞率 < 0.1%

### 场景 2: 测试内存受限环境
```bash
./test_coord_dir_hash -s 50 -e 8 -t 4096 -n 1000000
./test_coord_dir_hash -s 25 -e 8 -t 4096 -n 1000000
```
**目的**: 评估减少表大小的影响
**观察**: 负载因子和碰撞率的变化

### 场景 3: 对齐敏感性测试
```bash
./test_coord_dir_hash -t 4096 -n 1000000   # 4KB
./test_coord_dir_hash -t 8192 -n 1000000   # 8KB
./test_coord_dir_hash -t 2097152 -n 1000000 # 2MB
```
**目的**: 确认哈希函数对对齐地址的处理
**预期**: 不同步长下碰撞率应该相近

### 场景 4: 压力测试
```bash
./test_coord_dir_hash -s 10 -e 8 -t 4096 -n 5000000 -v
```
**目的**: 测试高负载情况
**观察**: 碰撞率和最大链长

### 场景 5: 哈希函数对比
```bash
for hash in murmur3 fnv1a xxhash; do
    echo "=== $hash ==="
    ./test_coord_dir_hash -h $hash -s 100 -e 8 -t 4096 -n 1000000 --no-histogram
done
```
**目的**: 对比不同哈希函数的性能
**观察**: 碰撞率和分布均匀性

## 📈 性能参考

| 地址数量 | 典型耗时 | 内存使用 |
|---------|---------|---------|
| 100K | ~10-50ms | < 100MB |
| 1M | ~100-500ms | < 100MB |
| 10M | ~1-5s | ~100MB |

## ⚠️ 注意事项

1. **内存限制**: 确保系统有足够内存容纳 coordination directory
2. **测试时间**: 地址数量过大会导致测试时间较长
3. **哈希质量**: identity 哈希仅用于测试，不应用于生产环境

## 🎓 理论背景

### 负载因子 (Load Factor)
```
α = n / m
```
- n = 使用的槽位数
- m = 总槽位数
- 理想情况: α < 0.75

### 预期碰撞数
对于均匀哈希函数:
```
预期碰撞数 ≈ n² / (2m)
```

### MurmurHash3 特性
- ✅ 雪崩效应好
- ✅ 对齐友好 (低位为0也能均匀分布)
- ✅ 性能高 (~10-15 cycles)
- ✅ 分布质量优秀

## 🔧 自定义和扩展

### 添加新的哈希函数
编辑 `test_coord_dir_hash.cpp`:
```cpp
uint64_t hash_my_custom(uint64_t key) {
    // 你的实现
    return key;
}

HashFunction hash_functions[] = {
    // ...
    {"mycustom", hash_my_custom},
};
```

### 创建自定义测试
```bash
#!/bin/bash
# my_custom_test.sh

# 测试不同配置
for size in 10 50 100 200; do
    ./test_coord_dir_hash -s $size -e 8 -t 4096 -n 1000000
done
```

## 📚 相关文档

- `COORD_DIR_HASH_TEST_README.md` - 详细文档和理论说明
- `CoordDir.h` - 原始 coordination directory 实现
- `run_coord_dir_tests.sh` - 完整测试套件源码

## ✅ 推荐配置

基于测试结果，推荐的生产环境配置:

```bash
# 推荐配置
Table size:     100 MB
Entry size:     8 bytes
Hash function:  murmur3
Expected:       Collision rate < 0.1%
                Load factor < 10%
```

## 🐛 故障排查

### 问题: 编译失败
```bash
# 解决: 确保使用 C++17
g++ -std=c++17 -O3 test_coord_dir_hash.cpp -o test_coord_dir_hash
```

### 问题: 内存不足
```bash
# 解决: 减少测试规模
./test_coord_dir_hash -s 10 -n 100000
```

### 问题: 运行时间过长
```bash
# 解决: 减少地址数量
./test_coord_dir_hash -n 100000  # 而不是 1000000
```

## 📞 支持

如有问题或建议，请参考:
1. 详细文档: `COORD_DIR_HASH_TEST_README.md`
2. 源码注释: `test_coord_dir_hash.cpp`
3. 测试示例: `run_coord_dir_tests.sh`
