# Coordination Directory Hash Collision Simulator

这个独立程序用于模拟和测试 coordination directory 在发生哈希冲突时的负载因子和性能特征。

## 功能特性

### 高度可配置的参数

1. **Coordination Directory 大小**
   - 可调范围：1MB ~ 数百MB
   - 示例：`-s 100` (100MB), `-s 50` (50MB)

2. **Lock Entry 大小**
   - 可调范围：1B ~ 数百B
   - 典型值：`-e 8` (8字节), `-e 4` (4字节)
   - 影响：决定 coordination directory 中的条目数量

3. **哈希函数**
   - **MurmurHash3** (`-h murmur3`): 默认，来自 CoordDir.h 的实现
   - **FNV-1a** (`-h fnv1a`): 经典哈希函数
   - **xxHash** (`-h xxhash`): 高性能哈希
   - **Modulo** (`-h modulo`): 简单取模
   - **Identity** (`-h identity`): 无哈希（用于测试最坏情况）

4. **地址生成参数**
   - **起始地址** (`-a <hex>`): 可以从任意地址开始，例如 `-a 100000000`
   - **Stride/步长** (`-t <bytes>`): 相邻地址间隔
     - 4KB: `-t 4096` (典型页面大小)
     - 8KB: `-t 8192`
     - 2MB: `-t 2097152` (大页)
   - **测试地址数量** (`-n <count>`): 要测试的地址总数

5. **输出选项**
   - **详细模式** (`-v`): 显示处理进度
   - **直方图** (默认开启，可用 `--no-histogram` 关闭)

## 编译和运行

### 快速开始

```bash
# 1. 编译
bash build_test_coord_dir_hash.sh

# 2. 查看帮助
./test_coord_dir_hash --help

# 3. 运行一个简单测试
./test_coord_dir_hash -s 100 -e 8 -t 4096 -n 1000000
```

### 运行完整测试套件

```bash
# 运行所有预定义的测试场景
bash run_coord_dir_tests.sh

# 结果会保存在 coord_dir_test_results/ 目录
```

## 使用示例

### 示例1: 基本测试
```bash
# 100MB coordination directory, 8B entries, 4KB stride, 1M addresses
./test_coord_dir_hash -s 100 -e 8 -t 4096 -n 1000000
```

### 示例2: 测试不同的哈希函数
```bash
# MurmurHash3
./test_coord_dir_hash -h murmur3 -s 100 -e 8 -t 4096 -n 1000000

# FNV-1a
./test_coord_dir_hash -h fnv1a -s 100 -e 8 -t 4096 -n 1000000

# xxHash
./test_coord_dir_hash -h xxhash -s 100 -e 8 -t 4096 -n 1000000
```

### 示例3: 测试不同的表大小
```bash
# 50MB table (更高的负载因子)
./test_coord_dir_hash -s 50 -e 8 -t 4096 -n 1000000

# 200MB table (更低的负载因子)
./test_coord_dir_hash -s 200 -e 8 -t 4096 -n 1000000
```

### 示例4: 测试不同的 stride (对齐模式)
```bash
# 4KB stride (常见的页面大小)
./test_coord_dir_hash -t 4096 -n 1000000

# 8KB stride
./test_coord_dir_hash -t 8192 -n 1000000

# 2MB stride (大页)
./test_coord_dir_hash -t 2097152 -n 1000000
```

### 示例5: 模拟真实 CXL 场景
```bash
# 从高地址开始，4KB 对齐的节点
./test_coord_dir_hash -a 100000000 -t 4096 -s 100 -e 8 -n 1000000
```

### 示例6: 压力测试
```bash
# 小表 + 大量地址 = 高碰撞率
./test_coord_dir_hash -s 10 -e 8 -t 4096 -n 5000000 -v
```

## 输出说明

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

### 统计信息
```
Statistics:
  Total addresses tested: 1000000        # 测试的地址总数
  Unique slots used:      999891         # 使用的唯一槽位数
  Load factor:            0.076267       # 负载因子 = 使用槽位 / 总槽位
  Total collisions:       109            # 总碰撞次数
  Max per slot:           2              # 单个槽位最大碰撞数
  Collision rate:         0.01%          # 碰撞率
```

### 碰撞直方图
```
Collision Histogram:
  Entries/Slot | Num Slots | Percentage
  -------------|-----------|------------
            1  |    999782 |     99.99%  # 99.99% 的槽位只有1个条目
            2  |       109 |      0.01%  # 0.01% 的槽位有2个条目
```

## 设计验证要点

### 1. 哈希函数质量
- **目标**: 碰撞率 < 0.1%，负载因子均匀
- **方法**: 比较不同哈希函数的碰撞率和分布
- **命令**: `bash run_coord_dir_tests.sh` 查看 test12

### 2. 表大小优化
- **目标**: 平衡内存使用和碰撞率
- **方法**: 测试不同大小，观察负载因子变化
- **命令**: 查看 test13 的结果

### 3. 对齐敏感性
- **目标**: 确保对齐地址不会导致聚集
- **方法**: 测试不同 stride，确认分布仍然均匀
- **命令**: 查看 test14 的结果

### 4. 最坏情况分析
- **目标**: 了解系统在极端情况下的行为
- **方法**: 使用 identity 哈希或极小表
- **命令**: `./test_coord_dir_hash -h identity -s 10 -e 8 -t 4096 -n 100000`

## 理论背景

### 负载因子 (Load Factor)
```
α = n / m
```
- n = 实际使用的槽位数
- m = 总槽位数
- α 越小，碰撞概率越低

### 预期碰撞数 (Birthday Paradox)
对于好的哈希函数，插入 n 个元素到 m 个槽位：
```
预期碰撞数 ≈ n²/(2m)
```

### MurmurHash3 优势
1. **雪崩效应**: 输入的微小变化导致输出剧烈变化
2. **对齐友好**: 即使输入有对齐模式（如低位为0），输出仍均匀
3. **高性能**: ~10-15 CPU cycles

## 典型应用场景

### 场景1: 验证当前设计
```bash
# 模拟真实工作负载
./test_coord_dir_hash -s 100 -e 8 -t 4096 -n 1000000 -h murmur3
```
**预期结果**: 碰撞率 < 0.1%，负载因子 < 10%

### 场景2: 内存受限环境
```bash
# 测试更小的表是否可接受
./test_coord_dir_hash -s 50 -e 8 -t 4096 -n 1000000
./test_coord_dir_hash -s 25 -e 8 -t 4096 -n 1000000
```
**评估**: 权衡内存节省 vs 碰撞率增加

### 场景3: 不同数据结构
```bash
# B+Tree 节点 (通常 4KB 对齐)
./test_coord_dir_hash -t 4096 -n 1000000

# 小对象 (可能密集排列)
./test_coord_dir_hash -t 64 -n 1000000
```
**验证**: 哈希函数对不同对齐模式的适应性

## 扩展测试

### 添加自定义哈希函数
编辑 `test_coord_dir_hash.cpp`，在 hash_functions 数组中添加：
```cpp
uint64_t hash_custom(uint64_t key) {
    // 你的哈希实现
    return key;
}

// 添加到 hash_functions 数组
HashFunction hash_functions[] = {
    // ... existing functions ...
    {"custom", hash_custom},
};
```

### 自定义测试脚本
创建你自己的测试脚本：
```bash
#!/bin/bash
# my_test.sh

for size in 10 50 100 200; do
    ./test_coord_dir_hash -s $size -e 8 -t 4096 -n 1000000
done
```

## 故障排查

### 编译错误
```bash
# 确保使用 C++17
g++ -std=c++17 -O3 test_coord_dir_hash.cpp -o test_coord_dir_hash
```

### 内存不足
```bash
# 减少测试地址数量
./test_coord_dir_hash -n 100000  # 而不是 1000000
```

### 运行时间过长
```bash
# 减少地址数量或增加表大小
./test_coord_dir_hash -s 200 -n 500000
```

## 性能优化

程序已经过优化：
- `-O3` 编译优化
- 最小化内存分配
- 高效的哈希实现
- 进度指示器 (verbose 模式)

典型性能：
- 1M addresses: ~100-500ms
- 10M addresses: ~1-5s

## 贡献和反馈

如果你有新的测试场景或哈希函数想要添加，可以：
1. 修改 `test_coord_dir_hash.cpp`
2. 更新 `run_coord_dir_tests.sh` 添加新测试
3. 运行并对比结果

## 参考资料

- [MurmurHash3](https://github.com/aappleby/smhasher)
- [Hash Table Load Factor](https://en.wikipedia.org/wiki/Hash_table#Key_statistics)
- [Birthday Problem](https://en.wikipedia.org/wiki/Birthday_problem)
