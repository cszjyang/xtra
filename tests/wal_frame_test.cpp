#include <memory>

#include "common/WALLogger.h"

int main(int argc, char **argv) {
  using star::CXLWALLogger;
  google::InitGoogleLogging(argv[0]);
  auto log = std::make_unique<CXLWALLogger>();
  std::vector<CXLWALLogger::RedoRecord> records;
  const uint32_t key = 42;
  const std::string value(4097, 'x');
  const char *first = nullptr;

  // Exercise every tail alignment, including exact cache-line boundaries.
  for (size_t size = 1; size <= value.size(); ++size) {
    log->prepare_transaction();
    CHECK(!log->read_frame(records));
    log->begin_frame(size);
    log->append_redo(0, 0, 0, 1, &key, sizeof(key), value.data(), size);
    log->append_redo(2, 1, 0, 2, &key, sizeof(key), nullptr, 0);
    CHECK(!log->read_frame(records));
    log->publish_frame();
    CHECK(log->read_frame(records));
    CHECK_EQ(records.size(), 2u);
    CHECK_EQ(memcmp(records[0].value, value.data(), size), 0);
    if (!first) {
      first = records[0].key;
    }
    CHECK(first == records[0].key);
  }

  // Independently compute the original zero-seeded, header-first checksum.
  constexpr size_t header_size = 24;
  auto *body = const_cast<char *>(first) - sizeof(CXLWALLogger::RecordHeader) - header_size;
  const size_t bytes = records.back().value - body;
  uint32_t crc = 0;
  for (size_t i = 0; i < bytes; ++i) {
    crc = _mm_crc32_u8(crc, body[i]);
  }
  uint64_t stored;
  memcpy(&stored, body + bytes + header_size, sizeof(stored));
  CHECK_EQ(crc, stored);

  for (size_t i = 0; i < bytes + header_size + sizeof(stored); ++i) {
    for (unsigned bit = 1; bit <= 128; bit <<= 1) {
      body[i] ^= bit;
      CHECK(!log->read_frame(records));
      if (i < header_size) {
        // Matching header copies must still fail the checksum.
        body[bytes + i] ^= bit;
        CHECK(!log->read_frame(records));
        body[bytes + i] ^= bit;
      }
      body[i] ^= bit;
    }
  }
  CHECK(log->read_frame(records));
  return 0;
}
