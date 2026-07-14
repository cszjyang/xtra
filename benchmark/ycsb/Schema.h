//
// Created by Yi Lu on 7/15/18.
//

#pragma once

#include "common/ClassOf.h"
#include "common/FixedString.h"
#include "common/Serialization.h"
#include "core/SchemaDef.h"

namespace star {
namespace ycsb {
static constexpr auto __BASE_COUNTER__ = __COUNTER__ + 1;

// YCSB value size configuration
// If YCSB_VALUE_SIZE is defined (via -DYCSB_VALUE_SIZE=N): use 1 field of size N
// If not defined: use 10 fields of 100 bytes each (backward compatible, ~1000 bytes total)
#ifdef YCSB_VALUE_SIZE
static constexpr auto YCSB_FIELD_SIZE = YCSB_VALUE_SIZE;
static constexpr bool YCSB_SINGLE_FIELD = true;
#else
static constexpr auto YCSB_FIELD_SIZE = 100;
static constexpr bool YCSB_SINGLE_FIELD = false;
#endif

}  // namespace ycsb
}  // namespace star

#undef NAMESPACE_FIELDS
#define NAMESPACE_FIELDS(x) x(star) x(ycsb)

#define YCSB_KEY_FIELDS(x, y) x(int32_t, Y_KEY)

// Conditional value field definition based on YCSB_SINGLE_FIELD
#ifdef YCSB_VALUE_SIZE
   // Single field mode: 1 field of YCSB_VALUE_SIZE bytes
#define YCSB_VALUE_FIELDS(x, y) x(FixedString<YCSB_FIELD_SIZE>, Y_F01)
#else
   // Legacy mode: 10 fields of 100 bytes each
#define YCSB_VALUE_FIELDS(x, y)                                                             \
  x(FixedString<YCSB_FIELD_SIZE>, Y_F01) y(FixedString<YCSB_FIELD_SIZE>, Y_F02)             \
      y(FixedString<YCSB_FIELD_SIZE>, Y_F03) y(FixedString<YCSB_FIELD_SIZE>, Y_F04)         \
          y(FixedString<YCSB_FIELD_SIZE>, Y_F05) y(FixedString<YCSB_FIELD_SIZE>, Y_F06)     \
              y(FixedString<YCSB_FIELD_SIZE>, Y_F07) y(FixedString<YCSB_FIELD_SIZE>, Y_F08) \
                  y(FixedString<YCSB_FIELD_SIZE>, Y_F09) y(FixedString<YCSB_FIELD_SIZE>, Y_F10)
#endif
#define YCSB_GET_PLAIN_KEY_FUNC    \
  uint64_t get_plain_key() const { \
    return Y_KEY;                  \
  }

DO_STRUCT(ycsb, YCSB_KEY_FIELDS, YCSB_VALUE_FIELDS, NAMESPACE_FIELDS, YCSB_GET_PLAIN_KEY_FUNC)

namespace star {
namespace ycsb {

// Helper function to fill YCSB value - handles both single and multi-field modes
template <typename RandomType>
inline void fillYcsbValue(::star::ycsb::ycsb::value &val, RandomType &random) {
#ifdef YCSB_VALUE_SIZE
  // Single field mode
  val.Y_F01.assign(random.a_string(YCSB_FIELD_SIZE, YCSB_FIELD_SIZE));
#else
  // Legacy 10-field mode
  val.Y_F01.assign(random.a_string(YCSB_FIELD_SIZE, YCSB_FIELD_SIZE));
  val.Y_F02.assign(random.a_string(YCSB_FIELD_SIZE, YCSB_FIELD_SIZE));
  val.Y_F03.assign(random.a_string(YCSB_FIELD_SIZE, YCSB_FIELD_SIZE));
  val.Y_F04.assign(random.a_string(YCSB_FIELD_SIZE, YCSB_FIELD_SIZE));
  val.Y_F05.assign(random.a_string(YCSB_FIELD_SIZE, YCSB_FIELD_SIZE));
  val.Y_F06.assign(random.a_string(YCSB_FIELD_SIZE, YCSB_FIELD_SIZE));
  val.Y_F07.assign(random.a_string(YCSB_FIELD_SIZE, YCSB_FIELD_SIZE));
  val.Y_F08.assign(random.a_string(YCSB_FIELD_SIZE, YCSB_FIELD_SIZE));
  val.Y_F09.assign(random.a_string(YCSB_FIELD_SIZE, YCSB_FIELD_SIZE));
  val.Y_F10.assign(random.a_string(YCSB_FIELD_SIZE, YCSB_FIELD_SIZE));
#endif
}

}  // namespace ycsb

template <>
class Serializer<ycsb::ycsb::value> {
 public:
  std::string operator()(const ycsb::ycsb::value &v) {
#ifdef YCSB_VALUE_SIZE
    // Single field mode
    return Serializer<decltype(v.Y_F01)>()(v.Y_F01);
#else
    // Legacy 10-field mode
    return Serializer<decltype(v.Y_F01)>()(v.Y_F01) + Serializer<decltype(v.Y_F02)>()(v.Y_F02) +
           Serializer<decltype(v.Y_F03)>()(v.Y_F03) + Serializer<decltype(v.Y_F04)>()(v.Y_F04) +
           Serializer<decltype(v.Y_F05)>()(v.Y_F05) + Serializer<decltype(v.Y_F06)>()(v.Y_F06) +
           Serializer<decltype(v.Y_F07)>()(v.Y_F07) + Serializer<decltype(v.Y_F08)>()(v.Y_F08) +
           Serializer<decltype(v.Y_F09)>()(v.Y_F09) + Serializer<decltype(v.Y_F10)>()(v.Y_F10);
#endif
  }
};

template <>
class Deserializer<ycsb::ycsb::value> {
 public:
  std::size_t operator()(StringPiece str, ycsb::ycsb::value &result) const {
#ifdef YCSB_VALUE_SIZE
    // Single field mode
    return Deserializer<decltype(result.Y_F01)>()(str, result.Y_F01);
#else
    // Legacy 10-field mode
    std::size_t sz = Deserializer<decltype(result.Y_F01)>()(str, result.Y_F01);
    str.remove_prefix(sz);
    Deserializer<decltype(result.Y_F02)>()(str, result.Y_F02);
    str.remove_prefix(sz);
    Deserializer<decltype(result.Y_F03)>()(str, result.Y_F03);
    str.remove_prefix(sz);
    Deserializer<decltype(result.Y_F04)>()(str, result.Y_F04);
    str.remove_prefix(sz);
    Deserializer<decltype(result.Y_F05)>()(str, result.Y_F05);
    str.remove_prefix(sz);
    Deserializer<decltype(result.Y_F06)>()(str, result.Y_F06);
    str.remove_prefix(sz);
    Deserializer<decltype(result.Y_F07)>()(str, result.Y_F07);
    str.remove_prefix(sz);
    Deserializer<decltype(result.Y_F08)>()(str, result.Y_F08);
    str.remove_prefix(sz);
    Deserializer<decltype(result.Y_F09)>()(str, result.Y_F09);
    str.remove_prefix(sz);
    Deserializer<decltype(result.Y_F10)>()(str, result.Y_F10);
    str.remove_prefix(sz);
    return sz * 10;
#endif
  }
};

template <>
class ClassOf<ycsb::ycsb::value> {
 public:
  static constexpr std::size_t size() {
#ifdef YCSB_VALUE_SIZE
    // Single field mode
    return ClassOf<decltype(ycsb::ycsb::value::Y_F01)>::size();
#else
    // Legacy 10-field mode
    return ClassOf<decltype(ycsb::ycsb::value::Y_F01)>::size() * 10;
#endif
  }
};

}  // namespace star