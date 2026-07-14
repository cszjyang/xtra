//
// Created by Yi Lu on 9/12/18.
//

#pragma once

#include "benchmark/tatp/Schema.h"

namespace star {

namespace tatp {
struct Storage {
  subscriber::key subscriber_key;
  subscriber::value subscriber_value;

  sec_subscriber::key sec_subscriber_key;
  sec_subscriber::value sec_subscriber_value;

  access_info::key access_info_key;
  access_info::value access_info_value;

  special_facility::key special_facility_key;
  special_facility::value special_facility_value;

  call_forwarding::key call_forwarding_key;
  call_forwarding::value call_forwarding_value;

  void cleanup() {
    // do nothing
  }
};

}  // namespace tatp
}  // namespace star
