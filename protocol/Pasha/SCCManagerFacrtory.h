//
// Created by Yi Lu on 9/7/18.
//

#pragma once

#include <string>

#include "protocol/Pasha/SCCManager.h"
#include "protocol/Pasha/SCCNoOP.h"
#include "protocol/Pasha/SCCNonTemporal.h"
#include "protocol/Pasha/SCCWriteThrough.h"
#include "protocol/TwoPLPasha/TwoPLPashaSCCNonTemporal.h"
#include "protocol/TwoPLPasha/TwoPLPashaSCCWriteThrough.h"
#include "protocol/TwoPLPasha/TwoPLPashaSCCWriteThroughNoSharedRead.h"
// #include "protocol/XTRA/XTRASCCNonTemporal.h"
// #include "protocol/XTRA/XTRASCCWriteThrough.h"
// #include "protocol/XTRA/XTRASCCWriteThroughNoSharedRead.h"

namespace star {

class SCCManagerFactory {
 public:
  static SCCManager *create_scc_manager(const std::string &protocol,
                                        const std::string &scc_mechanism) {
    SCCManager *scc_manager = nullptr;

    if (protocol == "TwoPLPasha") {
      if (scc_mechanism == "NonTemporal") {
        scc_manager = new TwoPLPashaSCCNonTemporal();
      } else if (scc_mechanism == "NoOP") {
        scc_manager = new SCCNoOP();
      } else if (scc_mechanism == "WriteThrough") {
        scc_manager = new TwoPLPashaSCCWriteThrough();
      } else if (scc_mechanism == "WriteThroughNoSharedRead") {
        scc_manager = new TwoPLPashaSCCWriteThroughNoSharedRead();
      } else {
        CHECK(0);
      }
    } else if (protocol == "SundialPasha") {
      if (scc_mechanism == "NonTemporal") {
        scc_manager = new SCCNonTemporal();
      } else if (scc_mechanism == "NoOP") {
        scc_manager = new SCCNoOP();
      } else if (scc_mechanism == "WriteThrough") {
        scc_manager = new SCCWriteThrough();
      } else {
        CHECK(0);
      }
    } else if (protocol == "XTRA") {
      scc_manager = new SCCNoOP();
      // if (scc_mechanism == "NonTemporal") {
      //   scc_manager = new XTRASCCNonTemporal();
      // } else if (scc_mechanism == "NoOP") {
      //   scc_manager = new SCCNoOP();
      // } else if (scc_mechanism == "WriteThrough") {
      //   scc_manager = new XTRASCCWriteThrough();
      // } else if (scc_mechanism == "WriteThroughNoSharedRead") {
      //   scc_manager = new XTRASCCWriteThroughNoSharedRead();
      // } else {
      //   CHECK(0);
      // }
    }

    return scc_manager;
  }
};

}  // namespace star
