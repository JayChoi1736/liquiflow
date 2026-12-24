#pragma once

#include "event_sink.h"
#include "id_file.h"

#include <cstdint>

namespace liquiflow {

// What the engine takes from the machine. Tests replace the clock, the steps
// of an ID file update and the size of an ID range.
struct System {
  EventClock::WallFn wall_ns = system_wall_ns;
  IdFileSystem* id_files = nullptr;  // never null in run_app
  int64_t id_step = 1'000'000;
};

// The liquiflow-engine program. Returns its exit status.
int run_app(int argc, char** argv, const System& system);

}  // namespace liquiflow
