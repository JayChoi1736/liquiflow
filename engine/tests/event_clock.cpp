// Event time never goes down: not when the wall clock is set back, and it
// follows a wall clock that has gone ahead.
#include "event_sink.h"

#include <cassert>
#include <cstdio>

int main() {
  constexpr int64_t kSecond = 1'000'000'000, kHour = 3600 * kSecond;
  int64_t wall = 1'798'074'000 * kSecond;
  auto read = [&] { return wall; };

  liquiflow::EventClock clock(read);
  int64_t first = clock.now_ns();
  assert(first >= wall && first < wall + kSecond);

  const int64_t start = wall;
  wall = start - kHour;
  int64_t back = clock.now_ns();
  assert(back >= first && back < first + kSecond);

  wall = start + kHour;  // for example after sleep
  int64_t ahead = clock.now_ns();
  assert(ahead >= wall && ahead < wall + kSecond);
  wall = start;
  assert(clock.now_ns() >= ahead);

  // --time-base raises the start and does not lower it.
  liquiflow::EventClock based(read, start + 2 * kHour);
  assert(based.now_ns() >= start + 2 * kHour);
  liquiflow::EventClock unchanged(read, start - 2 * kHour);
  assert(unchanged.now_ns() >= start && unchanged.now_ns() < start + kSecond);
  std::puts("event-clock: ok");
}
