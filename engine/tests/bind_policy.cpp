// Pure policy checks: construct address values without opening any external port.
#include "output.h"

#include <arpa/inet.h>
#include <cassert>
#include <netinet/in.h>

int main() {
  sockaddr_in v4{};
  v4.sin_family = AF_INET;
  inet_pton(AF_INET, "127.9.8.7", &v4.sin_addr);
  assert(liquiflow::bind_address_permitted(reinterpret_cast<sockaddr*>(&v4), false));
  inet_pton(AF_INET, "0.0.0.0", &v4.sin_addr);
  assert(!liquiflow::bind_address_permitted(reinterpret_cast<sockaddr*>(&v4), false));
  assert(liquiflow::bind_address_permitted(reinterpret_cast<sockaddr*>(&v4), true));
  inet_pton(AF_INET, "192.0.2.1", &v4.sin_addr);
  assert(!liquiflow::bind_address_permitted(reinterpret_cast<sockaddr*>(&v4), false));
  assert(liquiflow::bind_address_permitted(reinterpret_cast<sockaddr*>(&v4), true));

  sockaddr_in6 v6{};
  v6.sin6_family = AF_INET6;
  inet_pton(AF_INET6, "::1", &v6.sin6_addr);
  assert(liquiflow::bind_address_permitted(reinterpret_cast<sockaddr*>(&v6), false));
  inet_pton(AF_INET6, "::", &v6.sin6_addr);
  assert(!liquiflow::bind_address_permitted(reinterpret_cast<sockaddr*>(&v6), false));
  assert(liquiflow::bind_address_permitted(reinterpret_cast<sockaddr*>(&v6), true));
  inet_pton(AF_INET6, "::ffff:127.0.0.1", &v6.sin6_addr);
  assert(!liquiflow::bind_address_permitted(reinterpret_cast<sockaddr*>(&v6), false));
  sockaddr unknown{};
  unknown.sa_family = AF_UNSPEC;
  assert(!liquiflow::bind_address_permitted(&unknown, false));
}
