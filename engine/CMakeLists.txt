cmake_minimum_required(VERSION 3.16)
project(liquiflow_engine CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()

set(LIQUIBOOK_DIR ${CMAKE_CURRENT_SOURCE_DIR}/../third_party/liquibook)
if(NOT EXISTS ${LIQUIBOOK_DIR}/src/book/order_book.h)
  message(FATAL_ERROR
    "liquibook submodule missing. Run: git submodule update --init --recursive")
endif()

# liquibook's order book is header-only; no Boost needed for the core.
# The submodule tracks our fork (JayChoi1736/liquibook), which carries fixes
# not yet upstream.
add_library(liquibook INTERFACE)
target_include_directories(liquibook SYSTEM INTERFACE ${LIQUIBOOK_DIR}/src)

add_executable(liquiflow-engine
  src/main.cpp
  src/engine.cpp
  src/simulator.cpp
  src/output.cpp
)
target_include_directories(liquiflow-engine PRIVATE src)
target_link_libraries(liquiflow-engine PRIVATE liquibook)
target_compile_options(liquiflow-engine PRIVATE -Wall -Wextra)

enable_testing()
add_executable(bind-policy-test tests/bind_policy.cpp src/output.cpp)
target_include_directories(bind-policy-test PRIVATE src)
target_compile_options(bind-policy-test PRIVATE -Wall -Wextra -UNDEBUG)
add_test(NAME bind-policy COMMAND bind-policy-test)

add_executable(auth-policy-test tests/auth_policy.cpp src/output.cpp)
target_include_directories(auth-policy-test PRIVATE src)
target_compile_options(auth-policy-test PRIVATE -Wall -Wextra -UNDEBUG)
add_test(NAME auth-policy COMMAND auth-policy-test)

add_executable(same-price-book-test tests/same_price_book.cpp
  src/engine.cpp src/output.cpp)
target_include_directories(same-price-book-test PRIVATE src)
target_link_libraries(same-price-book-test PRIVATE liquibook)
target_compile_options(same-price-book-test PRIVATE -Wall -Wextra -UNDEBUG)
add_test(NAME same-price-book COMMAND same-price-book-test)

add_executable(market-ioc-partial-test tests/market_ioc_partial.cpp
  src/engine.cpp src/output.cpp)
target_include_directories(market-ioc-partial-test PRIVATE src)
target_link_libraries(market-ioc-partial-test PRIVATE liquibook)
target_compile_options(market-ioc-partial-test PRIVATE -Wall -Wextra -UNDEBUG)
add_test(NAME market-ioc-partial COMMAND market-ioc-partial-test)

add_executable(limit-buy-multi-level-test tests/limit_buy_multi_level.cpp
  src/engine.cpp src/output.cpp)
target_include_directories(limit-buy-multi-level-test PRIVATE src)
target_link_libraries(limit-buy-multi-level-test PRIVATE liquibook)
target_compile_options(limit-buy-multi-level-test PRIVATE -Wall -Wextra -UNDEBUG)
add_test(NAME limit-buy-multi-level COMMAND limit-buy-multi-level-test)
