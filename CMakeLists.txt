cmake_minimum_required(VERSION 3.15)
project(EventHub CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
  set(CMAKE_BUILD_TYPE Release)
endif()

# Broker (Учасник 1)
add_executable(broker src/broker/main.cpp src/broker/pipe_archive_link.cpp)
target_include_directories(broker PRIVATE src/common src/broker)
target_link_libraries(broker PRIVATE ws2_32)

# Далі команда додає свої цілі:
# add_executable(client  src/client/main.cpp)   # Учасник 2
add_executable(archive src/archive/main.cpp src/archive/archive.cpp)
# add_executable(loadtest src/loadtest/main.cpp) # Учасник 4
