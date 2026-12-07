# Окреме збирання клієнта (Учасник 2) — для роботи у власній гілці без кореневого CMakeLists.
#   cmake -S src/client -B build-client
#   cmake --build build-client --config Release
# Після злиття гілок у кореневому CMakeLists.txt достатньо двох рядків:
#   add_executable(client src/client/main.cpp)
#   target_link_libraries(client PRIVATE ws2_32)
cmake_minimum_required(VERSION 3.15)
project(EventHubClient CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
if(MSVC)
  add_compile_options(/utf-8)
endif()

find_package(Threads REQUIRED)
add_executable(client main.cpp)
target_include_directories(client PRIVATE ../common)
target_link_libraries(client PRIVATE Threads::Threads)
if(WIN32)
  target_link_libraries(client PRIVATE ws2_32)
endif()
