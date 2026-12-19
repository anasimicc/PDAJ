cmake_minimum_required(VERSION 3.20)
project(cpp_message_server LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

find_package(Threads REQUIRED)

add_executable(cpp-server src/main.cpp)
target_compile_definitions(cpp-server PRIVATE ASIO_STANDALONE)
target_compile_options(cpp-server PRIVATE -O3 -DNDEBUG -Wall -Wextra -Wpedantic)
target_link_libraries(cpp-server PRIVATE Threads::Threads)
