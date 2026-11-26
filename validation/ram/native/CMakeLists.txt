cmake_minimum_required(VERSION 3.20)
project(ram_native_witness LANGUAGES CXX)

add_executable(ram_native_witness witness.cpp)
target_compile_features(ram_native_witness PRIVATE cxx_std_17)
target_compile_options(ram_native_witness PRIVATE /EHsc /utf-8 /W4)
target_include_directories(ram_native_witness PRIVATE "${EVENTLAB_HEADERS}")
target_link_libraries(ram_native_witness PRIVATE
    "${EVENTLAB_LIBS}/hbf_eventlab_data.lib" "${EVENTLAB_LIBS}/hbf_eventlab.lib")
if(R0_CONCRETE_BASELINE)
    target_compile_definitions(ram_native_witness PRIVATE R0_CONCRETE_BASELINE)
endif()
