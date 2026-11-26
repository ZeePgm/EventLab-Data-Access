cmake_minimum_required(VERSION 3.20)
project(hbf_r6_host_profile LANGUAGES CXX)
add_executable(hbf_r6_host_profile profile.cpp)
if(PREP_OVERLAY)
    target_sources(hbf_r6_host_profile PRIVATE "${HEADER_SOURCE}/src/data/byte_store.cpp"
        "${HEADER_SOURCE}/src/data/ram_store.cpp" "${HEADER_SOURCE}/src/data/ssd_store.cpp"
        "${HEADER_SOURCE}/src/data/direct_file.cpp")
endif()
target_compile_features(hbf_r6_host_profile PRIVATE cxx_std_17)
target_include_directories(hbf_r6_host_profile PRIVATE "${HEADER_SOURCE}/include")
target_link_libraries(hbf_r6_host_profile PRIVATE "${LIB_DIR}/hbf_eventlab_data.lib"
    "${LIB_DIR}/hbf_eventlab.lib" psapi)
