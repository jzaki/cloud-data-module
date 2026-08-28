cmake_minimum_required(VERSION 3.14)
project(CloudDataModulePlugin LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(DEFINED ENV{LOGOS_MODULE_BUILDER_ROOT})
    include($ENV{LOGOS_MODULE_BUILDER_ROOT}/cmake/LogosModule.cmake)
else()
    message(FATAL_ERROR "LogosModule.cmake not found. Set LOGOS_MODULE_BUILDER_ROOT.")
endif()

# cloud_data_core: the framework-agnostic CRDT/sync/durability engine, built
# as an ordinary internal CMake static library (see lib/CMakeLists.txt) —
# not the Logos external_libraries/vendor_path mechanism, since this is
# first-party source compiled in the same tree, not a foreign prebuilt lib.
add_subdirectory(lib)

# Universal module — generated_code/ is picked up automatically by LogosModule.cmake
logos_module(
    NAME cloud_data_module
    SOURCES
        src/cloud_data_module_plugin.h
        src/cloud_data_module_plugin.cpp
        src/delivery_module_transport.h
        src/delivery_module_transport.cpp
        src/storage_module_blob_store.h
        src/storage_module_blob_store.cpp
        src/base64.h
        src/base64.cpp
    LINK_LIBRARIES
        cloud_data_core
)

# Inject the module version from metadata.json so moduleVersion() reports it
# without parsing JSON at runtime.
file(READ "${CMAKE_CURRENT_SOURCE_DIR}/metadata.json" _cloud_data_module_metadata_json)
string(JSON CLOUD_DATA_MODULE_VERSION GET "${_cloud_data_module_metadata_json}" version)
target_compile_definitions(cloud_data_module_module_plugin
    PRIVATE CLOUD_DATA_MODULE_VERSION="${CLOUD_DATA_MODULE_VERSION}")
