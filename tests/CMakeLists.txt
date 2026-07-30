cmake_minimum_required(VERSION 3.14)
project(CloudDataModuleTests LANGUAGES CXX)

include(LogosTest)

find_package(SQLite3 REQUIRED)

logos_test(
    NAME cloud_data_module_tests
    MODULE_SOURCES
        ../src/cloud_data_module_plugin.cpp
        ../src/hlc.cpp
        ../src/crdt.cpp
        ../src/store.cpp
        ../src/sync_engine.cpp
    TEST_SOURCES
        main.cpp
        test_hlc.cpp
        test_crdt.cpp
        test_sync_engine.cpp
        test_store.cpp
        test_cloud_data_module.cpp
    GENERATED_DIR
        ../generated_code
    EXTRA_LINK_LIBS
        SQLite::SQLite3
)
