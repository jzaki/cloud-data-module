cmake_minimum_required(VERSION 3.14)
project(CloudDataModuleTests LANGUAGES CXX)

include(LogosTest)

find_package(SQLite3 REQUIRED)

# logos_test() builds one flat test executable from MODULE_SOURCES +
# TEST_SOURCES — it does not consume the cloud_data_core CMake library
# target the production build links (see ../CMakeLists.txt), so lib/src's
# sources are listed directly here, same as the module's own plugin source.
logos_test(
    NAME cloud_data_module_tests
    MODULE_SOURCES
        ../src/cloud_data_module_plugin.cpp
        ../src/delivery_module_transport.cpp
        ../src/storage_module_blob_store.cpp
        ../lib/src/hlc.cpp
        ../lib/src/crdt.cpp
        ../lib/src/store.cpp
        ../lib/src/sync_engine.cpp
        ../lib/src/engine.cpp
    TEST_SOURCES
        main.cpp
        ../lib/tests/test_hlc.cpp
        ../lib/tests/test_crdt.cpp
        ../lib/tests/test_sync_engine.cpp
        ../lib/tests/test_store.cpp
        ../lib/tests/test_engine.cpp
        test_cloud_data_module.cpp
        test_delivery_module_transport.cpp
        test_storage_module_blob_store.cpp
    GENERATED_DIR
        ../generated_code
    EXTRA_INCLUDES
        ../lib/include
    EXTRA_LINK_LIBS
        SQLite::SQLite3
)
