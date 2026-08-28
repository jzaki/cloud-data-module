add_library(cloud_data_core STATIC
    src/hlc.cpp
    src/crdt.cpp
    src/store.cpp
    src/sync_engine.cpp
    src/engine.cpp
)

target_include_directories(cloud_data_core PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}/include
)

target_compile_features(cloud_data_core PUBLIC cxx_std_20)

find_package(SQLite3 REQUIRED)
find_package(nlohmann_json REQUIRED)

target_link_libraries(cloud_data_core PUBLIC
    SQLite::SQLite3
    nlohmann_json::nlohmann_json
)
