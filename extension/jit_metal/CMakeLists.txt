cmake_minimum_required(VERSION 2.8.12...3.29)

project(JitMetalExtension)

if(APPLE)
  enable_language(OBJCXX)
  # metal_backend.mm is C++ compiled into DuckDB, so it takes DuckDB's C++
  # flags: their definitions, such as STANDARD_VECTOR_SIZE, set the sizes and
  # layouts of the types it shares with the rest of DuckDB
  set(CMAKE_OBJCXX_FLAGS "${CMAKE_CXX_FLAGS}")
  foreach(config DEBUG RELEASE RELWITHDEBINFO MINSIZEREL)
    set(CMAKE_OBJCXX_FLAGS_${config} "${CMAKE_CXX_FLAGS_${config}}")
  endforeach()

  include_directories(include)

  set(JIT_METAL_EXTENSION_FILES jit_metal_extension.cpp metal_backend.mm)

  build_static_extension(jit_metal ${JIT_METAL_EXTENSION_FILES})
  target_link_libraries(jit_metal_extension "-framework Metal"
                        "-framework Foundation")
  set_property(
    TARGET jit_metal_extension
    APPEND
    PROPERTY INTERFACE_LINK_LIBRARIES "-framework Metal"
             "-framework Foundation")

  install(
    TARGETS jit_metal_extension
    EXPORT "${DUCKDB_EXPORT_SET}"
    LIBRARY DESTINATION "${INSTALL_LIB_DIR}"
    ARCHIVE DESTINATION "${INSTALL_LIB_DIR}")
endif()
