# 收集目录下的源文件
file(GLOB_RECURSE UBS_ATOMIC_SRCS ${CMAKE_CURRENT_SOURCE_DIR}/*.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/ub_comm_queue/*.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/ub_lock/*.cpp)

# 创建共享库
add_library(ubs_atomic SHARED
    ${UBS_ATOMIC_SRCS}
)

# 设置 libubs-atomic.so 的输出目录，并启用标准版本化命名/SONAME（版本号取自项目版本）：
#   实体库 libubs-atomic.so.${PROJECT_VERSION} + 软链接 libubs-atomic.so.${PROJECT_VERSION_MAJOR} + libubs-atomic.so
set_target_properties(ubs_atomic PROPERTIES
    OUTPUT_NAME ubs-atomic
    VERSION ${PROJECT_VERSION}
    SOVERSION ${PROJECT_VERSION_MAJOR}
    LIBRARY_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}/lib"
    POSITION_INDEPENDENT_CODE ON  # 确保生成的共享库支持 PIE
)

# 为 libubs-atomic.so 设置 include 目录
target_include_directories(ubs_atomic PUBLIC
    ${PROJECT_SOURCE_DIR}/include
    ${PROJECT_SOURCE_DIR}/src/common
)

set(BOUNDSCHECK_LIB /usr/lib64/libboundscheck.so)

# 链接库到可执行文件
target_link_libraries(ubs_atomic PRIVATE
    ${BOUNDSCHECK_LIB}
    ub_comm_queue
    ub_lock
)

# 链接库到可执行文件
# 添加子目录
add_subdirectory(ub_comm_queue)
add_subdirectory(ub_lock)
