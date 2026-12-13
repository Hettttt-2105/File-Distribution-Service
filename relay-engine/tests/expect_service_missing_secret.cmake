if(NOT DEFINED ENGINE_EXE)
    message(FATAL_ERROR "ENGINE_EXE was not provided")
endif()

file(WRITE "${CMAKE_CURRENT_BINARY_DIR}/empty-secret-input.bin" "")

execute_process(
    COMMAND "${ENGINE_EXE}" --service --port 0 --storage-root "${CMAKE_CURRENT_BINARY_DIR}/missing-secret-root"
    INPUT_FILE "${CMAKE_CURRENT_BINARY_DIR}/empty-secret-input.bin"
    RESULT_VARIABLE engine_result
    OUTPUT_VARIABLE engine_stdout
    ERROR_VARIABLE engine_stderr
    TIMEOUT 3
)

if(NOT engine_result EQUAL 2)
    message(FATAL_ERROR "Expected exit code 2 without a startup secret, got '${engine_result}'")
endif()

if(NOT "${engine_stderr}" MATCHES "missing startup secret")
    message(FATAL_ERROR "Expected missing-secret diagnostic; stderr was: ${engine_stderr}")
endif()
