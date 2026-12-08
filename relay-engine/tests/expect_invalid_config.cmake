if(NOT DEFINED ENGINE_EXE)
    message(FATAL_ERROR "ENGINE_EXE was not provided")
endif()

execute_process(
    COMMAND "${ENGINE_EXE}" --worker-threads 0
    RESULT_VARIABLE engine_result
    OUTPUT_VARIABLE engine_stdout
    ERROR_VARIABLE engine_stderr
)

if(NOT engine_result EQUAL 2)
    message(FATAL_ERROR "Expected exit code 2 for invalid configuration, got '${engine_result}'")
endif()

if(NOT "${engine_stderr}" MATCHES "Invalid configuration" OR
   NOT "${engine_stderr}" MATCHES "worker-threads must be between 1 and")
    message(FATAL_ERROR "Expected invalid-configuration diagnostic; stderr was: ${engine_stderr}")
endif()
