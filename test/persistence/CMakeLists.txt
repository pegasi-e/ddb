add_library_unity(test_persistence OBJECT test_file_matches_wal.cpp
# //begin Anybase changes
                  test_anybase_storage.cpp test_locking.cpp test_persistence.cpp test_sequence_crash.cpp)
# //end Anybase changes
set(UNITTEST_OBJECT_FILES
    ${UNITTEST_OBJECT_FILES} $<TARGET_OBJECTS:test_persistence>
    PARENT_SCOPE)
