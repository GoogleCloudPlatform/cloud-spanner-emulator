//
// Copyright 2020 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//

#ifndef THIRD_PARTY_CLOUD_SPANNER_EMULATOR_TESTS_COMMON_FILE_BASED_TEST_UTIL_H_
#define THIRD_PARTY_CLOUD_SPANNER_EMULATOR_TESTS_COMMON_FILE_BASED_TEST_UTIL_H_

#include <string>

namespace google {
namespace spanner {
namespace emulator {
namespace test {

// Returns the test file/directory path for the given source-root relative to
// the test file/directory.
// `path` must not have "/" at the beginning.
std::string GetTestFileDir(const std::string& path);

// Returns the runfiles directory for the given source-root relative directory.
std::string GetRunfilesDir(const std::string& dir);

}  // namespace test
}  // namespace emulator
}  // namespace spanner
}  // namespace google

#endif  // THIRD_PARTY_CLOUD_SPANNER_EMULATOR_TESTS_COMMON_FILE_BASED_TEST_UTIL_H_
