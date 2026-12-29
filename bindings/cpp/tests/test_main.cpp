/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

#include "framework/test_framework.hpp"
#include <iostream>
#include <sstream>

namespace {

// Inspect the entire registry before GoogleTest applies filters or sharding.
bool configure_skips(opendal::test::TestConfig& config, bool ignored) {
    const char* value = config.setup_value("OPENDAL_TEST_SKIP");
    if (!value && !ignored) return true;

    auto* tests = testing::UnitTest::GetInstance();
    std::unordered_map<std::string, std::vector<const testing::TestInfo*>> cases;
    std::vector<const testing::TestInfo*> all;
    for (int i = 0; i < tests->total_test_suite_count(); ++i) {
        const auto* suite = tests->GetTestSuite(i);
        for (int j = 0; j < suite->total_test_count(); ++j) {
            const auto* test = suite->GetTestInfo(j);
            all.push_back(test);
            if (std::string_view(suite->name()).find("BehaviorTest") != std::string_view::npos) {
                cases[test->name()].push_back(test);
            }
        }
    }

    // Terminate the last field so getline also reports empty and trailing entries.
    std::istringstream input(value ? std::string(value) + ',' : "");
    std::string entry;
    while (std::getline(input, entry, ',')) {
        entry.erase(0, entry.find_first_not_of(" \t\r\n"));
        entry.erase(entry.find_last_not_of(" \t\r\n") + 1);
        constexpr std::string_view prefix = "behavior::";
        if (entry.find(prefix) == 0) entry.erase(0, prefix.size());
        const auto& matches = cases[entry];
        if (matches.size() != 1 || !config.setup_skips.insert(matches.front()).second) {
            std::cerr << "OPENDAL_TEST_SKIP: "
                      << (matches.empty() ? "unknown" : matches.size() > 1 ? "ambiguous" : "duplicate")
                      << " case '" << entry << "'\n";
            return false;
        }
    }

    if (ignored) {
        // Extend the negative filter so GoogleTest still owns pattern matching.
        std::string filter = GTEST_FLAG_GET(filter);
        char separator = filter.find('-') == std::string::npos ? '-' : ':';
        for (const auto* test : all) {
            if (!config.setup_skips.count(test)) {
                filter += separator;
                filter += std::string(test->test_suite_name()) + "." + test->name();
                separator = ':';
            }
        }
        GTEST_FLAG_SET(filter, filter);
        config.setup_skips.clear();
    }
    return true;
}

} // namespace

int main(int argc, char **argv) {
    // Initialize GoogleTest
    ::testing::InitGoogleTest(&argc, argv);
    
    // Initialize our test framework
    opendal::test::initialize_test_framework();
    
    // Print test configuration
    auto& config = opendal::test::TestConfig::instance();
    bool ignored = std::find(argv + 1, argv + argc, std::string_view("--ignored")) != argv + argc;
    if (!configure_skips(config, ignored)) return 2;
    std::cout << "=== OpenDAL C++ Test Suite ===" << std::endl;
    std::cout << "Service: " << config.service_name() << std::endl;
    std::cout << "Config options: " << config.config().size() << std::endl;
    std::cout << "Random root disabled: " << (config.disable_random_root() ? "yes" : "no") << std::endl;
    std::cout << "===============================" << std::endl;
    
    // Run all tests
    int result = RUN_ALL_TESTS();
    
    std::cout << "=== Test Summary ===" << std::endl;
    auto* unit_test = ::testing::UnitTest::GetInstance();
    std::cout << "Total tests: " << unit_test->total_test_count() << std::endl;
    std::cout << "Successful tests: " << unit_test->successful_test_count() << std::endl;
    std::cout << "Failed tests: " << unit_test->failed_test_count() << std::endl;
    std::cout << "Skipped tests: " << unit_test->skipped_test_count() << std::endl;
    std::cout << "===================" << std::endl;
    
    return result;
} 