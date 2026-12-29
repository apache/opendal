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

namespace OpenDAL.Tests;

public sealed class BehaviorSetupTest
{
    [Theory]
    [InlineData("")]
    [InlineData("Read,")]
    [InlineData("Read,,Write")]
    [InlineData("Read,Read")]
    [InlineData("Read,behavior::Read")]
    [InlineData("behavior::Read,Read")]
    [InlineData("behavior::")]
    [InlineData("behavior::behavior::Read")]
    [InlineData("__opendal_test_unset__")]
    [InlineData("Read, Write")]
    [InlineData("read")]
    [InlineData("Read*")]
    [InlineData("Unknown")]
    [InlineData("Ambiguous")]
    public void RejectsInvalidSelections(string value)
    {
        var error = Assert.Throws<ArgumentException>(() =>
            BehaviorSetup.Parse(value, ["Read", "Write", "Ambiguous", "Ambiguous"]));
        Assert.Contains("OPENDAL_TEST_SKIP", error.Message);
    }

    [Fact]
    public void SelectsExactMethodsForOneSetup()
    {
        string[] methods = ["Read", "ReadAsync", "Write"];
        Assert.True(BehaviorSetup.Parse("behavior::Read,Write", methods).SetEquals(["Read", "Write"]));
        Assert.Empty(BehaviorSetup.Parse(null, methods));
    }
}
