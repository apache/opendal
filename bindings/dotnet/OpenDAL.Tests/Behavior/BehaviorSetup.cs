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


using Xunit.Sdk;
using Xunit.v3;

[assembly: TestPipelineStartup(typeof(OpenDAL.Tests.BehaviorSetup))]

namespace OpenDAL.Tests;

public sealed class BehaviorSetup : ITestPipelineStartup
{
    internal const string Unset = "__OPENDAL_TEST_UNSET__";
    internal static IReadOnlySet<string> Skipped { get; private set; } = new HashSet<string>();

    internal static string? Value(string key)
    {
        var value = Environment.GetEnvironmentVariable(key);
        return value == Unset ? null : value;
    }

    public ValueTask StartAsync(IMessageSink diagnosticMessageSink)
    {
        // Validate against every method, independent of runner filters and theory rows.
        var methods = typeof(BehaviorTestBase).Assembly.GetTypes()
            .Where(type => !type.IsAbstract && type.IsSubclassOf(typeof(BehaviorTestBase)))
            .SelectMany(type => type.GetMethods())
            .Where(method => method.IsDefined(typeof(FactAttribute), inherit: true))
            .Select(method => method.Name);
        Skipped = Parse(Value("OPENDAL_TEST_SKIP"), methods);
        return ValueTask.CompletedTask;
    }

    public ValueTask StopAsync() => ValueTask.CompletedTask;

    internal static IReadOnlySet<string> Parse(string? value, IEnumerable<string> methods)
    {
        var selected = new HashSet<string>(StringComparer.Ordinal);
        if (value is null)
        {
            return selected;
        }

        var catalog = methods.ToLookup(name => name, StringComparer.Ordinal);
        const string prefix = "behavior::";
        foreach (var entry in value.Split(','))
        {
            var name = entry.StartsWith(prefix, StringComparison.Ordinal) ? entry[prefix.Length..] : entry;
            if (catalog[name].Count() != 1 || !selected.Add(name))
            {
                throw new ArgumentException($"Unknown, ambiguous or duplicate OPENDAL_TEST_SKIP entry '{entry}'");
            }
        }
        return selected;
    }
}
