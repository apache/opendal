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

using OpenDAL.Options;

namespace OpenDAL.Tests;

public sealed class OptionStringTest
{
    [Fact]
    public async Task WriteAndDelete_WithoutIfMatch_MutateObject()
    {
        using var op = new Operator("memory");
        op.Write("file", [1]);

        byte[] contents = [2];
        op.Write("file", contents, new WriteOptions());
        Assert.Equal(contents, op.Read("file"));

        await op.DeleteAsync("file", new DeleteOptions(), TestContext.Current.CancellationToken);
        Assert.False(op.Exists("file"));
    }

    [Theory]
    [InlineData("")]
    [InlineData("\"etag\"")]
    public void Write_WithIfMatch_DoesNotOverwrite(string ifMatch)
    {
        using var op = new Operator("memory");
        byte[] contents = [1];
        op.Write("file", contents);

        var options = new WriteOptions { IfMatch = ifMatch };
        var error = Assert.Throws<OpenDALException>(() => op.Write("file", [2], options));

        Assert.Equal(ErrorCode.Unsupported, error.Code);
        Assert.Equal(contents, op.Read("file"));
    }

    [Theory]
    [InlineData("")]
    [InlineData("\"etag\"")]
    public async Task Delete_WithIfMatch_DoesNotRemoveObject(string ifMatch)
    {
        using var op = new Operator("memory");
        byte[] contents = [1];
        op.Write("file", contents);

        var options = new DeleteOptions { IfMatch = ifMatch };
        var error = await Assert.ThrowsAsync<OpenDALException>(
            () => op.DeleteAsync("file", options, TestContext.Current.CancellationToken));

        Assert.Equal(ErrorCode.Unsupported, error.Code);
        Assert.Equal(contents, op.Read("file"));
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("text/plain")]
    public void Write_ContentType_RoundTripsOptionString(string? contentType)
    {
        using var op = new Operator("memory");
        op.Write("file", [1], new WriteOptions { ContentType = contentType });

        Assert.Equal(contentType, op.Stat("file").ContentType);
    }

    [Fact]
    public async Task Paths_WithEmbeddedNul_DoNotChangeOtherObjects()
    {
        var root = Directory.CreateTempSubdirectory("opendal-nul-");
        try
        {
            using var op = new Operator("fs", new Dictionary<string, string> { ["root"] = root.FullName });
            const string path = "data/日本語.txt";
            const string invalidPath = path + "\0-draft";
            const string sourcePath = "data/source";
            byte[] contents = [1];
            byte[] sourceContents = [2];
            op.Write(path, contents);
            op.Write(sourcePath, sourceContents);

            Assert.Throws<ArgumentException>(() => op.Write(invalidPath, sourceContents));
            Assert.Throws<ArgumentException>(() => op.Delete(invalidPath));
            await Assert.ThrowsAsync<ArgumentException>(
                () => op.DeleteAsync(invalidPath, cancellationToken: TestContext.Current.CancellationToken));
            Assert.Throws<ArgumentException>(
                () => op.Delete("data/\0scratch/", new DeleteOptions { Recursive = true }));
            Assert.Throws<ArgumentException>(() => op.DeleteMany([sourcePath, invalidPath]));
            Assert.Throws<ArgumentException>(() => op.Copy(sourcePath, invalidPath));

            Assert.Equal(contents, op.Read(path));
            Assert.Equal(sourceContents, op.Read(sourcePath));
        }
        finally
        {
            root.Delete(recursive: true);
        }
    }

    [Theory]
    [InlineData("memory\0other", "/tenant")]
    [InlineData("memory", "/tenant\0-other")]
    public void Constructor_WithEmbeddedNul_RejectsNativeStrings(string scheme, string root)
    {
        var options = new Dictionary<string, string> { ["root"] = root };

        Assert.Throws<ArgumentException>(() =>
        {
            using var op = new Operator(scheme, options);
        });
    }

    [Fact]
    public void Write_WithEmbeddedNulInContentType_DoesNotOverwrite()
    {
        using var op = new Operator("memory");
        byte[] contents = [1];
        op.Write("file", contents);

        var options = new WriteOptions { ContentType = "text/plain\0other" };

        Assert.Throws<ArgumentException>(() => op.Write("file", [2], options));
        Assert.Equal(contents, op.Read("file"));
    }
}
