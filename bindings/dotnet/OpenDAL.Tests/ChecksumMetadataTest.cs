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

using System.Runtime.InteropServices;
using OpenDAL.Interop.NativeObject;
using OpenDAL.Options;

namespace OpenDAL.Tests;

public sealed class ChecksumMetadataTest
{
    [Theory]
    [InlineData("crc32c", 4)]
    [InlineData("crc64nvme", 8)]
    [InlineData("crc64ecma", 8)]
    [InlineData("md5", 16)]
    [InlineData("sha1", 20)]
    [InlineData("sha256", 32)]
    public unsafe void Checksum_OwnsDigestAcrossNativeReleaseAndOptionsRoundtrip(string algorithm, int length)
    {
        var expected = Enumerable.Range(0, length).Select(i => (byte)(i * 17)).ToArray();
        var algorithmPtr = Marshal.StringToCoTaskMemUTF8(algorithm);
        var digestPtr = Marshal.AllocHGlobal(length);
        Metadata metadata;
        try
        {
            Marshal.Copy(expected, 0, digestPtr, length);
            metadata = new OpenDALMetadata
            {
                ContentLength = 42,
                ChecksumHasValue = 1,
                ChecksumAlgorithm = algorithmPtr,
                ChecksumValue = digestPtr,
                ChecksumLen = (nuint)length,
            }.ToMetadata();
            Marshal.WriteByte(digestPtr, 0, 255);
        }
        finally
        {
            Marshal.FreeCoTaskMem(algorithmPtr);
            Marshal.FreeHGlobal(digestPtr);
        }

        var checksum = Assert.IsType<(string Algorithm, byte[] Value)>(metadata.Checksum);
        Assert.Equal(algorithm, checksum.Algorithm);
        Assert.Equal(expected, checksum.Value);

        var counter = new NativeOptionsWriter(null, 0);
        OpenDALMetadata.From(metadata, ref counter);
        Assert.True(counter.Overflowed);
        var buffer = NativeMemory.Alloc((nuint)counter.RequiredCapacity);
        Metadata roundtrip;
        try
        {
            var writer = new NativeOptionsWriter((byte*)buffer, counter.RequiredCapacity);
            var native = OpenDALMetadata.From(metadata, ref writer);
            Assert.False(writer.Overflowed);
            checksum.Value[0] = 255;
            Assert.Equal(expected, Assert.IsType<(string Algorithm, byte[] Value)>(metadata.Checksum).Value);
            roundtrip = native.ToMetadata();
        }
        finally
        {
            NativeMemory.Free(buffer);
        }

        var copied = Assert.IsType<(string Algorithm, byte[] Value)>(roundtrip.Checksum);
        Assert.Equal(algorithm, copied.Algorithm);
        Assert.Equal(expected, copied.Value);
        Assert.Equal(42UL, roundtrip.ContentLength);
    }

    [Fact]
    public void AbsentChecksum_DoesNotReadUnusedPointers()
    {
        var metadata = new OpenDALMetadata
        {
            ChecksumAlgorithm = new IntPtr(1),
            ChecksumValue = new IntPtr(1),
            ChecksumLen = nuint.MaxValue,
        }.ToMetadata();

        Assert.Null(metadata.Checksum);
    }

    [Fact]
    public async Task MemoryStat_WithChecksumRequest_ReturnsNoChecksum()
    {
        using var op = new Operator("memory");
        op.Write("file", [0, 128, 255]);
        var options = new StatOptions { Checksum = true };

        Assert.Null(op.Stat("file", options).Checksum);
        var metadata = await op.StatAsync("file", options, TestContext.Current.CancellationToken);
        Assert.Null(metadata.Checksum);
    }
}
