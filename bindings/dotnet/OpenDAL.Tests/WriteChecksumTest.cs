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

using System.Buffers;
using System.Net;
using System.Net.Sockets;
using System.Text;
using OpenDAL.Options;
using OpenDAL.ServiceConfig;

namespace OpenDAL.Tests;

public sealed class WriteChecksumTest
{
    [Fact]
    public async Task UnsupportedChecksums_DoNotOverwriteOnMemory()
    {
        using var op = new Operator("memory");
        var ct = TestContext.Current.CancellationToken;
        byte[] original = [1];
        byte[] updated = [2];
        op.Write("file", original, new WriteOptions());

        var any = new WriteOptions { Checksum = WriteChecksum.Any };
        var algorithm = new WriteOptions { Checksum = WriteChecksum.Algorithm("crc32c") };
        var expected = new WriteOptions { Checksum = WriteChecksum.Expected("crc32c", new byte[4]) };

        var sync = Assert.Throws<OpenDALException>(() => op.Write("file", updated, any));
        var asyncError = await Assert.ThrowsAsync<OpenDALException>(() => op.WriteAsync("file", updated, algorithm, ct));
        var buffered = Assert.Throws<OpenDALException>(
            () => op.Write("file", writer => writer.Write(updated), options: algorithm));
        var bufferedAsync = await Assert.ThrowsAsync<OpenDALException>(
            () => op.WriteAsync("file", writer => writer.Write(updated), options: expected, cancellationToken: ct));
        var stream = Assert.Throws<OpenDALException>(() => op.OpenWriteStream("file", expected));

        Assert.All(new[] { sync, asyncError, buffered, bufferedAsync, stream },
            error => Assert.Equal(ErrorCode.Unsupported, error.Code));
        Assert.Equal(original, op.Read("file"));
    }

    [Theory]
    [InlineData("any", null)]
    [InlineData("CRC32C", null)]
    [InlineData("unknown", 4)]
    [InlineData("crc32c", 0)]
    [InlineData("sha256", 31)]
    public void InvalidChecksum_FailsBeforeCheckingServiceSupport(string name, int? length)
    {
        using var op = new Operator("memory");
        var checksum = length is int size
            ? WriteChecksum.Expected(name, new byte[size])
            : WriteChecksum.Algorithm(name);
        var options = new WriteOptions { Checksum = checksum };
        var error = Assert.Throws<OpenDALException>(() => op.Write("file", [1], options));
        Assert.Equal(ErrorCode.ConfigInvalid, error.Code);
    }

    [Fact(Timeout = 30_000)]
    public async Task Write_ReusesVerifiedChecksumAndReportsMismatch()
    {
        var ct = TestContext.Current.CancellationToken;
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        using var op = new Operator(new S3ServiceConfig
        {
            Bucket = "bucket",
            Region = "us-east-1",
            Endpoint = $"http://{listener.LocalEndpoint}",
            SkipSignature = true,
            DisableConfigLoad = true,
            DisableEc2Metadata = true,
        });
        var content = "123456789"u8.ToArray();
        var algorithm = new WriteOptions { Checksum = WriteChecksum.Algorithm("crc32c") };
        var request = RespondToPutAsync(listener, ct);
        var metadata = await op.WriteAsync("file", content, algorithm, ct);
        Assert.Equal("4waSgw==", await request);
        var checksum = Assert.IsType<(string Algorithm, byte[] Value)>(metadata.Checksum);
        Assert.Equal("crc32c", checksum.Algorithm);
        Assert.Equal(Convert.FromBase64String("4waSgw=="), checksum.Value);

        var expected = new WriteOptions
        {
            // Force the options writer to retry with a heap buffer.
            ContentType = "application/" + new string('x', 512),
            Checksum = WriteChecksum.Expected(checksum),
        };
        Array.Clear(checksum.Value);
        request = Task.Run(() => RespondToPutAsync(listener, ct), ct);
        op.Write("file", content, expected);
        Assert.Equal("4waSgw==", await request);

        var mismatch = new WriteOptions { Checksum = WriteChecksum.Expected("crc32c", checksum.Value) };
        request = RespondToPutAsync(listener, ct);
        var error = await Assert.ThrowsAsync<OpenDALException>(() => op.WriteAsync("file", content, mismatch, ct));
        Assert.Equal("AAAAAA==", await request);
        Assert.Equal(ErrorCode.ChecksumMismatch, error.Code);
    }

    private static async Task<string?> RespondToPutAsync(TcpListener listener, CancellationToken ct)
    {
        using var client = await listener.AcceptTcpClientAsync(ct);
        using var stream = client.GetStream();
        using var reader = new StreamReader(stream, Encoding.ASCII);
        const string header = "x-amz-checksum-crc32c:";
        string? checksum = null;
        while (await reader.ReadLineAsync(ct) is { Length: > 0 } line)
        {
            if (line.StartsWith(header, StringComparison.OrdinalIgnoreCase))
            {
                checksum = line[header.Length..].Trim();
            }
        }

        var body = new char[9];
        await reader.ReadBlockAsync(body, ct);
        Assert.Equal("123456789", new string(body));
        var response = checksum == "4waSgw=="
            ? "HTTP/1.1 200 OK\r\nx-amz-checksum-crc32c: 4waSgw==\r\nConnection: close\r\n\r\n"
            : "HTTP/1.1 400 Bad Request\r\nContent-Type: application/xml\r\nConnection: close\r\n\r\n" +
              "<Error><Code>BadDigest</Code><Message>Checksum mismatch</Message></Error>";
        await stream.WriteAsync(Encoding.ASCII.GetBytes(response), ct);
        return checksum;
    }
}
