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
using System.Runtime.InteropServices;
using System.Globalization;
using System.Text;
using System.Text.Json;

namespace OpenDAL;

/// <summary>
/// Shared utility helpers for UTF-8 marshalling and option value formatting.
/// </summary>
public static class Utilities
{
	private const long NanosecondsPerTick = 100;

	/// <summary>
	/// Decodes an unmanaged UTF-8 message pointer and returns null for null pointers.
	/// </summary>
	/// <param name="message">Pointer to an unmanaged UTF-8 message buffer.</param>
	/// <returns>The decoded message, or <see langword="null"/> when the pointer is null.</returns>
	public static string? ReadNullableUtf8(IntPtr message)
	{
		return message == IntPtr.Zero ? null : ReadUtf8(message);
	}

	/// <summary>
	/// Decodes an unmanaged UTF-8 message pointer into managed text.
	/// </summary>
	/// <param name="message">Pointer to an unmanaged UTF-8 message buffer.</param>
	/// <returns>The decoded message, or an empty string when the pointer is null or decoding returns null.</returns>
	public static string ReadUtf8(IntPtr message)
	{
		if (message == IntPtr.Zero)
		{
			return string.Empty;
		}

		return Marshal.PtrToStringUTF8(message) ?? string.Empty;
	}

	/// <summary>
	/// Copies a native byte buffer into managed memory.
	/// </summary>
	internal static byte[] ReadBytes(IntPtr value, nuint length)
	{
		if (length > int.MaxValue)
		{
			throw new InvalidOperationException("Native byte buffer exceeds supported size");
		}
		if (length == 0)
		{
			return Array.Empty<byte>();
		}
		if (value == IntPtr.Zero)
		{
			throw new InvalidOperationException("Native byte buffer is null while length is nonzero");
		}

		var result = new byte[(int)length];
		Marshal.Copy(value, result, 0, result.Length);
		return result;
	}

	/// <summary>
	/// Maps the native entry mode discriminant to <see cref="EntryMode"/>.
	/// </summary>
	/// <param name="code">Discriminant produced by the native side.</param>
	/// <returns>The matching mode, or <see cref="EntryMode.Unknown"/> for anything else.</returns>
	internal static EntryMode ToEntryMode(int code)
	{
		return code switch
		{
			0 => EntryMode.File,
			1 => EntryMode.Dir,
			_ => EntryMode.Unknown,
		};
	}

	/// <summary>
	/// Builds a timestamp from native Unix seconds and nanoseconds.
	/// </summary>
	/// <param name="second">Seconds since the Unix epoch.</param>
	/// <param name="nanosecond">Nanoseconds within the second; truncated to the 100-nanosecond tick resolution of <see cref="DateTimeOffset"/>.</param>
	/// <returns>The matching timestamp.</returns>
	internal static DateTimeOffset ToDateTimeOffset(long second, int nanosecond)
	{
		return DateTimeOffset.FromUnixTimeSeconds(second).AddTicks(nanosecond / NanosecondsPerTick);
	}

	/// <summary>
	/// Splits a timestamp into whole Unix seconds and the nanoseconds within
	/// that second, the inverse of <see cref="ToDateTimeOffset"/>.
	/// </summary>
	internal static (long Second, int Nanosecond) ToUnixSecondAndNanosecond(DateTimeOffset value)
	{
		var second = value.ToUnixTimeSeconds();
		var nanosecond = (int)(value.UtcTicks % TimeSpan.TicksPerSecond * NanosecondsPerTick);
		return (second, nanosecond);
	}

	/// <summary>
	/// Reads two parallel native arrays of UTF-8 C strings into a dictionary.
	/// </summary>
	/// <param name="keysPtr">Pointer to an array of <paramref name="len"/> key string pointers.</param>
	/// <param name="valuesPtr">Pointer to an array of <paramref name="len"/> value string pointers.</param>
	/// <param name="len">Number of pairs.</param>
	/// <param name="comparer">Key comparer for the resulting dictionary.</param>
	/// <returns>A dictionary holding the decoded pairs; a later duplicate key wins.</returns>
	/// <exception cref="InvalidOperationException"><paramref name="len"/> exceeds <see cref="int.MaxValue"/>.</exception>
	internal static unsafe Dictionary<string, string> ReadStringPairs(
		IntPtr keysPtr,
		IntPtr valuesPtr,
		nuint len,
		StringComparer comparer)
	{
		if (len == 0 || keysPtr == IntPtr.Zero || valuesPtr == IntPtr.Zero)
		{
			return new Dictionary<string, string>(comparer);
		}

		if (len > int.MaxValue)
		{
			throw new InvalidOperationException("Native string pair array exceeds supported size");
		}

		var count = (int)len;
		var keys = new ReadOnlySpan<IntPtr>((void*)keysPtr, count);
		var values = new ReadOnlySpan<IntPtr>((void*)valuesPtr, count);

		var result = new Dictionary<string, string>(count, comparer);
		for (var index = 0; index < count; index++)
		{
			result[ReadUtf8(keys[index])] = ReadUtf8(values[index]);
		}

		return result;
	}

	/// <summary>
	/// Formats a managed value into the option string expected by OpenDAL service configs.
	/// </summary>
	/// <param name="value">Managed value to format.</param>
	/// <returns>The formatted option string.</returns>
	public static string ToOptionString(object value)
	{
		return value switch
		{
			bool b => b ? "true" : "false",
			IFormattable f => f.ToString(null, CultureInfo.InvariantCulture) ?? string.Empty,
			_ => value.ToString() ?? string.Empty,
		};
	}

	/// <summary>
	/// Encodes a map-valued service option as the JSON object string that OpenDAL core parses.
	/// </summary>
	/// <param name="value">Map to encode. Keys keep their case.</param>
	/// <returns>A JSON object with keys in ordinal order, or <c>{}</c> for an empty map. A null value is written as JSON <c>null</c>, which core rejects with <see cref="ErrorCode.ConfigInvalid"/>.</returns>
	internal static string ToOptionJson(IReadOnlyDictionary<string, string> value)
	{
		var buffer = new ArrayBufferWriter<byte>();
		using (var writer = new Utf8JsonWriter(buffer))
		{
			writer.WriteStartObject();
			foreach (var pair in value.OrderBy(pair => pair.Key, StringComparer.Ordinal))
			{
				writer.WriteString(pair.Key, pair.Value);
			}
			writer.WriteEndObject();
		}

		return Encoding.UTF8.GetString(buffer.WrittenSpan);
	}

	/// <summary>
	/// Converts a positive <see cref="TimeSpan"/> into nanoseconds.
	/// </summary>
	/// <param name="value">Duration to convert.</param>
	/// <param name="paramName">Parameter name used in thrown exceptions.</param>
	/// <returns>Duration in nanoseconds.</returns>
	/// <exception cref="ArgumentOutOfRangeException">Value is zero or negative.</exception>
	/// <exception cref="OverflowException">Value exceeds the range of <see cref="ulong"/> nanoseconds.</exception>
	public static ulong ToNanoseconds(TimeSpan value, string paramName)
	{
		if (value <= TimeSpan.Zero)
		{
			throw new ArgumentOutOfRangeException(paramName, "Duration must be greater than zero.");
		}

		checked
		{
			return (ulong)(value.Ticks * NanosecondsPerTick);
		}
	}
}
