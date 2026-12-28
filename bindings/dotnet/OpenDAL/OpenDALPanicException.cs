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

namespace OpenDAL;

/// <summary>
/// Exception thrown when a native panic reaches the binding, which usually
/// indicates a bug instead of a storage error.
/// </summary>
/// <remarks>
/// This type does not derive from <see cref="OpenDALException"/>, so that code that
/// retries storage errors does not retry a panic. The failed operation may have
/// already made changes, so check the state of storage. Create a new operator with
/// its constructor before continuing, since a layered or duplicated operator shares
/// the service that panicked. The native library writes the location of the panic to
/// standard error.
/// </remarks>
public sealed class OpenDALPanicException : Exception
{
    /// <summary>
    /// Native error code for a panic. It is not part of <see cref="ErrorCode"/>.
    /// </summary>
    internal const int NativeCode = -1;

    internal OpenDALPanicException(string message) : base(message)
    {
    }
}
