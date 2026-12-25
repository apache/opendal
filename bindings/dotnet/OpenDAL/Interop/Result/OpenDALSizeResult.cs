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
using OpenDAL.Interop.Result.Abstractions;

namespace OpenDAL.Interop.Result;

[StructLayout(LayoutKind.Sequential)]
internal struct OpenDALSizeResult : INativeValueResult<nuint>
{
    public nuint Value;

    public OpenDALError Error;

    public readonly void Release()
    {
        // Small reads call this per copy, so skip the native call on success.
        if (Error.IsError)
        {
            NativeMethods.opendal_error_release(Error);
        }
    }

    public readonly OpenDALError GetError()
    {
        return Error;
    }

    public readonly nuint ToValue()
    {
        return Value;
    }
}
