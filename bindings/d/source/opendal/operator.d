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

module opendal.operator;

import core.atomic: atomicFetchAdd, atomicFetchSub, atomicLoad, atomicStore;
import core.exception: onOutOfMemoryError;
import core.memory: pureMalloc, pureFree;
import std.string: fromStringz, toStringz;
import std.exception: enforce;
import std.conv: to;
import std.parallelism: scopedTask, TaskPool;

/// OpenDAL-C binding for D. (unsafe/@system)
private import opendal.opendal_c;

private void checkError(opendal_error* error, string context)
{
    if (error is null)
        return;
    scope (exit) opendal_error_free(error);

    // The message is a byte slice without a terminating NUL.
    auto message = error.message;
    throw new Exception(context ~ " (" ~ to!string(error.code) ~ "): " ~
        (cast(const(char)[]) message.data[0 .. message.len]).idup);
}

// GC finalizers can release array elements on a different thread. Keep the
// counter outside the GC heap so it survives until the last destructor.
private struct Owners
{
    private shared(size_t)* count;

    static Owners create() pure nothrow @nogc
    {
        auto p = cast(size_t*) pureMalloc(size_t.sizeof);
        if (p is null)
            onOutOfMemoryError();
        *p = 1;
        return Owners(cast(shared(size_t)*) p);
    }

    void retain() @safe pure nothrow @nogc
    {
        if (count !is null)
            atomicFetchAdd(*count, 1);
    }

    bool release() pure nothrow @nogc
    {
        if (count is null || atomicFetchSub(*count, 1) != 1)
            return false;
        pureFree(cast(void*) count);
        return true;
    }
}

// std.parallelism stops and joins daemon pools during module teardown.
// A later GC finalizer can still release native handles, but the pool's
// synchronization objects may already have been finalized.
private shared bool shuttingDown;

shared static ~this()
{
    atomicStore(shuttingDown, true);
}

struct Operator
{
    private opendal_operator* op;
    private TaskPool taskPool;
    private Owners owners;

    /// Opens a trusted storage URI. Explicit options override matching query keys.
    /// Throws an Exception if the URI contains a NUL byte or construction fails.
    static Operator fromUri(string uri, OperatorOptions options = null, bool useParallel = false) @safe
    {
        import std.algorithm: canFind;

        enforce(!uri.canFind('\0'), "Storage URI must not contain a NUL byte");
        if (options is null)
            options = new OperatorOptions();
        return Operator(uri, options, useParallel);
    }

    this(string scheme, OperatorOptions options, bool useParallel = false) @trusted
    {
        opendal_operator* handle;
        auto error = opendal_operator_new(scheme.toStringz, options.options, &handle);
        checkError(error, "Error in Operator");
        enforce(handle !is null, "Failed to create Operator");
        scope (failure) opendal_operator_free(handle);
        scope (failure)
            if (taskPool !is null)
                taskPool.stop();
        if (useParallel)
        {
            taskPool = new TaskPool();
            // The last copy may live in a GC array until runtime shutdown.
            // Non-daemon workers would block shutdown before finalization.
            taskPool.isDaemon = true;
        }
        owners = Owners.create();
        op = handle;
    }

    this(this) @safe pure nothrow @nogc
    {
        owners.retain();
    }

    void write(string path, ubyte[] data) @trusted
    {
        opendal_bytes bytes = opendal_bytes(data.ptr, data.length, data.length);
        auto error = opendal_operator_write(op, path.toStringz, &bytes);
        checkError(error, "Error writing data");
    }

    void writeParallel(string path, ubyte[] data) @safe
    {
        if (taskPool is null)
            return write(path, data);

        auto t = scopedTask!((Operator* op, string p, ubyte[] d) { op.write(p, d); })(&this, path, data);
        taskPool.put(t);
        t.yieldForce();
    }

    ubyte[] readParallel(string path) @trusted
    {
        if (taskPool is null)
            return read(path);

        auto t = scopedTask!((Operator* op, string p) { return op.read(p); })(&this, path);
        taskPool.put(t);
        return t.yieldForce();
    }

    Entry[] listParallel(string path) @trusted
    {
        if (taskPool is null)
            return list(path);

        auto t = scopedTask!((Operator* op, string p) { return op.list(p); })(&this, path);
        taskPool.put(t);
        return t.yieldForce();
    }

    ubyte[] read(string path) @trusted
    {
        opendal_bytes data;
        auto error = opendal_operator_read(op, path.toStringz, &data);
        checkError(error, "Error reading data");
        scope (exit)
            opendal_bytes_free(&data);
        return data.data[0 .. data.len].dup;
    }

    void remove(string path) @trusted
    {
        auto error = opendal_operator_delete(op, path.toStringz);
        checkError(error, "Error deleting object");
    }

    bool exists(string path) @trusted
    {
        bool is_exist = false;
        auto error = opendal_operator_is_exist(op, path.toStringz, &is_exist);
        checkError(error, "Error checking existence");
        return is_exist;
    }

    Metadata stat(string path) @trusted
    {
        opendal_metadata* meta = null;
        auto error = opendal_operator_stat(op, path.toStringz, &meta);
        checkError(error, "Error getting metadata");
        return Metadata(meta);
    }

    Entry[] list(string path) @trusted
    {
        opendal_lister* lister = null;
        auto error = opendal_operator_list(op, path.toStringz, &lister);
        checkError(error, "Error listing objects");
        scope (exit)
            opendal_lister_free(lister);

        Entry[] entries;
        scope (failure)
            foreach (ref item; entries)
                destroy(item);
        while (true)
        {
            opendal_entry* entry = null;
            auto next_error = opendal_lister_next(lister, &entry);
            checkError(next_error, "Error getting next entry");
            if (entry is null)
                break;
            entries ~= Entry(entry);
        }
        return entries;
    }

    void createDir(string path) @trusted
    {
        auto error = opendal_operator_create_dir(op, path.toStringz);
        checkError(error, "Error creating directory");
    }

    void rename(string src, string dest) @trusted
    {
        auto error = opendal_operator_rename(op, src.toStringz, dest.toStringz);
        checkError(error, "Error renaming object");
    }

    void copy(string src, string dest) @trusted
    {
        auto error = opendal_operator_copy(op, src.toStringz, dest.toStringz);
        checkError(error, "Error copying object");
    }

    ~this() @trusted
    {
        if (!owners.release())
            return;
        opendal_operator_free(op);
        if (taskPool !is null && !atomicLoad(shuttingDown))
            taskPool.stop();
    }
}

class OperatorOptions
{
    private opendal_operator_options* options;

    this() @trusted
    {
        options = opendal_operator_options_new();
    }

    void set(string key, string value) @trusted
    {
        opendal_operator_options_set(options, key.toStringz, value.toStringz);
    }

    ~this() @trusted
    {
        if (options !is null)
            opendal_operator_options_free(options);
    }
}

struct Metadata
{
    private opendal_metadata* meta;
    private Owners owners;

    this(scope opendal_metadata* meta) @trusted pure
    {
        if (meta !is null)
            owners = Owners.create();
        this.meta = meta;
    }

    this(this) @safe pure nothrow @nogc
    {
        owners.retain();
    }

    ulong contentLength() @trusted
    {
        return opendal_metadata_content_length(meta);
    }

    bool isFile() @trusted
    {
        return opendal_metadata_is_file(meta);
    }

    bool isDir() @trusted
    {
        return opendal_metadata_is_dir(meta);
    }

    long lastModified() @trusted
    {
        return opendal_metadata_last_modified_ms(meta);
    }

    ~this() @trusted
    {
        if (owners.release())
            opendal_metadata_free(meta);
    }
}

struct Entry
{
    private opendal_entry* entry;
    private Owners owners;

    this(opendal_entry* entry) pure @nogc
    {
        if (entry !is null)
            owners = Owners.create();
        this.entry = entry;
    }

    this(this) @safe pure nothrow @nogc
    {
        owners.retain();
    }

    string path()
    {
        auto value = opendal_entry_path(entry);
        scope (exit) opendal_string_free(value);
        return value.fromStringz.idup;
    }

    string name()
    {
        auto value = opendal_entry_name(entry);
        scope (exit) opendal_string_free(value);
        return value.fromStringz.idup;
    }

    ~this()
    {
        if (owners.release())
            opendal_entry_free(entry);
    }
}
