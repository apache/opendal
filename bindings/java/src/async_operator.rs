// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::future::{Future, poll_fn};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::pin;
use std::task::Poll;
use std::time::Duration;

use jni::Env;
use jni::EnvUnowned;
use jni::JavaVM;
use jni::jni_sig;
use jni::jni_str;
use jni::objects::JByteArray;
use jni::objects::JClass;
use jni::objects::JObject;
use jni::objects::JObjectArray;
use jni::objects::JString;
use jni::objects::JValue;
use jni::sys::jlong;
use jni::sys::jsize;
use opendal::Entry;
use opendal::Operator;
use opendal::blocking;

use crate::Result;
use crate::convert::{
    bytes_to_jbytearray, jmap_to_hashmap, jstring_to_string, read_compose_sources,
    read_string_array,
};
use crate::error::{ThrowException, panic_exception};
use crate::executor::Executor;
use crate::executor::executor_or_default;
use crate::make_metadata;
use crate::make_operator_info;
use crate::make_presigned_request;
use crate::{
    make_compose_options, make_copy_options, make_delete_options, make_entry, make_list_options,
    make_read_options, make_restore_options, make_stat_options, make_write_options,
};

#[unsafe(no_mangle)]
pub extern "system" fn Java_org_apache_opendal_AsyncOperator_constructor<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    scheme: JString<'local>,
    map: JObject<'local>,
    executor: *const Executor,
) -> jlong {
    env.with_env(|env| intern_constructor(env, scheme, map, executor))
        .resolve::<ThrowException>()
}

fn intern_constructor(
    env: &mut Env,
    scheme: JString,
    map: JObject,
    executor: *const Executor,
) -> Result<jlong> {
    let scheme = jstring_to_string(env, &scheme)?;
    let map = jmap_to_hashmap(env, &map)?;
    let op = Operator::via_iter(scheme, map)?;
    let executor = executor_or_default(env, executor)?;
    let ctx = op
        .base_context()
        .with_executor(opendal::Executor::with(executor));
    Ok(Box::into_raw(Box::new(op.with_context(ctx))) as jlong)
}

/// # Safety
///
/// This function should not be called before the Operator is ready.
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_org_apache_opendal_AsyncOperator_duplicate<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    op: *const Operator,
) -> jlong {
    env.with_env(|_| -> Result<_> {
        let op = unsafe { &*op };
        Ok(Box::into_raw(Box::new(op.clone())) as jlong)
    })
    .resolve::<ThrowException>()
}

/// # Safety
///
/// This function should not be called before the Operator is ready.
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_org_apache_opendal_AsyncOperator_disposeInternal<'local>(
    mut env: EnvUnowned<'local>,
    _: JObject<'local>,
    op: *mut Operator,
) {
    env.with_env(|_| -> Result<()> {
        unsafe { drop(Box::from_raw(op)) };
        Ok(())
    })
    .resolve::<ThrowException>()
}

/// # Safety
///
/// This function should not be called before the Operator is ready.
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_org_apache_opendal_AsyncOperator_write<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    op: *const Operator,
    executor: *const Executor,
    path: JString<'local>,
    content: JByteArray<'local>,
    write_options: JObject<'local>,
) -> jlong {
    env.with_env(|env| intern_write(env, op, executor, path, content, write_options))
        .resolve::<ThrowException>()
}

fn intern_write(
    env: &mut Env,
    op: *const Operator,
    executor: *const Executor,
    path: JString,
    content: JByteArray,
    options: JObject,
) -> Result<jlong> {
    let op = unsafe { &*op }.clone();

    let write_opts = make_write_options(env, &options)?;
    let path = jstring_to_string(env, &path)?;
    let content = env.convert_byte_array(content)?;

    spawn_operation(
        env,
        executor,
        async move { op.write_options(&path, content, write_opts).await },
        |_, _| Ok(JObject::null()),
    )
}

/// # Safety
///
/// This function should not be called before the Operator is ready.
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_org_apache_opendal_AsyncOperator_stat<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    op: *const Operator,
    executor: *const Executor,
    path: JString<'local>,
    stat_options: JObject<'local>,
) -> jlong {
    env.with_env(|env| intern_stat(env, op, executor, path, stat_options))
        .resolve::<ThrowException>()
}

fn intern_stat(
    env: &mut Env,
    op: *const Operator,
    executor: *const Executor,
    path: JString,
    options: JObject,
) -> Result<jlong> {
    let op = unsafe { &*op }.clone();

    let path = jstring_to_string(env, &path)?;
    let stat_opts = make_stat_options(env, &options)?;

    spawn_operation(
        env,
        executor,
        async move { op.stat_options(&path, stat_opts).await },
        make_metadata,
    )
}

/// # Safety
///
/// This function should not be called before the Operator is ready.
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_org_apache_opendal_AsyncOperator_read<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    op: *const Operator,
    executor: *const Executor,
    path: JString<'local>,
    read_options: JObject<'local>,
) -> jlong {
    env.with_env(|env| intern_read(env, op, executor, path, read_options))
        .resolve::<ThrowException>()
}

fn intern_read(
    env: &mut Env,
    op: *const Operator,
    executor: *const Executor,
    path: JString,
    options: JObject,
) -> Result<jlong> {
    let path = jstring_to_string(env, &path)?;
    let read_opts = make_read_options(env, &options)?;
    let op = unsafe { &*op }.clone();

    spawn_operation(
        env,
        executor,
        async move { op.read_options(&path, read_opts).await },
        |env, buffer| Ok(bytes_to_jbytearray(env, buffer.to_bytes())?.into()),
    )
}

/// # Safety
///
/// This function should not be called before the Operator is ready.
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_org_apache_opendal_AsyncOperator_delete<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    op: *const Operator,
    executor: *const Executor,
    path: JString<'local>,
    options: JObject<'local>,
) -> jlong {
    env.with_env(|env| intern_delete(env, op, executor, path, options))
        .resolve::<ThrowException>()
}

fn intern_delete(
    env: &mut Env,
    op: *const Operator,
    executor: *const Executor,
    path: JString,
    options: JObject,
) -> Result<jlong> {
    let path = jstring_to_string(env, &path)?;
    let options = make_delete_options(env, &options)?;
    let op = unsafe { &*op }.clone();

    spawn_operation(
        env,
        executor,
        async move { op.delete_options(&path, options).await },
        |_, _| Ok(JObject::null()),
    )
}

/// # Safety
///
/// This function should not be called before the Operator is ready.
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_org_apache_opendal_AsyncOperator_restore<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    op: *const Operator,
    executor: *const Executor,
    path: JString<'local>,
    options: JObject<'local>,
) -> jlong {
    env.with_env(|env| intern_restore(env, op, executor, path, options))
        .resolve::<ThrowException>()
}

fn intern_restore(
    env: &mut Env,
    op: *const Operator,
    executor: *const Executor,
    path: JString,
    options: JObject,
) -> Result<jlong> {
    let op = unsafe { &*op }.clone();
    let path = jstring_to_string(env, &path)?;
    let options = make_restore_options(env, &options)?;

    spawn_operation(
        env,
        executor,
        async move { op.restore_options(&path, options).await },
        |_, _| Ok(JObject::null()),
    )
}

/// # Safety
///
/// This function should not be called before the Operator is ready.
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_org_apache_opendal_AsyncOperator_makeBlockingOp<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    op: *const Operator,
    executor: *const Executor,
) -> jlong {
    env.with_env(|env| intern_make_blocking_op(env, op, executor))
        .resolve::<ThrowException>()
}

fn intern_make_blocking_op(
    env: &mut Env,
    op: *const Operator,
    executor: *const Executor,
) -> Result<jlong> {
    let op = unsafe { &*op };
    let op = executor_or_default(env, executor)?
        .enter_with(move || blocking::Operator::new(op.clone()))?;
    Ok(Box::into_raw(Box::new(op)) as jlong)
}

/// # Safety
///
/// This function should not be called before the Operator is ready.
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_org_apache_opendal_AsyncOperator_makeOperatorInfo<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    op: *const Operator,
) -> JObject<'local> {
    env.with_env(|env| intern_make_operator_info(env, op))
        .resolve::<ThrowException>()
}

fn intern_make_operator_info<'local>(
    env: &mut Env<'local>,
    op: *const Operator,
) -> Result<JObject<'local>> {
    let op = unsafe { &*op };
    make_operator_info(env, op.info())
}

/// # Safety
///
/// This function should not be called before the Operator is ready.
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_org_apache_opendal_AsyncOperator_createDir<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    op: *const Operator,
    executor: *const Executor,
    path: JString<'local>,
) -> jlong {
    env.with_env(|env| intern_create_dir(env, op, executor, path))
        .resolve::<ThrowException>()
}

fn intern_create_dir(
    env: &mut Env,
    op: *const Operator,
    executor: *const Executor,
    path: JString,
) -> Result<jlong> {
    let op = unsafe { &*op }.clone();

    let path = jstring_to_string(env, &path)?;

    spawn_operation(
        env,
        executor,
        async move { op.create_dir(&path).await },
        |_, _| Ok(JObject::null()),
    )
}

/// # Safety
///
/// This function should not be called before the Operator is ready.
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_org_apache_opendal_AsyncOperator_copy<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    op: *const Operator,
    executor: *const Executor,
    source_path: JString<'local>,
    target_path: JString<'local>,
) -> jlong {
    env.with_env(|env| {
        intern_copy(
            env,
            op,
            executor,
            source_path,
            target_path,
            Default::default(),
        )
    })
    .resolve::<ThrowException>()
}

/// # Safety
///
/// This function should not be called before the Operator is ready.
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_org_apache_opendal_AsyncOperator_copyWithOptions<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    op: *const Operator,
    executor: *const Executor,
    source_path: JString<'local>,
    target_path: JString<'local>,
    options: JObject<'local>,
) -> jlong {
    env.with_env(|env| {
        let options = make_copy_options(env, &options)?;
        intern_copy(env, op, executor, source_path, target_path, options)
    })
    .resolve::<ThrowException>()
}

fn intern_copy(
    env: &mut Env,
    op: *const Operator,
    executor: *const Executor,
    source_path: JString,
    target_path: JString,
    options: opendal::options::CopyOptions,
) -> Result<jlong> {
    let op = unsafe { &*op }.clone();

    let source_path = jstring_to_string(env, &source_path)?;
    let target_path = jstring_to_string(env, &target_path)?;

    spawn_operation(
        env,
        executor,
        async move { op.copy_options(&source_path, &target_path, options).await },
        |_, _| Ok(JObject::null()),
    )
}

/// # Safety
///
/// This function should not be called before the Operator is ready.
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_org_apache_opendal_AsyncOperator_compose<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    op: *const Operator,
    executor: *const Executor,
    sources: JObjectArray<'local, JString<'local>>,
    target: JString<'local>,
    options: JObject<'local>,
) -> jlong {
    env.with_env(|env| intern_compose(env, op, executor, sources, target, options))
        .resolve::<ThrowException>()
}

fn intern_compose(
    env: &mut Env,
    op: *const Operator,
    executor: *const Executor,
    sources: JObjectArray<'_, JString<'_>>,
    target: JString,
    options: JObject,
) -> Result<jlong> {
    let op = unsafe { &*op }.clone();
    let sources = read_string_array(env, &sources)?;
    let target = jstring_to_string(env, &target)?;
    let options = make_compose_options(env, &options)?;

    spawn_operation(
        env,
        executor,
        async move { op.compose_options(sources, &target, options).await },
        make_metadata,
    )
}

/// # Safety
///
/// This function should not be called before the Operator is ready.
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_org_apache_opendal_AsyncOperator_composeSources<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    op: *const Operator,
    executor: *const Executor,
    sources: JObjectArray<'local>,
    target: JString<'local>,
    options: JObject<'local>,
) -> jlong {
    env.with_env(|env| intern_compose_sources(env, op, executor, sources, target, options))
        .resolve::<ThrowException>()
}

fn intern_compose_sources(
    env: &mut Env,
    op: *const Operator,
    executor: *const Executor,
    sources: JObjectArray<'_>,
    target: JString,
    options: JObject,
) -> Result<jlong> {
    let op = unsafe { &*op }.clone();
    let sources = read_compose_sources(env, &sources)?;
    let target = jstring_to_string(env, &target)?;
    let options = make_compose_options(env, &options)?;

    spawn_operation(
        env,
        executor,
        async move { op.compose_options(sources, &target, options).await },
        make_metadata,
    )
}

/// # Safety
///
/// This function should not be called before the Operator is ready.
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_org_apache_opendal_AsyncOperator_rename<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    op: *const Operator,
    executor: *const Executor,
    source_path: JString<'local>,
    target_path: JString<'local>,
) -> jlong {
    env.with_env(|env| {
        intern_rename(
            env,
            op,
            executor,
            source_path,
            target_path,
            Default::default(),
        )
    })
    .resolve::<ThrowException>()
}

/// # Safety
///
/// This function should not be called before the Operator is ready.
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_org_apache_opendal_AsyncOperator_renameWithOptions<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    op: *const Operator,
    executor: *const Executor,
    source_path: JString<'local>,
    target_path: JString<'local>,
    options: JObject<'local>,
) -> jlong {
    env.with_env(|env| {
        let options = crate::options::make_rename_options(env, &options)?;
        intern_rename(env, op, executor, source_path, target_path, options)
    })
    .resolve::<ThrowException>()
}

fn intern_rename(
    env: &mut Env,
    op: *const Operator,
    executor: *const Executor,
    source_path: JString,
    target_path: JString,
    options: opendal::options::RenameOptions,
) -> Result<jlong> {
    let op = unsafe { &*op }.clone();

    let source_path = jstring_to_string(env, &source_path)?;
    let target_path = jstring_to_string(env, &target_path)?;

    spawn_operation(
        env,
        executor,
        async move { op.rename_options(&source_path, &target_path, options).await },
        |_, _| Ok(JObject::null()),
    )
}

/// # Safety
///
/// This function should not be called before the Operator is ready.
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_org_apache_opendal_AsyncOperator_list<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    op: *const Operator,
    executor: *const Executor,
    path: JString<'local>,
    options: JObject<'local>,
) -> jlong {
    env.with_env(|env| intern_list(env, op, executor, path, options))
        .resolve::<ThrowException>()
}

fn intern_list(
    env: &mut Env,
    op: *const Operator,
    executor: *const Executor,
    path: JString,
    options: JObject,
) -> Result<jlong> {
    let op = unsafe { &*op }.clone();

    let path = jstring_to_string(env, &path)?;
    let list_opts = make_list_options(env, &options)?;
    spawn_operation(
        env,
        executor,
        async move { op.list_options(&path, list_opts).await },
        make_entries,
    )
}

fn make_entries<'local>(env: &mut Env<'local>, entries: Vec<Entry>) -> Result<JObject<'local>> {
    let jarray = env.new_object_array(
        entries.len() as jsize,
        jni_str!("org/apache/opendal/Entry"),
        JObject::null(),
    )?;

    for (idx, entry) in entries.into_iter().enumerate() {
        // `make_entry` creates a dozen or more local references. Release them at
        // the end of each iteration so a large listing cannot exhaust the JNI
        // local reference table.
        env.with_local_frame(16, |env| -> Result<()> {
            let entry = make_entry(env, entry)?;
            jarray.set_element(env, idx, &entry)?;
            Ok(())
        })?;
    }

    Ok(jarray.into())
}

/// # Safety
///
/// This function should not be called before the Operator is ready.
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_org_apache_opendal_AsyncOperator_presignRead<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    op: *const Operator,
    executor: *const Executor,
    path: JString<'local>,
    expire: jlong,
    options: JObject<'local>,
) -> jlong {
    env.with_env(|env| intern_presign_read(env, op, executor, path, expire, options))
        .resolve::<ThrowException>()
}

fn intern_presign_read(
    env: &mut Env,
    op: *const Operator,
    executor: *const Executor,
    path: JString,
    expire: jlong,
    options: JObject,
) -> Result<jlong> {
    let op = unsafe { &*op }.clone();
    let expire = Duration::from_nanos(expire as u64);
    let read_opts = make_read_options(env, &options)?;

    let path = jstring_to_string(env, &path)?;

    spawn_operation(
        env,
        executor,
        async move { op.presign_read_options(&path, expire, read_opts).await },
        make_presigned_request,
    )
}
/// # Safety
///
/// This function should not be called before the Operator is ready.
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_org_apache_opendal_AsyncOperator_presignWrite<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    op: *const Operator,
    executor: *const Executor,
    path: JString<'local>,
    expire: jlong,
    options: JObject<'local>,
) -> jlong {
    env.with_env(|env| intern_presign_write(env, op, executor, path, expire, options))
        .resolve::<ThrowException>()
}

fn intern_presign_write(
    env: &mut Env,
    op: *const Operator,
    executor: *const Executor,
    path: JString,
    expire: jlong,
    options: JObject,
) -> Result<jlong> {
    let op = unsafe { &*op }.clone();
    let expire = Duration::from_nanos(expire as u64);
    let write_opts = make_write_options(env, &options)?;

    let path = jstring_to_string(env, &path)?;

    spawn_operation(
        env,
        executor,
        async move { op.presign_write_options(&path, expire, write_opts).await },
        make_presigned_request,
    )
}

/// # Safety
///
/// This function should not be called before the Operator is ready.
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_org_apache_opendal_AsyncOperator_presignStat<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    op: *const Operator,
    executor: *const Executor,
    path: JString<'local>,
    expire: jlong,
    options: JObject<'local>,
) -> jlong {
    env.with_env(|env| intern_presign_stat(env, op, executor, path, expire, options))
        .resolve::<ThrowException>()
}

fn intern_presign_stat(
    env: &mut Env,
    op: *const Operator,
    executor: *const Executor,
    path: JString,
    expire: jlong,
    options: JObject,
) -> Result<jlong> {
    let op = unsafe { &*op }.clone();
    let expire = Duration::from_nanos(expire as u64);
    let stat_opts = make_stat_options(env, &options)?;

    let path = jstring_to_string(env, &path)?;

    spawn_operation(
        env,
        executor,
        async move { op.presign_stat_options(&path, expire, stat_opts).await },
        make_presigned_request,
    )
}

/// Run a storage operation and complete the Java future with its result.
fn spawn_operation<T, F, B>(
    env: &mut Env,
    executor: *const Executor,
    operation: F,
    build: B,
) -> Result<jlong>
where
    T: Send + 'static,
    F: Future<Output = opendal::Result<T>> + Send + 'static,
    B: for<'a> FnOnce(&mut Env<'a>, T) -> Result<JObject<'a>> + Send + 'static,
{
    let executor = executor_or_default(env, executor)?;
    let id = request_id(env)?;
    executor.spawn(async move {
        let mut operation = pin!(operation);
        let result =
            poll_fn(
                |cx| match catch_unwind(AssertUnwindSafe(|| operation.as_mut().poll(cx))) {
                    Ok(poll) => poll.map(Ok),
                    Err(payload) => Poll::Ready(Err(payload)),
                },
            )
            .await;
        complete_future(id, result, build);
    });
    Ok(id)
}

/// Complete the future in a scoped JNI frame on a JVM-attached worker thread.
fn complete_future<T>(
    id: jlong,
    result: std::thread::Result<opendal::Result<T>>,
    build: impl for<'a> FnOnce(&mut Env<'a>, T) -> Result<JObject<'a>>,
) {
    let vm = JavaVM::singleton().expect("JavaVM singleton must be initialized");
    vm.attach_current_thread(|env| -> jni::errors::Result<()> {
        let future = get_future(env, id)?;
        if future.is_null() {
            // The Java future was cancelled or completed before the native
            // operation finished, so the registry no longer holds an entry.
            return Ok(());
        }
        let result =
            result.and_then(|result| catch_unwind(AssertUnwindSafe(|| build(env, result?))));
        let exception = if env.exception_check() {
            Err(jni::errors::Error::JavaException)
        } else {
            match result {
                Ok(Ok(object)) => {
                    env.call_method(
                        &future,
                        jni_str!("complete"),
                        jni_sig!("(Ljava/lang/Object;)Z"),
                        &[JValue::Object(&object)],
                    )?;
                    return Ok(());
                }
                Ok(Err(err)) => err.to_exception(env),
                Err(payload) => panic_exception(env, payload.as_ref()),
            }
        };
        // JNI requires clearing a pending Java exception before calling completeExceptionally.
        let exception = match env.exception_occurred() {
            Some(pending) => {
                env.exception_clear();
                pending
            }
            None => exception?,
        };
        env.call_method(
            &future,
            jni_str!("completeExceptionally"),
            jni_sig!("(Ljava/lang/Throwable;)Z"),
            &[JValue::Object(&exception)],
        )?;
        Ok(())
    })
    .expect("complete future must succeed");
}

/// Allocate the Java future that will receive the native operation result.
///
/// Call this only after every fallible argument conversion and executor lookup
/// has succeeded. The registry owns the new entry until the operation finishes,
/// so allocating it earlier would leak the entry when a conversion fails.
fn request_id(env: &mut Env) -> Result<jlong> {
    Ok(env
        .call_static_method(
            jni_str!("org/apache/opendal/AsyncOperator$AsyncRegistry"),
            jni_str!("requestId"),
            jni_sig!("()J"),
            &[],
        )?
        .j()?)
}

fn get_future<'local>(env: &mut Env<'local>, id: jlong) -> jni::errors::Result<JObject<'local>> {
    env.call_static_method(
        jni_str!("org/apache/opendal/AsyncOperator$AsyncRegistry"),
        jni_str!("get"),
        jni_sig!("(J)Ljava/util/concurrent/CompletableFuture;"),
        &[JValue::Long(id)],
    )?
    .l()
}
