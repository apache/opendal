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

package org.apache.opendal.test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.opendal.AsyncOperator;
import org.apache.opendal.OpenDALException;
import org.apache.opendal.Operator;
import org.apache.opendal.layer.RetryLayer;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

public class ExecutorShutdownTest {
    private static final String OPERATORS_CLOSED = "OPERATORS_CLOSED";
    private static final int MAX_OUTPUT_CHARS = 64 * 1024;

    @ParameterizedTest
    @ValueSource(strings = {"blocking", "async", "derived", "streams", "output_stream_oom", "callback", "recreate"})
    void testJvmExitsAfterClosingOperator(String mode) throws Exception {
        final String executable = System.getProperty("os.name").startsWith("Windows") ? "java.exe" : "java";
        final Path java = Paths.get(System.getProperty("java.home"), "bin", executable);
        final Process process = new ProcessBuilder(
                        java.toString(),
                        "-Xcheck:jni",
                        "-Djava.library.path=" + System.getProperty("java.library.path"),
                        "-cp",
                        System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")),
                        Application.class.getName(),
                        mode)
                .redirectErrorStream(true)
                .start();
        final long probeDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        final CompletableFuture<Long> markerObserved = new CompletableFuture<>();
        final StringBuffer output = new StringBuffer();
        final FutureTask<Void> readOutput = new FutureTask<>(() -> {
            captureOutput(process.getInputStream(), output, markerObserved);
            return null;
        });
        final Thread reader = new Thread(readOutput, "executor-shutdown-output");
        reader.setDaemon(true);

        final boolean operatorsClosed;
        final boolean exited;
        try {
            process.getOutputStream().close();
            // Drain the pipe while the child runs so its diagnostics cannot block it.
            reader.start();
            final Long markerTime = waitForMarker(markerObserved, probeDeadline);
            operatorsClosed = markerTime != null && probeDeadline - markerTime >= 0;
            if (operatorsClosed) {
                // Start the exit budget when the reader observes the marker.
                final long exitWait = markerTime + TimeUnit.SECONDS.toNanos(15) - System.nanoTime();
                exited = exitWait > 0 && process.waitFor(exitWait, TimeUnit.NANOSECONDS);
            } else {
                exited = false;
            }
        } finally {
            if (process.isAlive()) {
                process.destroyForcibly();
                assertThat(process.waitFor(5, TimeUnit.SECONDS))
                        .as("Could not terminate the child JVM in %s mode%n%s", mode, output)
                        .isTrue();
            }
        }
        try {
            readOutput.get(5, TimeUnit.SECONDS);
        } catch (ExecutionException | TimeoutException e) {
            throw new AssertionError(
                    String.format("Could not collect child JVM output in %s mode%n%s", mode, output), e);
        }
        assertThat(operatorsClosed)
                .as("Child JVM must print %s after completing the %s probe%n%s", OPERATORS_CLOSED, mode, output)
                .isTrue();
        assertThat(exited)
                .as("JVM must exit after closing operators in %s mode%n%s", mode, output)
                .isTrue();
        assertThat(process.exitValue())
                .as("Child JVM output in %s mode%n%s", mode, output)
                .isZero();
    }

    private static Long waitForMarker(CompletableFuture<Long> markerObserved, long deadline)
            throws InterruptedException, ExecutionException {
        try {
            return markerObserved.get(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
        } catch (TimeoutException e) {
            return null;
        }
    }

    private static void captureOutput(InputStream input, StringBuffer output, CompletableFuture<Long> markerObserved)
            throws IOException {
        try (final Reader reader = new InputStreamReader(input, StandardCharsets.UTF_8)) {
            final char[] chunk = new char[4096];
            int count;
            while ((count = reader.read(chunk)) != -1) {
                // Include enough of the previous output to find a marker split across reads.
                final int searchStart = Math.max(0, output.length() - OPERATORS_CLOSED.length() + 1);
                output.append(chunk, 0, count);
                if (!markerObserved.isDone() && output.indexOf(OPERATORS_CLOSED, searchStart) >= 0) {
                    markerObserved.complete(System.nanoTime());
                }
                if (output.length() > MAX_OUTPUT_CHARS) {
                    output.delete(0, output.length() - MAX_OUTPUT_CHARS);
                }
            }
        } finally {
            markerObserved.complete(null);
        }
    }

    public static class Application {
        public static void main(String[] args) throws Exception {
            final byte[] content = "Hello, OpenDAL!".getBytes(StandardCharsets.UTF_8);
            if (args[0].equals("blocking")) {
                try (final Operator op = Operator.of("memory", Collections.emptyMap())) {
                    op.write("example.txt", content);
                    assertThat(op.read("example.txt")).isEqualTo(content);
                }
            } else if (args[0].equals("async")) {
                try (final AsyncOperator op = AsyncOperator.of("memory", Collections.emptyMap())) {
                    op.write("example.txt", content).join();
                    assertThat(op.read("example.txt").join()).isEqualTo(content);
                    assertThatThrownBy(() -> op.read("missing.txt").join()).hasCauseInstanceOf(OpenDALException.class);
                    assertThat(op.read("example.txt").join()).isEqualTo(content);
                }
            } else if (args[0].equals("derived")) {
                try (final AsyncOperator original = AsyncOperator.of("memory", Collections.emptyMap());
                        final AsyncOperator independent = AsyncOperator.of("memory", Collections.emptyMap());
                        final AsyncOperator duplicate = original.duplicate();
                        final AsyncOperator layered =
                                duplicate.layer(RetryLayer.builder().build());
                        final Operator blocking = layered.blocking();
                        final Operator blockingDuplicate = blocking.duplicate()) {
                    original.write("example.txt", content).join();
                    original.close();
                    independent.write("other.txt", content).join();
                    assertThat(independent.read("other.txt").join()).isEqualTo(content);
                    independent.close();
                    assertThat(duplicate.read("example.txt").join()).isEqualTo(content);
                    duplicate.close();
                    assertThat(layered.read("example.txt").join()).isEqualTo(content);
                    layered.close();
                    assertThat(blocking.read("example.txt")).isEqualTo(content);
                    blocking.close();
                    assertThat(blockingDuplicate.read("example.txt")).isEqualTo(content);
                }
            } else if (args[0].equals("streams")) {
                try (final Operator op = Operator.of("memory", Collections.emptyMap())) {
                    op.write("example.txt", content);
                    try (final InputStream reader = op.createInputStream("example.txt")) {
                        op.close();
                        final byte[] actual = new byte[content.length];
                        assertThat(reader.read(actual)).isEqualTo(content.length);
                        assertThat(actual).isEqualTo(content);
                    }
                }
                try (final Operator op = Operator.of("memory", Collections.emptyMap());
                        final OutputStream writer = op.createOutputStream("example.txt")) {
                    op.close();
                    writer.write(content);
                }
            } else if (args[0].equals("output_stream_oom")) {
                try (final Operator op = Operator.of("memory", Collections.emptyMap())) {
                    assertThatThrownBy(() -> op.createOutputStream("example.txt", Integer.MAX_VALUE))
                            .isInstanceOf(OutOfMemoryError.class);
                }
            } else if (args[0].equals("callback")) {
                try (final AsyncOperator op = AsyncOperator.of("memory", Collections.emptyMap())) {
                    op.write("example.txt", content).join();
                    op.read("example.txt")
                            .thenAccept(actual -> {
                                assertThat(actual).isEqualTo(content);
                                op.close();
                            })
                            .join();
                }
            } else if (args[0].equals("recreate")) {
                for (int round = 0; round < 3; round++) {
                    final CompletableFuture<?>[] operations = new CompletableFuture<?>[4];
                    for (int i = 0; i < operations.length; i++) {
                        operations[i] = CompletableFuture.runAsync(() -> {
                            try (final AsyncOperator op = AsyncOperator.of("memory", Collections.emptyMap())) {
                                final CompletableFuture<Void> write = op.write("example.txt", content);
                                op.close();
                                write.join();
                            }
                        });
                    }
                    CompletableFuture.allOf(operations).join();
                }
            } else {
                throw new IllegalArgumentException(args[0]);
            }
            System.out.println(OPERATORS_CLOSED);
        }
    }
}
