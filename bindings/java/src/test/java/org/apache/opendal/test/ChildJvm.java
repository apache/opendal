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
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

final class ChildJvm {
    private static final int PROBE_TIMEOUT_SECONDS = 60;
    private static final int EXIT_TIMEOUT_SECONDS = 15;
    private static final int CLEANUP_TIMEOUT_SECONDS = 5;
    private static final int MAX_OUTPUT_CHARS = 64 * 1024;

    private ChildJvm() {}

    static void assertExits(
            Class<?> application, List<String> arguments, String completionMarker, String... forbiddenOutput)
            throws Exception {
        final String executable = System.getProperty("os.name").startsWith("Windows") ? "java.exe" : "java";
        final Path java = Paths.get(System.getProperty("java.home"), "bin", executable);
        final List<String> command = new ArrayList<>(Arrays.asList(
                java.toString(),
                "-Xcheck:jni",
                "-Djava.library.path=" + System.getProperty("java.library.path"),
                "-cp",
                System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")),
                application.getName()));
        command.addAll(arguments);
        final String probe = application.getName() + arguments;
        final Process process =
                new ProcessBuilder(command).redirectErrorStream(true).start();
        // Allow time for JVM startup and JNI library loading before timing JVM exit.
        final long probeDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(PROBE_TIMEOUT_SECONDS);
        final CompletableFuture<Long> markerObserved = new CompletableFuture<>();
        final StringBuffer output = new StringBuffer();
        final FutureTask<Set<String>> readOutput = new FutureTask<>(() ->
                captureOutput(process.getInputStream(), output, completionMarker, markerObserved, forbiddenOutput));

        final boolean probeFinished;
        final boolean exited;
        try {
            process.getOutputStream().close();
            // Drain the pipe while the child runs so its diagnostics cannot block it.
            final Thread reader = new Thread(readOutput, "child-jvm-output");
            reader.setDaemon(true);
            reader.start();
            final Long markerTime = waitForMarker(markerObserved, probeDeadline);
            probeFinished = markerTime != null && probeDeadline - markerTime >= 0;
            if (probeFinished) {
                final long exitWait = markerTime + TimeUnit.SECONDS.toNanos(EXIT_TIMEOUT_SECONDS) - System.nanoTime();
                exited = exitWait > 0 && process.waitFor(exitWait, TimeUnit.NANOSECONDS);
            } else {
                exited = false;
            }
        } finally {
            if (process.isAlive()) {
                process.destroyForcibly();
                assertThat(process.waitFor(CLEANUP_TIMEOUT_SECONDS, TimeUnit.SECONDS))
                        .as("Could not terminate the child JVM for %s%n%s", probe, output)
                        .isTrue();
            }
        }
        final Set<String> matchedOutput;
        try {
            matchedOutput = readOutput.get(CLEANUP_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (ExecutionException | TimeoutException e) {
            throw new AssertionError(String.format("Could not collect child JVM output for %s%n%s", probe, output), e);
        }
        final String diagnostics = matchedOutput.isEmpty()
                ? output.toString()
                : "Unexpected child JVM output: " + matchedOutput + System.lineSeparator() + output;
        assertThat(probeFinished)
                .as(
                        "%s must print %s within %s seconds%n%s",
                        probe, completionMarker, PROBE_TIMEOUT_SECONDS, diagnostics)
                .isTrue();
        assertThat(exited)
                .as(
                        "%s must exit within %s seconds of %s%n%s",
                        probe, EXIT_TIMEOUT_SECONDS, completionMarker, diagnostics)
                .isTrue();
        assertThat(process.exitValue())
                .as("Child JVM exit status for %s%n%s", probe, diagnostics)
                .isZero();
        assertThat(matchedOutput)
                .as("Child JVM output for %s%n%s", probe, diagnostics)
                .isEmpty();
    }

    private static Long waitForMarker(CompletableFuture<Long> markerObserved, long deadline)
            throws InterruptedException, ExecutionException {
        try {
            return markerObserved.get(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
        } catch (TimeoutException e) {
            return null;
        }
    }

    private static Set<String> captureOutput(
            InputStream input,
            StringBuffer output,
            String completionMarker,
            CompletableFuture<Long> markerObserved,
            String[] forbiddenOutput)
            throws IOException {
        int overlap = completionMarker.length() - 1;
        for (String text : forbiddenOutput) {
            overlap = Math.max(overlap, text.length() - 1);
        }
        final Set<String> matchedOutput = new LinkedHashSet<>();
        try (final Reader reader = new InputStreamReader(input, StandardCharsets.UTF_8)) {
            final char[] chunk = new char[4096];
            int count;
            while ((count = reader.read(chunk)) != -1) {
                // Check across read boundaries, before old diagnostics leave the tail.
                final int searchStart = Math.max(0, output.length() - overlap);
                output.append(chunk, 0, count);
                if (!markerObserved.isDone() && output.indexOf(completionMarker, searchStart) >= 0) {
                    markerObserved.complete(System.nanoTime());
                }
                for (String text : forbiddenOutput) {
                    if (output.indexOf(text, searchStart) >= 0) {
                        matchedOutput.add(text);
                    }
                }
                if (output.length() > MAX_OUTPUT_CHARS) {
                    output.delete(0, output.length() - MAX_OUTPUT_CHARS);
                }
            }
        } finally {
            markerObserved.complete(null);
        }
        return matchedOutput;
    }
}
