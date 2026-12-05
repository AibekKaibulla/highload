package com.polls.api.diag;

import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordedEvent;
import jdk.jfr.consumer.RecordedFrame;
import jdk.jfr.consumer.RecordingFile;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * In-process JFR profile for the bottleneck analysis: records CPU samples, GC pauses and lock waits
 * for N seconds on the live pod and returns a summary (the runtime image is a JRE, without jcmd).
 * Overhead of JFR sampling at 20 ms is ~1 %, so it can run under load.
 */
public final class Profiler {
    private Profiler() {
    }

    public static synchronized Map<String, Object> profile(int seconds, int top) throws Exception {
        Path file = Files.createTempFile("profile", ".jfr");
        try (Recording r = new Recording()) {
            r.enable("jdk.ExecutionSample").withPeriod(Duration.ofMillis(20));
            r.enable("jdk.GarbageCollection");
            r.enable("jdk.JavaMonitorEnter").withThreshold(Duration.ofMillis(5));
            r.enable("jdk.VirtualThreadPinned").withThreshold(Duration.ofMillis(5));
            r.start();
            Thread.sleep(Math.min(120, Math.max(1, seconds)) * 1000L);
            r.stop();
            r.dump(file);
        }
        Map<String, Integer> selfTop = new HashMap<>();
        Map<String, Integer> appFrame = new HashMap<>();
        int samples = 0;
        int gcCount = 0;
        double gcPauseMs = 0;
        double gcMaxMs = 0;
        int monitorWaits = 0;
        int pinned = 0;
        for (RecordedEvent e : RecordingFile.readAllEvents(file)) {
            switch (e.getEventType().getName()) {
                case "jdk.ExecutionSample" -> {
                    samples++;
                    List<RecordedFrame> frames = e.getStackTrace() == null ? List.of() : e.getStackTrace().getFrames();
                    if (!frames.isEmpty()) selfTop.merge(name(frames.get(0)), 1, Integer::sum);
                    // first frame of our own code: "which of OUR operations burns the CPU"
                    frames.stream().filter(f -> name(f).startsWith("com.polls.")).findFirst()
                            .ifPresent(f -> appFrame.merge(name(f), 1, Integer::sum));
                }
                case "jdk.GarbageCollection" -> {
                    gcCount++;
                    double ms = e.getDuration("sumOfPauses").toNanos() / 1e6;
                    gcPauseMs += ms;
                    gcMaxMs = Math.max(gcMaxMs, ms);
                }
                case "jdk.JavaMonitorEnter" -> monitorWaits++;
                case "jdk.VirtualThreadPinned" -> pinned++;
                default -> {
                }
            }
        }
        Files.deleteIfExists(file);
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("seconds", seconds);
        out.put("cpu_samples", samples);
        out.put("top_self", topN(selfTop, samples, top));
        out.put("top_app_frames", topN(appFrame, samples, top));
        out.put("gc", Map.of("count", gcCount, "total_pause_ms", Math.round(gcPauseMs),
                "max_pause_ms", Math.round(gcMaxMs), "pause_pct", Math.round(gcPauseMs / (seconds * 10.0)) / 100.0));
        out.put("monitor_waits_over_5ms", monitorWaits);
        out.put("virtual_thread_pinned_over_5ms", pinned);
        return out;
    }

    private static String name(RecordedFrame f) {
        return f.getMethod().getType().getName() + "." + f.getMethod().getName();
    }

    private static Map<String, String> topN(Map<String, Integer> counts, int total, int n) {
        return counts.entrySet().stream()
                .sorted(Map.Entry.<String, Integer>comparingByValue().reversed())
                .limit(n)
                .collect(Collectors.toMap(Map.Entry::getKey,
                        en -> String.format("%.1f%%", 100.0 * en.getValue() / Math.max(1, total)),
                        (a, b) -> a, LinkedHashMap::new));
    }
}
