package edu.hse.concurrency.links;

import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.StructuredTaskScope;
import java.util.concurrent.ThreadFactory;

public class LinkCheckerImpl implements LinkChecker {

    private final PageFetcher fetcher;
    private final ThreadFactory threadFactory;

    public LinkCheckerImpl(PageFetcher fetcher) {
        this(fetcher, Thread.ofVirtual().factory());
    }

    public LinkCheckerImpl(PageFetcher fetcher, ThreadFactory threadFactory) {
        this.fetcher = Objects.requireNonNull(fetcher, "fetcher");
        this.threadFactory = Objects.requireNonNull(threadFactory, "threadFactory");
    }

    @Override
    public CheckReport check(CheckRequest request) throws InterruptedException {
        long started = System.nanoTime();
        Objects.requireNonNull(request, "request");
        checkInterrupted();
        long deadline = started + request.timeout().toNanos();
        return ScopedValue.where(CheckContext.CHECK_ID, request.checkId())
                .call(() -> traverse(request, deadline));
    }

    private CheckReport traverse(CheckRequest request, long deadline)
            throws InterruptedException {
        var results = new HashMap<URI, LinkResult>();
        var visited = new HashSet<>(request.startUris());
        List<URI> frontier = request.startUris();
        var total = new Semaphore(request.maxConcurrentRequests());
        var hosts = new HashMap<String, Semaphore>();
        int depth = 0;

        while (!frontier.isEmpty()) {
            checkInterrupted();
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) {
                return report(true, results);
            }

            var completed = new ConcurrentHashMap<URI, Outcome>();
            int currentDepth = depth;
            boolean timedOut = false;

            try (var scope = StructuredTaskScope.open(
                    StructuredTaskScope.Joiner.<Void>awaitAllSuccessfulOrThrow(),
                    config -> config.withThreadFactory(threadFactory)
                            .withTimeout(Duration.ofNanos(remaining)))) {
                for (URI uri : frontier) {
                    if (Thread.currentThread().isInterrupted()
                            || deadline - System.nanoTime() <= 0) {
                        break;
                    }
                    var host = hosts.computeIfAbsent(uri.getHost(),
                            ignored -> new Semaphore(request.maxRequestsPerHost()));
                    scope.fork(() ->
                            fetch(uri, currentDepth, deadline, host, total, completed));
                }
                scope.join();
            } catch (StructuredTaskScope.TimeoutException ignored) {
                timedOut = true;
            }

            checkInterrupted();
            completed.forEach((uri, outcome) -> results.put(uri, outcome.result()));
            if (timedOut || completed.size() != frontier.size()) {
                return report(true, results);
            }
            if (depth == request.maxDepth()) {
                break;
            }

            var next = new ArrayList<URI>();
            for (var entry : completed.entrySet()) {
                checkInterrupted();
                if (deadline - System.nanoTime() <= 0) {
                    return report(true, results);
                }
                Outcome outcome = entry.getValue();
                if (outcome.result().status() == LinkResult.Status.OK) {
                    for (URI link : outcome.page().links()) {
                        checkInterrupted();
                        if (deadline - System.nanoTime() <= 0) {
                            return report(true, results);
                        }
                        PageUris.follow(entry.getKey(), link).ifPresent(uri -> {
                            if (visited.add(uri)) {
                                next.add(uri);
                            }
                        });
                    }
                }
            }
            frontier = next;
            depth++;
        }
        return report(false, results);
    }

    private Void fetch(URI uri, int depth, long deadline,
                       Semaphore host, Semaphore total,
                       Map<URI, Outcome> completed) {
        try {
            host.acquire();
            try {
                total.acquire();
                try {
                    checkInterrupted();
                    if (deadline - System.nanoTime() <= 0) {
                        return null;
                    }

                    Page page = null;
                    LinkResult result;
                    long finished;
                    try {
                        page = fetcher.fetch(uri);
                        finished = System.nanoTime();
                        var status = page.statusCode() >= 200 && page.statusCode() < 300
                                ? LinkResult.Status.OK : LinkResult.Status.HTTP_ERROR;
                        result = new LinkResult(depth, status, page.statusCode());
                    } catch (IOException ignored) {
                        finished = System.nanoTime();
                        result = new LinkResult(depth, LinkResult.Status.IO_ERROR, null);
                    }
                    if (deadline - finished > 0) {
                        completed.put(uri, new Outcome(result, page));
                    }
                } finally {
                    total.release();
                }
            } finally {
                host.release();
            }
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
        }
        return null;
    }

    private static CheckReport report(boolean timedOut, Map<URI, LinkResult> results)
            throws InterruptedException {
        CheckReport report = new CheckReport(timedOut, results);
        checkInterrupted();
        return report;
    }

    private static void checkInterrupted() throws InterruptedException {
        if (Thread.interrupted()) {
            throw new InterruptedException();
        }
    }

    private record Outcome(LinkResult result, Page page) {
    }
}