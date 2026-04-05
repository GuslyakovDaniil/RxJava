package com.example.schedulers;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public interface Scheduler {
    void execute(Runnable task);
    void shutdown();
}

// Реализация IO (Cached Pool)
class IOThreadScheduler implements Scheduler {
    private final ExecutorService executor = Executors.newCachedThreadPool();
    public void execute(Runnable task) { executor.submit(task); }
    public void shutdown() { executor.shutdown(); }
}

// Реализация Computation (Fixed Pool по числу ядер)
class ComputationScheduler implements Scheduler {
    private final ExecutorService executor = Executors.newFixedThreadPool(
            Runtime.getRuntime().availableProcessors()
    );
    public void execute(Runnable task) { executor.submit(task); }
    public void shutdown() { executor.shutdown(); }
}

// Реализация Single (Один поток)
class SingleThreadScheduler implements Scheduler {
    private final ExecutorService executor = Executors.newSingleThreadExecutor();
    public void execute(Runnable task) { executor.submit(task); }
    public void shutdown() { executor.shutdown(); }
}
