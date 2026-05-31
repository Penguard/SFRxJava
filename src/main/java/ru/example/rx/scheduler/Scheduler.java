package ru.example.rx.scheduler;

public interface Scheduler {
    void execute(Runnable task);

    default void shutdown() {
    }
}
