package ru.example.rx;

public interface Disposable {
    void dispose();

    boolean isDisposed();
}
