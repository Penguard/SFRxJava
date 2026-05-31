package ru.example.rx;

public interface ObservableEmitter<T> {
    void onNext(T item);

    void onError(Throwable t);

    void onComplete();

    boolean isDisposed();
}
