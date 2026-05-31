package ru.example.rx;

import ru.example.rx.scheduler.Scheduler;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.Predicate;

public class Observable<T> {
    private final ObservableOnSubscribe<T> source;

    private Observable(ObservableOnSubscribe<T> source) {
        this.source = source;
    }

    public static <T> Observable<T> create(ObservableOnSubscribe<T> source) {
        return new Observable<>(Objects.requireNonNull(source));
    }

    public Disposable subscribe(Observer<T> observer) {
        Objects.requireNonNull(observer);
        BooleanDisposable disposable = new BooleanDisposable();
        SafeEmitter<T> emitter = new SafeEmitter<>(observer, disposable);

        try {
            source.subscribe(emitter);
        } catch (Throwable t) {
            emitter.onError(t);
        }

        return disposable;
    }

    public <R> Observable<R> map(Function<? super T, ? extends R> mapper) {
        Objects.requireNonNull(mapper);
        Observable<T> upstream = this;

        return Observable.create(emitter -> upstream.subscribe(new Observer<>() {
            @Override
            public void onNext(T item) {
                if (emitter.isDisposed()) {
                    return;
                }
                try {
                    emitter.onNext(mapper.apply(item));
                } catch (Throwable t) {
                    emitter.onError(t);
                }
            }

            @Override
            public void onError(Throwable t) {
                emitter.onError(t);
            }

            @Override
            public void onComplete() {
                emitter.onComplete();
            }
        }));
    }

    public Observable<T> filter(Predicate<? super T> predicate) {
        Objects.requireNonNull(predicate);
        Observable<T> upstream = this;

        return Observable.create(emitter -> upstream.subscribe(new Observer<>() {
            @Override
            public void onNext(T item) {
                if (emitter.isDisposed()) {
                    return;
                }
                try {
                    if (predicate.test(item)) {
                        emitter.onNext(item);
                    }
                } catch (Throwable t) {
                    emitter.onError(t);
                }
            }

            @Override
            public void onError(Throwable t) {
                emitter.onError(t);
            }

            @Override
            public void onComplete() {
                emitter.onComplete();
            }
        }));
    }

    public <R> Observable<R> flatMap(Function<? super T, Observable<R>> mapper) {
        Objects.requireNonNull(mapper);
        Observable<T> upstream = this;

        return Observable.create(emitter -> {
            AtomicInteger activeSources = new AtomicInteger(1);
            AtomicBoolean terminated = new AtomicBoolean(false);

            upstream.subscribe(new Observer<>() {
                @Override
                public void onNext(T item) {
                    if (emitter.isDisposed() || terminated.get()) {
                        return;
                    }

                    Observable<R> inner;
                    try {
                        inner = Objects.requireNonNull(mapper.apply(item));
                    } catch (Throwable t) {
                        onError(t);
                        return;
                    }

                    activeSources.incrementAndGet();
                    inner.subscribe(new Observer<>() {
                        @Override
                        public void onNext(R value) {
                            if (!emitter.isDisposed() && !terminated.get()) {
                                emitter.onNext(value);
                            }
                        }

                        @Override
                        public void onError(Throwable t) {
                            Observable.this.sendErrorOnce(emitter, terminated, t);
                        }

                        @Override
                        public void onComplete() {
                            completeIfReady();
                        }
                    });
                }

                @Override
                public void onError(Throwable t) {
                    Observable.this.sendErrorOnce(emitter, terminated, t);
                }

                @Override
                public void onComplete() {
                    completeIfReady();
                }

                private void completeIfReady() {
                    if (activeSources.decrementAndGet() == 0 && terminated.compareAndSet(false, true)) {
                        emitter.onComplete();
                    }
                }
            });
        });
    }

    public Observable<T> subscribeOn(Scheduler scheduler) {
        Objects.requireNonNull(scheduler);
        Observable<T> upstream = this;

        return Observable.create(emitter -> scheduler.execute(() -> upstream.subscribe(new Observer<>() {
            @Override
            public void onNext(T item) {
                emitter.onNext(item);
            }

            @Override
            public void onError(Throwable t) {
                emitter.onError(t);
            }

            @Override
            public void onComplete() {
                emitter.onComplete();
            }
        })));
    }

    public Observable<T> observeOn(Scheduler scheduler) {
        Objects.requireNonNull(scheduler);
        Observable<T> upstream = this;

        return Observable.create(emitter -> upstream.subscribe(new Observer<>() {
            @Override
            public void onNext(T item) {
                scheduler.execute(() -> emitter.onNext(item));
            }

            @Override
            public void onError(Throwable t) {
                scheduler.execute(() -> emitter.onError(t));
            }

            @Override
            public void onComplete() {
                scheduler.execute(emitter::onComplete);
            }
        }));
    }

    private void sendErrorOnce(ObservableEmitter<?> emitter, AtomicBoolean terminated, Throwable t) {
        if (terminated.compareAndSet(false, true)) {
            emitter.onError(t);
        }
    }

    private static final class SafeEmitter<T> implements ObservableEmitter<T> {
        private final Observer<T> observer;
        private final Disposable disposable;
        private boolean done;

        private SafeEmitter(Observer<T> observer, Disposable disposable) {
            this.observer = observer;
            this.disposable = disposable;
        }

        @Override
        public void onNext(T item) {
            if (!done && !disposable.isDisposed()) {
                observer.onNext(item);
            }
        }

        @Override
        public void onError(Throwable t) {
            if (!done && !disposable.isDisposed()) {
                done = true;
                observer.onError(t);
            }
        }

        @Override
        public void onComplete() {
            if (!done && !disposable.isDisposed()) {
                done = true;
                observer.onComplete();
            }
        }

        @Override
        public boolean isDisposed() {
            return disposable.isDisposed();
        }
    }
}
