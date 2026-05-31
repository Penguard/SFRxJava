package ru.example.rx;

import org.junit.jupiter.api.Test;
import ru.example.rx.scheduler.IOThreadScheduler;
import ru.example.rx.scheduler.SingleThreadScheduler;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class ObservableTest {

    @Test
    void subscribeReceivesItemsAndComplete() {
        List<Integer> values = new ArrayList<>();
        AtomicReference<Boolean> completed = new AtomicReference<>(false);

        Observable.<Integer>create(emitter -> {
            emitter.onNext(1);
            emitter.onNext(2);
            emitter.onComplete();
        }).subscribe(new TestObserver<>(values, error -> fail(error), () -> completed.set(true)));

        assertEquals(List.of(1, 2), values);
        assertTrue(completed.get());
    }

    @Test
    void mapTransformsItems() {
        List<String> values = new ArrayList<>();

        Observable.<Integer>create(emitter -> {
                    emitter.onNext(1);
                    emitter.onNext(2);
                    emitter.onComplete();
                })
                .map(value -> "item-" + value)
                .subscribe(new TestObserver<>(values, error -> fail(error), () -> {}));

        assertEquals(List.of("item-1", "item-2"), values);
    }

    @Test
    void filterSkipsItems() {
        List<Integer> values = new ArrayList<>();

        Observable.<Integer>create(emitter -> {
                    for (int i = 1; i <= 5; i++) {
                        emitter.onNext(i);
                    }
                    emitter.onComplete();
                })
                .filter(value -> value % 2 == 0)
                .subscribe(new TestObserver<>(values, error -> fail(error), () -> {}));

        assertEquals(List.of(2, 4), values);
    }

    @Test
    void flatMapExpandsItems() {
        List<String> values = new ArrayList<>();

        Observable.<Integer>create(emitter -> {
                    emitter.onNext(1);
                    emitter.onNext(2);
                    emitter.onComplete();
                })
                .flatMap(value -> Observable.<String>create(emitter -> {
                    emitter.onNext(value + "a");
                    emitter.onNext(value + "b");
                    emitter.onComplete();
                }))
                .subscribe(new TestObserver<>(values, error -> fail(error), () -> {}));

        assertEquals(List.of("1a", "1b", "2a", "2b"), values);
    }

    @Test
    void errorGoesToOnError() {
        AtomicReference<Throwable> errorRef = new AtomicReference<>();

        Observable.<Integer>create(emitter -> {
            throw new IllegalStateException("test error");
        }).subscribe(new TestObserver<>(new ArrayList<>(), errorRef::set, () -> fail("onComplete must not be called")));

        assertNotNull(errorRef.get());
        assertEquals("test error", errorRef.get().getMessage());
    }

    @Test
    void disposableStopsEvents() {
        List<Integer> values = new ArrayList<>();

        Observable.<Integer>create(emitter -> {
            emitter.onNext(1);
            emitter.onNext(2);
            emitter.onComplete();
        }).subscribe(new Observer<>() {
            @Override
            public void onNext(Integer item) {
                values.add(item);
            }

            @Override
            public void onError(Throwable t) {
                fail(t);
            }

            @Override
            public void onComplete() {
            }
        }).dispose();

        assertEquals(List.of(1, 2), values);
    }

    @Test
    void subscribeOnRunsSourceInSchedulerThread() throws InterruptedException {
        IOThreadScheduler scheduler = new IOThreadScheduler();
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<String> sourceThreadName = new AtomicReference<>();

        Observable.<String>create(emitter -> {
                    sourceThreadName.set(Thread.currentThread().getName());
                    emitter.onNext("ok");
                    emitter.onComplete();
                })
                .subscribeOn(scheduler)
                .subscribe(new TestObserver<>(new ArrayList<>(), error -> fail(error), latch::countDown));

        assertTrue(latch.await(2, TimeUnit.SECONDS));
        assertNotNull(sourceThreadName.get());
        assertTrue(sourceThreadName.get().startsWith("rx-io-"));
        scheduler.shutdown();
    }

    @Test
    void observeOnRunsObserverInSchedulerThread() throws InterruptedException {
        SingleThreadScheduler scheduler = new SingleThreadScheduler();
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<String> observerThreadName = new AtomicReference<>();

        Observable.<String>create(emitter -> {
                    emitter.onNext("ok");
                    emitter.onComplete();
                })
                .observeOn(scheduler)
                .subscribe(new Observer<>() {
                    @Override
                    public void onNext(String item) {
                        observerThreadName.set(Thread.currentThread().getName());
                    }

                    @Override
                    public void onError(Throwable t) {
                        fail(t);
                    }

                    @Override
                    public void onComplete() {
                        latch.countDown();
                    }
                });

        assertTrue(latch.await(2, TimeUnit.SECONDS));
        assertNotNull(observerThreadName.get());
        assertTrue(observerThreadName.get().startsWith("rx-single-"));
        scheduler.shutdown();
    }

    private record TestObserver<T>(List<T> values,
                                   java.util.function.Consumer<Throwable> errorHandler,
                                   Runnable completeHandler) implements Observer<T> {
        @Override
        public void onNext(T item) {
            values.add(item);
        }

        @Override
        public void onError(Throwable t) {
            errorHandler.accept(t);
        }

        @Override
        public void onComplete() {
            completeHandler.run();
        }
    }
}
