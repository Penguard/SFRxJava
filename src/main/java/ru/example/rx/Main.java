package ru.example.rx;

import ru.example.rx.scheduler.IOThreadScheduler;
import ru.example.rx.scheduler.SingleThreadScheduler;

import java.util.concurrent.CountDownLatch;

public class Main {
    public static void main(String[] args) throws InterruptedException {
        IOThreadScheduler ioScheduler = new IOThreadScheduler();
        SingleThreadScheduler singleScheduler = new SingleThreadScheduler();
        CountDownLatch latch = new CountDownLatch(1);

        Observable.<Integer>create(emitter -> {
                    for (int i = 1; i <= 5; i++) {
                        emitter.onNext(i);
                    }
                    emitter.onComplete();
                })
                .subscribeOn(ioScheduler)
                .filter(value -> value % 2 != 0)
                .map(value -> "value=" + value)
                .flatMap(value -> Observable.<String>create(emitter -> {
                    emitter.onNext(value + ", thread=" + Thread.currentThread().getName());
                    emitter.onComplete();
                }))
                .observeOn(singleScheduler)
                .subscribe(new Observer<>() {
                    @Override
                    public void onNext(String item) {
                        System.out.println("onNext: " + item + ", observerThread=" + Thread.currentThread().getName());
                    }

                    @Override
                    public void onError(Throwable t) {
                        System.out.println("onError: " + t.getMessage());
                        latch.countDown();
                    }

                    @Override
                    public void onComplete() {
                        System.out.println("onComplete");
                        latch.countDown();
                    }
                });

        latch.await();
        ioScheduler.shutdown();
        singleScheduler.shutdown();
    }
}
