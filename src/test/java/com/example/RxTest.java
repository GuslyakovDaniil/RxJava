package com.example;

import com.example.core.Observer;
import com.example.schedulers.Schedulers;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

public class RxTest {

    @Test
    @DisplayName("Задание 1: Проверка базовых компонентов (onNext, onComplete)")
     void testBaseComponents() {
        List<String> results = new ArrayList<>();
        AtomicBoolean completed = new AtomicBoolean(false);

        Observable.<String>create(emitter -> {
            emitter.onNext("One");
            emitter.onNext("Two");
            emitter.onComplete();
        }).subscribe(new Observer<String>() {
            @Override public void onNext(String item) { results.add(item); }
            @Override public void onError(Throwable t) {}
            @Override public void onComplete() { completed.set(true); }
        });

        assertEquals(Arrays.asList("One", "Two"), results);
        assertTrue(completed.get());
    }

    @Test
    @DisplayName("Задание 2: Проверка операторов Map и Filter")
    void testMapAndFilter() {
        List<Integer> results = new ArrayList<>();

        Observable.<Integer>create(emitter -> {
                    emitter.onNext(1);
                    emitter.onNext(2);
                    emitter.onNext(3);
                    emitter.onNext(4);
                    emitter.onComplete();
                })
                .map(i -> i * 10)           // 10, 20, 30, 40
                .filter(i -> i > 25)        // 30, 40
                .subscribe(new Observer<Integer>() {
                    @Override public void onNext(Integer item) { results.add(item); }
                    @Override public void onError(Throwable t) {}
                    @Override public void onComplete() {}
                });

        assertEquals(Arrays.asList(30, 40), results);
    }

    @Test
    @DisplayName("Задание 3: Проверка Schedulers (IO и Single)")
    void testSchedulers() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<String> subscribeThread = new AtomicReference<>();
        AtomicReference<String> observeThread = new AtomicReference<>();

        Observable.<Integer>create(emitter -> {
                    subscribeThread.set(Thread.currentThread().getName());
                    emitter.onNext(1);
                    emitter.onComplete();
                })
                .subscribeOn(Schedulers.io())       // Выполнится в IO потоке
                .observeOn(Schedulers.single())    // Обработка в Single потоке
                .subscribe(new Observer<Integer>() {
                    @Override
                    public void onNext(Integer item) {
                        observeThread.set(Thread.currentThread().getName());
                    }
                    @Override public void onError(Throwable t) {}
                    @Override public void onComplete() { latch.countDown(); }
                });

        assertTrue(latch.await(2, TimeUnit.SECONDS));

        assertNotNull(subscribeThread.get());
        assertNotNull(observeThread.get());

        // Проверяем, что это разные потоки
        assertNotEquals(subscribeThread.get(), observeThread.get());
        // Проверяем, что IO поток содержит имя пула
        assertTrue(subscribeThread.get().toLowerCase().contains("pool") || subscribeThread.get().contains("Thread"));
    }

    @Test
    @DisplayName("Задание 4.1: Проверка FlatMap")
    void testFlatMap() {
        List<String> results = new ArrayList<>();

        Observable.<Integer>create(emitter -> {
                    emitter.onNext(1);
                    emitter.onNext(2);
                    emitter.onComplete();
                })
                .flatMap(i -> Observable.<String>create(inner -> {
                    inner.onNext(i + "a");
                    inner.onNext(i + "b");
                    inner.onComplete();
                }))
                .subscribe(new Observer<String>() {
                    @Override public void onNext(String item) { results.add(item); }
                    @Override public void onError(Throwable t) {}
                    @Override public void onComplete() {}
                });

        // Элемент 1 превратился в 1a, 1b. Элемент 2 в 2a, 2b.
        assertEquals(Arrays.asList("1a", "1b", "2a", "2b"), results);
    }

    @Test
    @DisplayName("Задание 4.2: Проверка Disposable (отмена подписки)")
    void testDisposable() {
        AtomicInteger count = new AtomicInteger(0);

        Observable.<Integer>create(emitter -> {
            emitter.onNext(1);
            emitter.dispose(); // Отменяем поток сразу после первого элемента
            emitter.onNext(2);
            emitter.onNext(3);
        }).subscribe(new Observer<Integer>() {
            @Override public void onNext(Integer item) { count.incrementAndGet(); }
            @Override public void onError(Throwable t) {}
            @Override public void onComplete() {}
        });

        // Должен прийти только 1 элемент, так как после этого вызван dispose()
        assertEquals(1, count.get());
    }

    @Test
    @DisplayName("Задание 4.3: Обработка ошибок")
    void testErrorHandling() {
        AtomicReference<Throwable> errorRef = new AtomicReference<>();
        String errorMessage = "Something went wrong!";

        Observable.<Integer>create(emitter -> {
            emitter.onNext(1);
            emitter.onError(new RuntimeException(errorMessage));
            emitter.onNext(2); // Это не должно дойти
        }).subscribe(new Observer<Integer>() {
            @Override public void onNext(Integer item) {}
            @Override public void onError(Throwable t) { errorRef.set(t); }
            @Override public void onComplete() {}
        });

        assertNotNull(errorRef.get());
        assertEquals(errorMessage, errorRef.get().getMessage());
    }

    @Test
    @DisplayName("Задание 5: Проверка Computation Scheduler")
    void testComputationScheduler() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<String> threadName = new AtomicReference<>();

        Observable.<Integer>create(emitter -> {
                    emitter.onNext(1);
                    emitter.onComplete();
                })
                .subscribeOn(Schedulers.computation())
                .subscribe(new Observer<Integer>() {
                    @Override public void onNext(Integer item) {
                        threadName.set(Thread.currentThread().getName());
                    }
                    @Override public void onError(Throwable t) {}
                    @Override public void onComplete() { latch.countDown(); }
                });

        latch.await(1, TimeUnit.SECONDS);
        assertNotNull(threadName.get());
        assertTrue(threadName.get().contains("pool"));
    }
}