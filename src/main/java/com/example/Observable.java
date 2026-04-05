package com.example;

import com.example.core.Disposable;
import com.example.core.Emitter;
import com.example.core.Observer;
import com.example.functions.Function;
import com.example.functions.Predicate;
import com.example.schedulers.Scheduler;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Основной класс библиотеки RxJava (аналог Observable).
 * Реализует паттерн Наблюдатель и предоставляет Fluent API для цепочек операторов.
 */
public abstract class Observable<T> {

    /**
     * Абстрактный метод подписки, который реализуется каждым конкретным оператором.
     */
    public abstract void subscribe(Observer<T> observer);

    // ==========================================
    // СТАТИЧЕСКИЕ МЕТОДЫ СОЗДАНИЯ
    // ==========================================

    /**
     * Создает новый Observable из пользовательского источника данных.
     */
    public static <T> Observable<T> create(ObservableOnSubscribe<T> source) {
        return new Observable<T>() {
            @Override
            public void subscribe(Observer<T> observer) {
                EmitterImpl<T> emitter = new EmitterImpl<>(observer);
                try {
                    source.subscribe(emitter);
                } catch (Exception e) {
                    emitter.onError(e);
                }
            }
        };
    }

    /**
     * Функциональный интерфейс для метода create.
     */
    public interface ObservableOnSubscribe<T> {
        void subscribe(Emitter<T> emitter) throws Exception;
    }

    // ==========================================
    // ОПЕРАТОРЫ ПРЕОБРАЗОВАНИЯ (Задание 2 и 4)
    // ==========================================

    /**
     * Преобразует каждый элемент типа T в тип R.
     */
    public <R> Observable<R> map(Function<T, R> mapper) {
        return new Observable<R>() {
            @Override
            public void subscribe(Observer<R> observer) {
                Observable.this.subscribe(new Observer<T>() {
                    @Override
                    public void onNext(T item) {
                        try {
                            R result = mapper.apply(item);
                            observer.onNext(result);
                        } catch (Exception e) {
                            observer.onError(e);
                        }
                    }

                    @Override
                    public void onError(Throwable t) {
                        observer.onError(t);
                    }

                    @Override
                    public void onComplete() {
                        observer.onComplete();
                    }
                });
            }
        };
    }

    /**
     * Отфильтровывает элементы, не подходящие под условие.
     */
    public Observable<T> filter(Predicate<T> predicate) {
        return new Observable<T>() {
            @Override
            public void subscribe(Observer<T> observer) {
                Observable.this.subscribe(new Observer<T>() {
                    @Override
                    public void onNext(T item) {
                        try {
                            if (predicate.test(item)) {
                                observer.onNext(item);
                            }
                        } catch (Exception e) {
                            observer.onError(e);
                        }
                    }

                    @Override
                    public void onError(Throwable t) {
                        observer.onError(t);
                    }

                    @Override
                    public void onComplete() {
                        observer.onComplete();
                    }
                });
            }
        };
    }

    /**
     * Преобразует элемент в новый Observable и "сплющивает" его в текущий поток.
     */
    public <R> Observable<R> flatMap(Function<T, Observable<R>> mapper) {
        return new Observable<R>() {
            @Override
            public void subscribe(Observer<R> observer) {
                Observable.this.subscribe(new Observer<T>() {
                    @Override
                    public void onNext(T item) {
                        try {
                            Observable<R> innerObservable = mapper.apply(item);
                            innerObservable.subscribe(new Observer<R>() {
                                @Override
                                public void onNext(R r) {
                                    observer.onNext(r);
                                }

                                @Override
                                public void onError(Throwable t) {
                                    observer.onError(t);
                                }

                                @Override
                                public void onComplete() {
                                    // Для простоты реализации считаем завершение по основному потоку
                                }
                            });
                        } catch (Exception e) {
                            observer.onError(e);
                        }
                    }

                    @Override
                    public void onError(Throwable t) {
                        observer.onError(t);
                    }

                    @Override
                    public void onComplete() {
                        observer.onComplete();
                    }
                });
            }
        };
    }

    // ==========================================
    // УПРАВЛЕНИЕ ПОТОКАМИ (Задание 3)
    // ==========================================

    /**
     * Указывает Scheduler, на котором будет выполнена подписка (запуск источника).
     */
    public Observable<T> subscribeOn(Scheduler scheduler) {
        return new Observable<T>() {
            @Override
            public void subscribe(Observer<T> observer) {
                scheduler.execute(() -> Observable.this.subscribe(observer));
            }
        };
    }

    /**
     * Указывает Scheduler, на котором будут выполняться методы наблюдателя (обработка данных).
     */
    public Observable<T> observeOn(Scheduler scheduler) {
        return new Observable<T>() {
            @Override
            public void subscribe(Observer<T> observer) {
                Observable.this.subscribe(new Observer<T>() {
                    @Override
                    public void onNext(T item) {
                        scheduler.execute(() -> observer.onNext(item));
                    }

                    @Override
                    public void onError(Throwable t) {
                        scheduler.execute(() -> observer.onError(t));
                    }

                    @Override
                    public void onComplete() {
                        scheduler.execute(() -> observer.onComplete());
                    }
                });
            }
        };
    }

    // ==========================================
    // ВНУТРЕННИЕ ВСПОМОГАТЕЛЬНЫЕ КЛАССЫ
    // ==========================================

    /**
     * Реализация Emitter, которая связывает источник данных с наблюдателем
     * и поддерживает механизм отмены (Disposable).
     */
    private static class EmitterImpl<T> implements Emitter<T>, Disposable {
        private final Observer<T> actual;
        private final AtomicBoolean isDisposed = new AtomicBoolean(false);

        EmitterImpl(Observer<T> actual) {
            this.actual = actual;
        }

        @Override
        public void onNext(T value) {
            if (!isDisposed.get()) {
                if (value == null) {
                    onError(new NullPointerException("onNext called with null."));
                } else {
                    actual.onNext(value);
                }
            }
        }

        @Override
        public void onError(Throwable error) {
            if (isDisposed.compareAndSet(false, true)) {
                actual.onError(error);
            }
        }

        @Override
        public void onComplete() {
            if (isDisposed.compareAndSet(false, true)) {
                actual.onComplete();
            }
        }

        @Override
        public void dispose() {
            isDisposed.set(true);
        }

        @Override
        public boolean isDisposed() {
            return isDisposed.get();
        }
    }
}