# Отчет по проекту RxJava

## 1. Цель работы

Цель работы — реализовать учебную версию библиотеки RxJava с использованием основных идей реактивного программирования.

В проекте реализованы базовые компоненты реактивного потока, операторы преобразования данных, обработка ошибок, управление потоками выполнения через `Scheduler` и механизм отмены подписки через `Disposable`.

## 2. Структура проекта

```text
RxJava/
├── build.gradle
├── settings.gradle
├── README.md
└── src/
    ├── main/java/ru/example/rx/
    │   ├── Disposable.java
    │   ├── Observable.java
    │   ├── ObservableEmitter.java
    │   ├── ObservableOnSubscribe.java
    │   ├── Observer.java
    │   ├── Main.java
    │   └── scheduler/
    │       ├── Scheduler.java
    │       ├── IOThreadScheduler.java
    │       ├── ComputationScheduler.java
    │       └── SingleThreadScheduler.java
    └── test/java/ru/example/rx/
        └── ObservableTest.java
```

## 3. Архитектура системы

### Observer

Интерфейс `Observer<T>` описывает получателя событий реактивного потока.

Он содержит три метода:

```java
void onNext(T item);
void onError(Throwable t);
void onComplete();
```

`onNext` вызывается при передаче очередного элемента, `onError` — при возникновении ошибки, `onComplete` — при нормальном завершении потока.

### Observable

Класс `Observable<T>` является источником данных.

Он создается через статический метод:

```java
Observable.create(...)
```

Метод `subscribe` подключает наблюдателя к источнику. После подписки источник начинает передавать данные через `ObservableEmitter`.

### ObservableEmitter

`ObservableEmitter<T>` используется внутри источника данных.

Через него источник вызывает:

- `onNext` для передачи значения;
- `onError` для передачи ошибки;
- `onComplete` для завершения потока;
- `isDisposed` для проверки отмены подписки.

### Disposable

`Disposable` позволяет отменить подписку.

```java
void dispose();
boolean isDisposed();
```

Если подписка отменена, новые события не должны передаваться наблюдателю.

## 4. Реализованные операторы

### map

Оператор `map` преобразует каждый элемент потока.

Пример:

```java
Observable.<Integer>create(emitter -> {
    emitter.onNext(1);
    emitter.onNext(2);
    emitter.onComplete();
})
.map(value -> "item-" + value);
```

Результат:

```text
item-1
item-2
```

### filter

Оператор `filter` пропускает только те элементы, которые соответствуют условию.

Пример:

```java
.filter(value -> value % 2 == 0)
```

Такой фильтр оставляет только четные значения.

### flatMap

Оператор `flatMap` преобразует каждый элемент исходного потока в новый `Observable`, а затем передает элементы внутренних потоков дальше.

Пример:

```java
.flatMap(value -> Observable.create(emitter -> {
    emitter.onNext(value + "a");
    emitter.onNext(value + "b");
    emitter.onComplete();
}))
```

Если исходный поток содержит 1 и 2, результат будет:

```text
1a
1b
2a
2b
```

## 5. Обработка ошибок

Ошибки передаются в метод `onError`.

Если ошибка возникает внутри источника данных или внутри оператора, она перехватывается и отправляется наблюдателю.

Пример:

```java
Observable.<Integer>create(emitter -> {
    throw new IllegalStateException("test error");
})
.subscribe(...);
```

В этом случае будет вызван `onError`, а не `onComplete`.

## 6. Schedulers

`Scheduler` — это интерфейс, который отвечает за выполнение задач в определенном потоке или пуле потоков.

```java
public interface Scheduler {
    void execute(Runnable task);
}
```

В проекте реализованы три scheduler-класса.

### IOThreadScheduler

Использует `CachedThreadPool`.

Подходит для задач ввода-вывода, сетевых запросов, работы с файлами и других операций, где поток часто ожидает внешний ресурс.

### ComputationScheduler

Использует `FixedThreadPool` с количеством потоков, равным количеству доступных процессорных ядер.

Подходит для вычислительных задач, где не нужно создавать слишком много потоков.

### SingleThreadScheduler

Использует один поток.

Подходит для последовательной обработки событий, когда важен порядок выполнения.

## 7. subscribeOn и observeOn

### subscribeOn

Метод `subscribeOn` задает scheduler, в котором будет выполняться подписка и запуск источника данных.

Пример:

```java
observable.subscribeOn(new IOThreadScheduler())
```

Это означает, что источник данных начнет работу в потоке `IOThreadScheduler`.

### observeOn

Метод `observeOn` задает scheduler, в котором наблюдатель будет получать события.

Пример:

```java
observable.observeOn(new SingleThreadScheduler())
```

Это означает, что вызовы `onNext`, `onError` и `onComplete` будут переданы в выбранный scheduler.

## 8. Пример использования

Запуск демо:

```bash
gradle run
```

## 9. Тестирование

Для тестирования используется юнит-тесты.

Файл с тестами:

```text
src/test/java/ru/example/rx/ObservableTest.java
```

Проверяются следующие сценарии:

| Тест                                    | Что проверяет                             |
|-----------------------------------------|-------------------------------------------|
| subscribeReceivesItemsAndComplete       | получение элементов и завершение потока   |
| mapTransformsItems                      | работу оператора `map`                    |
| filterSkipsItems                        | работу оператора `filter`                 |
| flatMapExpandsItems                     | работу оператора `flatMap`                |
| errorGoesToOnError                      | передачу ошибки в `onError`               |
| disposableStopsEvents                   | наличие механизма отмены подписки         |
| subscribeOnRunsSourceInSchedulerThread  | выполнение источника в scheduler-потоке   |
| observeOnRunsObserverInSchedulerThread  | выполнение наблюдателя в scheduler-потоке |

Запуск тестов:

```bash
gradle test
```

## 10. Вывод

В результате работы была реализована простая реактивная библиотека, похожая на базовую часть RxJava.
Реализация поддерживает создание потоков данных, подписку наблюдателей, операторы `map`, `filter`, `flatMap`, обработку ошибок, отмену подписки и управление потоками выполнения через `Scheduler`.

