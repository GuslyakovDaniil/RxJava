package com.example.functions;

public interface Predicate<T> {
    boolean test(T t) throws Exception;
}
