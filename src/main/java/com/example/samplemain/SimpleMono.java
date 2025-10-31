// java
package com.example.samplemain;

import reactor.core.publisher.Mono;

public class SimpleMono {

    public static void main(String[] args) {
        System.out.println("1) Mono.just()");
        getMono();

        System.out.println("2) Mono.empty() + switchIfEmpty()");
        switchIfEmpty();

        System.out.println("3) Mono.error()");
        getError();

        System.out.println("4) fromSupplier() (lazy)");
        fromSupplier();

        System.out.println("5) map() (transformation)");
        mapOperator();

        System.out.println("6) onErrorReturn() (fallback on error)");
        fallbackOnError();

        System.out.println("7) doOn...() (effets de bord)");
        sideEffect();
    }

    // Mono.just() : création d’un Mono avec une valeur.
    private static void getMono() {
        var mono = Mono.just("Hello");
        mono.subscribe(
                v -> System.out.println("received : " + v),
                error -> System.out.println("Error: " + error.getMessage()),
                () -> System.out.println("done"));
    }

    // Mono.empty() + switchIfEmpty() : gestion des cas où aucune donnée n’est émise.
    private static void switchIfEmpty() {
        var empty = Mono.<String>empty();
        var fallback = Mono.just("Fallback");
        empty.switchIfEmpty(fallback)
                .subscribe(v -> System.out.println("Getting Value: " + v),
                        e -> System.out.println("Error: " + e.getMessage()),
                        () -> System.out.println("Completed"));
    }

    // Mono.error() : émission d’une erreur.
    private static void getError() {
        var errorMono = Mono.error(new RuntimeException("Simulated error"));
        errorMono.subscribe(
                v -> System.out.println("received : " + v),
                error -> System.out.println("Received Error: " + error.getMessage()));
    }

    // fromSupplier() : exécution paresseuse (lazy) d’une fonction.
    private static void fromSupplier() {
        var data = Mono.fromSupplier(() -> {
            System.out.println("Getting Data (supplier executed)");
            return "LazyValue";
        });
        data.subscribe(v -> System.out.println("Supplier result: " + v));
    }

    // map() : transformation de la donnée.
    private static void mapOperator() {
        var integerMono = Mono.just("42")
                .map(String::length)    // transforme String -> Integer
                .map(v -> v * 10);     // transforme Integer -> Integer * 10
        integerMono.subscribe(v -> System.out.println("Transformed value: " + v));
    }

    // onErrorReturn() : valeur de secours en cas d’erreur.
    private static void fallbackOnError() {
        Mono.just("10")
                .map(Integer::parseInt)
                .map(i -> 100 / (i - 10)) // provoque une division par zéro
                .onErrorReturn(-1)        // fallback en cas d'erreur
                .subscribe(
                        v -> System.out.println("Getting Value: " + v),
                        e -> System.out.println("error: " + e.getMessage()));
    }

    // doOn…() : effets de bord (log, debug, etc.).
    private static void sideEffect() {
        Mono.just("Hello")
                .doOnSubscribe(s -> System.out.println("someone subscribe"))
                .doOnNext(v -> System.out.println("Getting Next: " + v))
                .doOnSuccess(v -> System.out.println("Success: " + v))
                .doFinally(s -> System.out.println("Finally: " + s))
                .subscribe(v -> System.out.println("Received: " + v));
    }
}
