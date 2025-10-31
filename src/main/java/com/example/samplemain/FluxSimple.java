package com.example.samplemain;

import reactor.core.publisher.Flux;
import reactor.util.function.Tuple2;

import java.time.Duration;

public class FluxSimple {

    public static void main(String[] args) {

        System.out.println("1) Flux.just() + map() + onErrorContinue()");
        transformWithOnErrorContinue();

        System.out.println("\n2) Flux.range()");
        rangeDemo();

        System.out.println("\n3) Flux.interval()");
        intervalDemo();

        System.out.println("\n4) zipWith() (synchronisation de deux flux)");
        zipDemo();

        System.out.println("\n5) flatMap() vs concatMap()");
        flatMapVsConcatMap();

        // Laisser le temps aux flux asynchrones (interval, delayElements, etc.) de s'exécuter
        try {
            Thread.sleep(Duration.ofSeconds(10).toMillis());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    // Flux.just() + map() + onErrorContinue() : transformation avec gestion d’erreurs non bloquantes.
    private static void transformWithOnErrorContinue() {
        Flux.just(5, 2, 0, 4)
                .map(i -> 10 / i) // division par zéro possible
                .onErrorContinue((e, v) -> System.out.println("Non bloquant -> erreur " + e.getMessage() + " pour valeur " + v))
                .subscribe(v -> System.out.println("Résultat: " + v));
    }

    // Flux.range() : génération d’une séquence d’entiers.
    private static void rangeDemo() {
        Flux.range(1, 10)
                .skip(5)
                .take(3)
                .subscribe(v -> System.out.println("Range item: " + v));
    }

    // Flux.interval() : émission périodique d’éléments.
    private static void intervalDemo() {
        Flux.interval(Duration.ofSeconds(1))
                .take(5)
                .map(v -> "Item " + v)
                .subscribe(v -> System.out.println("Interval: " + v));
    }

    // zipWith() : combinaison de deux flux (synchronisation).
    private static void zipDemo() {
        var source = Flux.just("Alpha", "Beta", "Gamma", "Delta", "Epsilon");
        var interval = Flux.interval(Duration.ofSeconds(1));

        source
                .zipWith(interval)
                .map(Tuple2::getT1)
                .subscribe(v -> System.out.println("Zipped: " + v));
    }

    // flatMap() vs concatMap() : flatMap() concurrent non ordonné, concatMap() séquentiel ordonné.
    private static void flatMapVsConcatMap() {
        var users = Flux.just("User 1", "User 2", "User 3");

        var data = Flux.just("Data A", "Data B")
                .delayElements(Duration.ofSeconds(1));

        System.out.println("-- flatMap (concurrent, ordre non garanti) --");
        users.flatMap(u -> data.map(d -> u + " - " + d))
                .subscribe(System.out::println);

        // Petite pause visuelle entre les deux démonstrations
        try {
            Thread.sleep(500);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        System.out.println("-- concatMap (séquentiel, ordre conservé) --");
        users.concatMap(u -> data.map(d -> u + " - " + d))
                .subscribe(System.out::println);
    }
}
