package com.example.samplemain;

import reactor.core.publisher.Flux;

import java.time.Duration;

public class Fluxfusion {

    public static void main(String[] args) throws InterruptedException {
        System.out.println("1) Flux.zip() : combinaison élément par élément");
        zipPattern();
        Thread.sleep(Duration.ofSeconds(2).toMillis());

        System.out.println("2) Flux.merge() : fusion parallèle (non ordonné)");
        mergePattern();
        Thread.sleep(Duration.ofSeconds(3).toMillis());

        System.out.println("3) Flux.concat() : concaténation séquentielle");
        concatPattern();
        Thread.sleep(Duration.ofSeconds(2).toMillis());

        System.out.println("4) Flux.combineLatest() : combiner les dernières valeurs");
        combineLatestPattern();
        Thread.sleep(Duration.ofSeconds(3).toMillis());
    }

    private static void zipPattern() {
        var order = Flux.just("order 1", "order 2", "order 3")
                .delayElements(Duration.ofMillis(300));

        var shipment = Flux.just("parcel 1", "parcel 2", "parcel 3")
                .delayElements(Duration.ofMillis(500));

        var padded = order.concatWith(Flux.just("order 4", "order 5"));

        Flux.zip(padded, shipment, (o, s) -> o + " -> " + s)
                .subscribe(System.out::println);
    }

    private static void mergePattern() {
        var sensor1 = Flux.interval(Duration.ofMillis(100))
                .take(6)
                .map(i -> "Capteur 1 - " + i);

        var sensor2 = Flux.interval(Duration.ofMillis(180))
                .take(6)
                .map(i -> "Capteur 2 - " + i);

        var sensor3 = Flux.interval(Duration.ofMillis(70))
                .take(6)
                .map(i -> "Capteur 3 - " + i);

        System.out.println("Merging (ordre non garanti) :");
        // merger directement les trois flux
        Flux.merge(sensor1, sensor2, sensor3)
                .subscribe(System.out::println);
    }

    private static void concatPattern() {
        var a = Flux.just("A1", "A2", "A3").delayElements(Duration.ofMillis(120));
        var b = Flux.just("B1", "B2", "B3").delayElements(Duration.ofMillis(200));
        var c = Flux.just("C1", "C2", "C3").delayElements(Duration.ofMillis(80));

        System.out.println("Concatenating (séquentiel, ordre conservé) :");
        Flux.concat(a, b, c)
                .subscribe(System.out::println);
    }

    private static void combineLatestPattern() {
        var stock = Flux.just(100, 101, 102).delayElements(Duration.ofMillis(150));
        var volume = Flux.just(200, 201, 202).delayElements(Duration.ofMillis(300));

        System.out.println("Combining Latest :");
        Flux.combineLatest(stock, volume, (s, v) -> "Stock: " + s + " Volume: " + v)
                .subscribe(System.out::println);
    }
}
