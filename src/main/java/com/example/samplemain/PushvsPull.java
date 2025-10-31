package com.example.samplemain;

import reactor.core.publisher.Flux;

import java.time.Duration;
import java.util.List;

public class PushvsPull {
    private static final List<String> VALUES = List.of("Banana", "Apple", "Citrus", "Ananas");

    public static void main(String[] args) {
        System.out.println("🔹 Pull (style impératif) — blocking");
        usePull();

        System.out.println("\n🔹 Push (style réactif) — non bloquant, asynchrone");
        usePush();

    }

    // Pull : le consommateur demande les données une par une (bloquant).
    private static void usePull() {
        System.out.println("Démarrage Pull - demande et attente explicite");

        for (int i = 0; i < VALUES.size(); i++) {
            System.out.println("Processing Data :" + getDataBlocking(i));
        }
    }

    // Simule une opération bloquante (I/O, calcul, etc.).
    private static String getDataBlocking(int i) {
        try {
            Thread.sleep(1000);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
        return VALUES.get(i);
    }

    // Push : le producteur pousse les données vers le consommateur de façon asynchrone.
    private static  void usePush() {
        Flux<String> flux = Flux.fromIterable(VALUES)
                .delayElements(Duration.ofSeconds(1)); // émission asynchrone espacée
        System.out.println("Getting Data ");
        flux.subscribe(e -> System.out.println("Processing Data :" + e));
        System.out.println("Done");

        // Laisser le temps aux éléments asynchrones d'être traités
        try {
            Thread.sleep(Duration.ofSeconds(5));
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
    }
}
