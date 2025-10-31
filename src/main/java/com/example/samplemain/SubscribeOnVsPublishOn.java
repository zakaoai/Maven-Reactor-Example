package com.example.samplemain;

import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.time.Duration;

public class SubscribeOnVsPublishOn {

    public static void main(String[] args) throws InterruptedException {

        System.out.println("Main Thread : " + Thread.currentThread().getName());

        System.out.println("\n1) subscribeOn() demo — déplace l'upstream (source + opérateurs avant publishOn)");
        subscribeOn();
        Thread.sleep(Duration.ofSeconds(1).toMillis());

        System.out.println("\n2) publishOn() demo — change le thread à partir du point d'appel");
        publishOn();
        Thread.sleep(Duration.ofSeconds(1).toMillis());

        System.out.println("\n3) subscribeOn() + publishOn() demo — combinaison et basculements");
        subscribeAndPublish();

        // laisser le temps aux flux asynchrones de s'exécuter
        Thread.sleep(Duration.ofSeconds(5).toMillis());

    }

    // subscribeOn(Scheduler) : définit le thread utilisé pour l'ensemble du flux (upstream).
    private static void subscribeOn() {
        Mono.fromCallable(() -> {
                    System.out.println("Source Thread : " + Thread.currentThread().getName());
                    return "Hello";
                })
                .map(s -> {
                    System.out.println("Map 1 Thread : " + Thread.currentThread().getName());
                    return s + " World";
                })
                .subscribeOn(Schedulers.single())
                .map(s -> {
                    System.out.println("Map 2 Thread : " + Thread.currentThread().getName());
                    return s + " !!!";
                })
                .subscribe(v -> System.out.println("Subscriber Thread : " + Thread.currentThread().getName() + " Value : " + v));
    }


    // publishOn(Scheduler) : change le thread à partir du point où il est appelé (downstream).
    private static void publishOn() {
        Mono.fromCallable(() -> {
                    System.out.println("Source Thread : " + Thread.currentThread().getName());
                    return "Hello";
                })
                .map(s -> {
                    System.out.println("Map 1 Thread : " + Thread.currentThread().getName());
                    return s + " World";
                })
                .publishOn(Schedulers.parallel())
                .map(s -> {
                    System.out.println("Map 2 Thread : " + Thread.currentThread().getName());
                    return s + " !!!";
                })
                .subscribe(v -> System.out.println("Subscriber Thread : " + Thread.currentThread().getName() + " Value : " + v));
    }

    // combinaison : subscribeOn définit le thread de la source, publishOn change le thread à son point d'appel.
    private static void subscribeAndPublish() {
        Mono.fromCallable(() -> {
                    System.out.println("Source Thread : " + Thread.currentThread().getName());
                    return "Hello";
                })
                // pool de thread pour l'upstream
                .subscribeOn(Schedulers.boundedElastic())
                .map(s -> {
                    System.out.println("Map 1 Thread : " + Thread.currentThread().getName());
                    return s + " World";
                })
                .publishOn(Schedulers.parallel())
                .map(s -> {
                    System.out.println("Map 2 Thread : " + Thread.currentThread().getName());
                    return s + " !!!";
                })
                .publishOn(Schedulers.single())
                .map(s -> {
                    System.out.println("Map 3 Thread : " + Thread.currentThread().getName());
                    return s + " !!! single";
                })
                .subscribe(v -> System.out.println("Subscriber Thread : " + Thread.currentThread().getName() + " Value : " + v));
    }



}
