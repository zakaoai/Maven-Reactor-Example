package com.example.samplemain;

import reactor.core.publisher.BufferOverflowStrategy;
import reactor.core.publisher.Flux;
import reactor.core.scheduler.Schedulers;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

public class BackPressureExemple {

    public static void main(String[] args) throws InterruptedException {

        String[] strategy = {"BUFFER", "DROP", "ERROR", "LATEST"};

        for (String s : strategy) {

            var  consumed = new AtomicInteger();
            var dropped = new AtomicInteger();

            var sem = new CountDownLatch(1);

            System.out.println("Strategy : " + s);
            var producer = fastProducer(40)
                    .log();

            var withBackPressure = switch (s) {
                case "BUFFER" -> producer.onBackpressureBuffer(5, droppedItem -> {
                    System.out.println("Dropped " + droppedItem);
                    dropped.incrementAndGet();

                }, BufferOverflowStrategy.DROP_OLDEST);
                case "DROP" -> producer.onBackpressureDrop( droppedItem -> {
                    System.out.println("Dropped " + droppedItem);
                    dropped.incrementAndGet();

                });
                case "ERROR" -> producer.onBackpressureError();
                case "LATEST" -> producer.onBackpressureLatest();
                default -> producer;
            };

            withBackPressure.publishOn(Schedulers.single(), 1)
                    .doOnNext(i -> {
                        slowProcess(100);
                        int c = consumed.incrementAndGet();

                        System.out.println("Producer : " + i);
                    })
                    .doOnError( e -> System.out.println("Error : " + e.getMessage()))
                    .doFinally( signal -> {
                        System.out.println("Finally " + signal);
                        System.out.println("Total Consumed " + consumed.get());
                        System.out.println("Total Dropped " + dropped.get());
                        sem.countDown();
                    })
                    .subscribe();

            sem.await();
        }


    }

    private static void slowProcess(int millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
    }

    public static Flux<Integer> fastProducer(int count) {
        return Flux.<Integer>create(s -> {
            for (int i = 1; i <= count; i++) {
                System.out.println("Producing " + i);
                s.next(i);
            }
            s.complete();


        }).subscribeOn(Schedulers.parallel());
    }
}
