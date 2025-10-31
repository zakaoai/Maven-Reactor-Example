package com.example.samplemain;

import reactor.core.publisher.Flux;

import java.time.Duration;

public class HotVsCold {

    public static void main(String[] args) throws InterruptedException {
        System.out.println("1) Cold Publisher — chaque abonné reçoit sa propre séquence");
        coldExample();

        System.out.println("2) Hot Publisher — flux partagé entre abonnés");
        hotExample();
    }


    private static void hotExample() throws InterruptedException {
        var hot = Flux.range(1, 5)
                .delayElements(Duration.ofMillis(400))
//              .publish()
                .replay(2)        // conserve les 2 derniers éléments pour nouveaux abonnés
                .autoConnect(1) // commence à émettre dès le 1er abonné
//              .refCount(1)
//              .share()
                ;


        hot.subscribe(i -> System.out.println("Sub 1 : " + i));
        Thread.sleep(Duration.ofSeconds(2));
        hot.subscribe(i -> System.out.println("Sub 2 : " + i));
        Thread.sleep(Duration.ofSeconds(5));
    }

    private static void coldExample() throws InterruptedException {
        System.out.println("cold exemple : Each sub has its own sequence");
        var coldFlux = Flux.range(1, 10).delayElements(Duration.ofSeconds(1));
        coldFlux.subscribe(i -> System.out.println("Sub 1 : " + i));
        Thread.sleep(Duration.ofSeconds(2));
        coldFlux.subscribe(v -> System.out.println("Sub 2 : " + v));
        Thread.sleep(Duration.ofSeconds(5));
    }

}
