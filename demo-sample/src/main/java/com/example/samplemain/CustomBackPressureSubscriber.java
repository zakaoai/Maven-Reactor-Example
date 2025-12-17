package com.example.samplemain;

import org.reactivestreams.Subscription;
import reactor.core.publisher.BaseSubscriber;
import reactor.core.publisher.Flux;

public class CustomBackPressureSubscriber<T> extends BaseSubscriber<T> {

    public static void main(String[] args) {
        Flux.range(1, 100)
                .doOnRequest(i -> System.out.println("Publisher received value for " + i))
                .subscribe(new CustomBackPressureSubscriber<>());
    }

    private static final int BATCH_SIZE = 10;
    private int consumed;

    @Override
    protected void hookOnSubscribe(Subscription subscription) {
        request(BATCH_SIZE);
    }

    @Override
    protected void hookOnNext(T value) {
        System.out.println(("Processing : " + value));
        consumed++;

        if(consumed % BATCH_SIZE == 0) {
            System.out.println("Requesting next batch");
            request(BATCH_SIZE);
        }
    }
}
