package com.example.demospringwebflux.service;

import com.example.demospringwebflux.dto.ProductDto;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;

@Service
public class ExternalProductService {

    private static final Logger log = LoggerFactory.getLogger(ExternalProductService.class);
    private final WebClient webClient;

    public ExternalProductService(WebClient webClient) {
        this.webClient = webClient;
    }

    public Mono<ProductDto> fetchProductById(int id) {
        return this.webClient.get()
                .uri("/products/{id}", id)
                .accept(MediaType.APPLICATION_JSON)
                .retrieve() // Récupère le corps de la réponse
                .bodyToMono(ProductDto.class) // Le convertit en Mono<ProductDto>
                .doOnError(error -> log.error("Failed to fetch product with id {}: {}", id, error.getMessage()))
                .onErrorResume(e -> Mono.empty()); // En cas d'erreur (ex: 404), retourne un Mono vide
    }
}