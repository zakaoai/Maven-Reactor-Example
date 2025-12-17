package com.example.demospringwebflux.controller;

import com.example.demospringwebflux.dto.ProductDto;
import com.example.demospringwebflux.service.ProductService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Mono;

import static org.mockito.Mockito.when;

@org.springframework.boot.webflux.test.autoconfigure.WebFluxTest(ProductController.class) // Cible le contrôleur à tester
class ProductControllerTest {

    @Autowired
    private WebTestClient webTestClient; // Client de test injecté par Spring

    @MockitoBean
    private ProductService productService; // On mocke le service sous-jacent

    @Test
    void whenProductExists_thenReturns200Ok() {
        // Arrange
        ProductDto mockDto = new ProductDto(123, "Test Product", 99.99);
        // On définit le comportement du mock
        when(productService.getProductById(123)).thenReturn(Mono.just(mockDto));

        // Act & Assert
        webTestClient.get().uri("/products/123")
                .accept(MediaType.APPLICATION_JSON)
                .exchange() // Exécute la requête
                .expectStatus().isOk() // Vérifie que le statut est 200
                .expectBody(ProductDto.class)
                .isEqualTo(mockDto); // Vérifie que le corps de la réponse est correct
    }

    @Test
    void whenProductNotFound_thenReturns404NotFound() {
        // Arrange
        when(productService.getProductById(404)).thenReturn(Mono.empty());

        // Act & Assert
        webTestClient.get().uri("/products/404")
                .exchange()
                .expectStatus().isNotFound() // Vérifie que le statut est 404
                .expectBody().isEmpty(); // Le corps de la réponse doit être vide
    }

}