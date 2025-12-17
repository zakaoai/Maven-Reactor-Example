package com.example.demo.controller;

import com.example.demo.dto.ProductDto;
import com.example.demo.service.ProductService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.security.autoconfigure.web.reactive.ReactiveWebSecurityAutoConfiguration;
import org.springframework.boot.webflux.test.autoconfigure.WebFluxTest;
import org.springframework.http.MediaType;
import org.springframework.security.test.context.support.WithMockUser;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Mono;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

@WebFluxTest(controllers = ProductController.class,
        excludeAutoConfiguration = { ReactiveWebSecurityAutoConfiguration.class }) // Cible le contrôleur et désactive la sécurité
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

    @Test
    @WithMockUser(username = "admin", roles = { "ADMIN" })
    void whenPostProductAsAdmin_thenReturns201Created() {
        // Arrange
        ProductDto productToCreate = new ProductDto(0, "New Product", 150.00);
        ProductDto createdProduct = new ProductDto(1, "New Product", 150.00);

        when(productService.createProduct(any())).thenReturn(Mono.just(createdProduct));

        // Act & Assert
        webTestClient
                .post().uri("/products")
                .contentType(MediaType.APPLICATION_JSON)
                .body(Mono.just(productToCreate), ProductDto.class)
                .exchange()
                .expectStatus().isCreated()
                .expectBody(ProductDto.class)
                .isEqualTo(createdProduct);
    }

}