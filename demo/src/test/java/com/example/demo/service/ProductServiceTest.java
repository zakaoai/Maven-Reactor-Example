package com.example.demo.service;

import com.example.demo.config.CorrelationIdFilter;
import com.example.demo.dto.ProductDto;
import com.example.demo.model.Product;
import com.example.demo.repository.ProductRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import reactor.util.context.Context;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class ProductServiceTest {

    @Mock
    private ProductRepository productRepository;

    @InjectMocks
    private ProductService productService;

    @Test
    void getAllProducts_shouldReturnFluxOfProductDtos() {
        // Arrange
        Product product1 = new Product(1, "Product A", 10.0);
        Product product2 = new Product(2, "Product B", 20.0);
        when(productRepository.findAll()).thenReturn(Flux.just(product1, product2));

        // Act
        Flux<ProductDto> productDtoFlux = productService.getAllProducts();

        // Assert
        StepVerifier.create(productDtoFlux)
                .expectNext(new ProductDto(1, "Product A", 10.0))
                .expectNext(new ProductDto(2, "Product B", 20.0))
                .verifyComplete();
    }

    @Test
    void getProductById_whenNotFound_shouldReturnEmptyMono() {
        // Arrange
        when(productRepository.findById(any(Integer.class))).thenReturn(Mono.empty());

        // Act
        Mono<ProductDto> result = productService.getProductById(999)
                .contextWrite(Context.of(CorrelationIdFilter.CORRELATION_ID_KEY, "test-id")); // Ajoute un contexte factice

        // Assert
        StepVerifier.create(result)
                .verifyComplete(); // On vérifie que le Mono se termine sans émettre d'élément
    }

}