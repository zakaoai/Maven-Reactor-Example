package com.example.demospringwebflux.service;

import com.example.demospringwebflux.dto.ProductDto;
import com.example.demospringwebflux.model.Product;
import com.example.demospringwebflux.repository.ProductRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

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

        // Act & Assert
        StepVerifier.create(productService.getProductById(999))
                .verifyComplete(); // On vérifie que le Mono se termine sans émettre d'élément
    }
}