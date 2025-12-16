package com.example.demospringwebflux;

import org.springframework.beans.BeanUtils;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@Service
public class ProductService {

    private final ProductRepository repository;

    public ProductService(ProductRepository repository) {
        this.repository = repository;
    }

    public Flux<ProductDto> getAllProducts() {
        return repository.findAll().map(this::toDto);
    }

    public Mono<ProductDto> getProductById(int id) {
        return repository.findById(id).map(this::toDto);
    }

    public Flux<ProductDto> getProductsByPriceRange(double min, double max) {
        return repository.findByPriceBetween(min, max).map(this::toDto);
    }

    public Mono<ProductDto> createProduct(Mono<ProductDto> productDtoMono) {
        return productDtoMono
                .map(this::toEntity)
                .flatMap(repository::save) // flatMap car save() retourne un Mono
                .map(this::toDto);
    }

    // Méthodes de mapping
    private ProductDto toDto(Product product) {
        ProductDto dto = new ProductDto();
        BeanUtils.copyProperties(product, dto);
        return dto;
    }

    private Product toEntity(ProductDto dto) {
        Product product = new Product();
        BeanUtils.copyProperties(dto, product);
        return product;
    }
}