package com.example.demospringwebflux.controller;

import com.example.demospringwebflux.dto.ProductDto;
import com.example.demospringwebflux.service.ExternalProductService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

@RestController
@RequestMapping("/external/products")
public class ExternalApiController {

    private final ExternalProductService externalProductService;

    public ExternalApiController(ExternalProductService externalProductService) {
        this.externalProductService = externalProductService;
    }

    @GetMapping("/{id}")
    public Mono<ResponseEntity<ProductDto>> getProductFromExternal(@PathVariable int id) {
        return externalProductService.fetchProductById(id)
                .map(ResponseEntity::ok)
                .defaultIfEmpty(ResponseEntity.notFound().build());
    }
}