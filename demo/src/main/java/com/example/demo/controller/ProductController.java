package com.example.demo.controller;


import java.net.URI;
import com.example.demo.dto.ProductDto;
import com.example.demo.service.ProductService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@RestController
@RequestMapping("/products")
public class ProductController {

    private final ProductService service;

    public ProductController(ProductService service) {
        this.service = service;
    }

    @GetMapping
    public Flux<ProductDto> getAllProducts() {
        return service.getAllProducts();
    }

    @GetMapping("/{id}")
    public Mono<ResponseEntity<ProductDto>> getProductById(@PathVariable int id) {
        return service.getProductById(id).map(ResponseEntity::ok) // Si trouvé, retourne 200 OK avec le produit
                .defaultIfEmpty(ResponseEntity.notFound().build()); // Sinon, retourne 404 Not Found
    }

    @GetMapping("/price-range")
    public Flux<ProductDto> getProductsByPriceRange(@RequestParam double min, @RequestParam double max) {
        return service.getProductsByPriceRange(min, max);
    }

    @PostMapping
    public Mono<ResponseEntity<ProductDto>> createProduct(@RequestBody Mono<ProductDto> productDtoMono) {
        return service.createProduct(productDtoMono)
                .map(createdProduct -> ResponseEntity
                        .created(URI.create("/products/" + createdProduct.id()))
                        .body(createdProduct));
    }

}