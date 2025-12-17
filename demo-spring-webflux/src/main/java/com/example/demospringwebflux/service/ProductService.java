package com.example.demospringwebflux.service;

import com.example.demospringwebflux.config.CorrelationIdFilter;
import com.example.demospringwebflux.dto.ProductDto;
import com.example.demospringwebflux.exception.ProductNotFoundException;
import com.example.demospringwebflux.exception.ProductServiceUnavailableException;
import com.example.demospringwebflux.model.Product;
import com.example.demospringwebflux.repository.ProductRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;

import java.time.Duration;
import java.util.Random;

@Service
public class ProductService {

    private static final Logger log = LoggerFactory.getLogger(ProductService.class);

    private final ProductRepository repository;

    public ProductService(ProductRepository repository) {
        this.repository = repository;
    }

    public Flux<ProductDto> getAllProducts() {
        return repository.findAll().map(this::toDto);
    }

    public Mono<ProductDto> getProductById(int id) {
        return Mono.deferContextual(contextView -> {
            String correlationId = contextView.get(CorrelationIdFilter.CORRELATION_ID_KEY);
            log.info("Fetching product id {} with correlationId: {}", id, correlationId);

            return simulateRemoteCall(id)
                    .switchIfEmpty(Mono.error(new ProductNotFoundException(id))) // Transforme un résultat vide en erreur métier
                    .map(this::toDto)
                    .doOnError(e -> log.error("Error processing product {} with correlationId {}: {}", id, correlationId, e.getMessage())) // Log l'erreur
                    .retryWhen(
                            Retry.backoff(5, Duration.ofMillis(100)) // 5 tentatives, 100ms d'attente initiale
                                    .maxBackoff(Duration.ofSeconds(3)) // Attente maximale de 3 secondes
                                    .jitter(0.2) // Ajoute un facteur aléatoire pour éviter les "tempêtes de retry"
                                    .filter(e -> e instanceof ProductServiceUnavailableException) // On ne réessaie que si le service est indisponible
                                    .doBeforeRetry(retrySignal -> log.warn("Retrying call for product id {} with correlationId {}. Attempt #{}. Cause: {}", id, correlationId, retrySignal.totalRetries() + 1, retrySignal.failure().getMessage()))
                                    .onRetryExhaustedThrow((retryBackoffSpec, retrySignal) -> retrySignal.failure()) // Propage l'erreur si on a épuisé les retries
                    )
                    .onErrorResume(ProductNotFoundException.class, e -> Mono.empty()); // Si non trouvé, retourne un Mono vide (qui deviendra un 404 dans le contrôleur)
        });
    }

    /**
     * Simule un appel à un service distant qui peut être temporairement indisponible.
     * Dans un cas réel, cela pourrait être un appel à `repository.findById(id)`.
     */
    private Mono<Product> simulateRemoteCall(int productId) {
        return Mono.defer(() -> {
            // 50% de chance de simuler une indisponibilité
            if (new Random().nextDouble() < 0.5) {
                log.warn("Simulating service unavailability for product id {}", productId);
                return Mono.error(new ProductServiceUnavailableException("Service temporairement indisponible"));
            }
            return repository.findById(productId);
        });
    }

    public Flux<ProductDto> getProductsByPriceRange(double min, double max) {
        return repository.findByPriceBetween(min, max).map(this::toDto);
    }

    @PreAuthorize("hasRole('ADMIN')")
    public Mono<ProductDto> createProduct(Mono<ProductDto> productDtoMono) {
        return productDtoMono
                .map(this::toEntity)
                .flatMap(repository::save) // flatMap car save() retourne un Mono
                .map(this::toDto);
    }

    // Méthodes de mapping
    private ProductDto toDto(Product product) {
        // Utilise le constructeur du record, car BeanUtils ne fonctionne pas avec les records immuables.
        return new ProductDto(product.id(), product.name(), product.price());
    }

    private Product toEntity(ProductDto dto) {
        return new Product(dto.id(), dto.name(), dto.price());
    }
}