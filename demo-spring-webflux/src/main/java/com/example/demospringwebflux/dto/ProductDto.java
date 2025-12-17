package com.example.demospringwebflux.dto;

/**
 * DTO pour un produit. Utilise un record pour l'immuabilité et la concision.
 */
public record ProductDto(Integer id, String name, double price) {
}