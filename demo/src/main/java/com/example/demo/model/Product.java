package com.example.demo.model;

import org.springframework.data.annotation.Id;
import org.springframework.data.relational.core.mapping.Table;

/**
 * Entité représentant un produit dans la base de données.
 * Utilise un record pour l'immuabilité.
 */
@Table("PRODUCT")
public record Product(
        @Id Integer id,
        String name,
        double price) {
}