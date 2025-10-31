# Maven - Exemples Reactor (Flux / Mono)

[![Licence: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

## Description
Ce projet contient des exemples pédagogiques pour Reactor (Mono et Flux) à usage didactique. Il illustre :

- Création et transformation de `Mono` et `Flux`.
- Gestion d'erreurs non bloquantes et stratégies de secours.
- Fusion / combinaison de flux (`zip`, `merge`, `concat`, `combineLatest`).
- Différence entre Cold et Hot publishers.
- Modèles Pull (impératif) vs Push (réactif).
- Gestion des threads avec `subscribeOn` et `publishOn`.
- Exemples de backpressure.

Les exemples se trouvent dans `src/main/java/com/example/samplemain` et sont des classes Java avec une méthode `main()` pour une exécution rapide.

## Prérequis
- JDK 11 ou supérieur installé
- Maven installé
- Un IDE Java (IntelliJ IDEA recommandé)

## Arborescence importante
- `src/main/java/com/example/demo/DemoApplication.java` — point d'entrée Spring Boot (si vous lancez l'application Spring).
- `src/main/java/com/example/samplemain/` — exemples exécutables depuis `main()` :
  - `SimpleMono.java` — démonstrations autour de `Mono` (just, empty, error, map, onErrorReturn, doOn..., fromSupplier).
  - `FluxSimple.java` — `Flux.just`, `map`, `onErrorContinue`, `range`, `interval`, `zipWith`, `flatMap` vs `concatMap`.
  - `Fluxfusion.java` — `Flux.zip`, `Flux.merge`, `Flux.concat`, `Flux.combineLatest`.
  - `HotVsCold.java` — exemples de Cold vs Hot publishers (`replay`, `autoConnect`, `share`).
  - `PushvsPull.java` — exemples Pull (bloquant) vs Push (réactif non bloquant).
  - `SubscribeOnVsPublishOn.java` — démonstrations `subscribeOn` vs `publishOn`.
  - `BackPressureExemple.java`, `CustomBackPressureSubscriber.java` — exemples de backpressure.

## Compilation
Ouvrez une invite de commandes (cmd.exe) depuis le répertoire racine du projet et lancez :

```cmd
mvn clean package
```

Cela compilera le projet et produira le jar dans `target/`.

## Exécution
Plusieurs options pour exécuter les exemples :

Option A — IntelliJ (recommandé)
- Ouvrir le projet dans IntelliJ.
- Ouvrir la classe souhaitée dans `src/main/java/com/example/samplemain`.
- Cliquer sur l'icône Run à côté de la méthode `main()`.

Option B — Maven Exec depuis `cmd.exe`
- Exécuter une classe `main` spécifique. Exemple pour `FluxSimple` :

```cmd
mvn exec:java -Dexec.mainClass="com.example.samplemain.FluxSimple"
```

- Exemple pour `Fluxfusion` :

```cmd
mvn exec:java -Dexec.mainClass="com.example.samplemain.Fluxfusion"
```

Option C — Lancer le jar compilé (si vous avez packagé le projet)

```cmd
java -jar target\demo-0.0.1-SNAPSHOT.jar
```

Option D — Si vous voulez lancer l'application Spring Boot (si présente)

```cmd
mvn spring-boot:run
```

Remarque : plusieurs exemples utilisent des émissions asynchrones et des `Thread.sleep()` pour laisser le temps aux flux d'émettre. Lorsque vous lancez depuis la ligne de commande, attendez la fin des logs ou exécutez depuis IntelliJ pour une observation interactive.

## Comportement attendu / notes
- Les démonstrations impriment sur la console les étapes clés : éléments émis, transformations, erreurs, threads utilisés, etc.
- `HotVsCold` montre que chaque abonné d'un cold publisher reçoit sa propre séquence alors que le hot publisher partage l'émission entre abonnés (les nouveaux abonnés ne reçoivent pas les éléments déjà émis, sauf si `replay()` est utilisé).
- `Fluxfusion` illustre la différence entre :
  - `zip` : combinaison élément-par-élément (synchronisation).
  - `merge` : fusion concurrente (ordre non garanti).
  - `concat` : concaténation séquentielle (ordre préservé).
  - `combineLatest` : combine les dernières valeurs de chaque flux.
- `SubscribeOnVsPublishOn` met en évidence que `subscribeOn()` influence l'upstream (source + opérateurs en amont) tandis que `publishOn()` change le scheduler pour le downstream (opérateurs en aval du point d'appel).

## Dépannage rapide
- Si l'exécution s'arrête avant que tous les éléments asynchrones aient été affichés, c'est probablement parce que le thread principal se termine : exécutez depuis IntelliJ ou laissez suffisamment de temps (les exemples intègrent souvent des `Thread.sleep()`).
- Pour forcer la mise à jour des dépendances Maven :

```cmd
mvn clean package -U
```

## Contribuer
- Ajouter d'autres exemples Reactor dans `src/main/java/com/example/samplemain`.
- Ajouter des tests unitaires ou des scripts d'exécution automatisés.

## Licence
Ce projet est distribué sous la licence MIT. Voir le fichier `LICENSE` pour le texte complet.

Copyright (c) 2025 Zakaoai
