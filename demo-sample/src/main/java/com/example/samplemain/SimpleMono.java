// java
package com.example.samplemain;

import reactor.core.publisher.Mono;

public class SimpleMono {

    public static void main(String[] args) {
        System.out.println("1) Mono.just()");
        getMono();

        System.out.println("2) Mono.empty() + switchIfEmpty()");
        switchIfEmpty();

        System.out.println("3) Mono.error()");
        getError();

        System.out.println("4) fromSupplier() (lazy)");
        fromSupplier();

        System.out.println("5) map() (transformation)");
        mapOperator();

        System.out.println("6) onErrorReturn() (fallback on error)");
        fallbackOnError();

        System.out.println("7) doOn...() (effets de bord)");
        sideEffect();
    }

    /**
     * <h1 style="color: #2E86DE;">Démontre Mono.just() - Création d'un Mono avec une valeur</h1>
     *
     * <p>Cette méthode illustre la création la plus basique d'un <strong style="color: #10AC84;">Mono</strong>,
     * le type réactif représentant <strong style="color: #5F27CD;">0 ou 1 élément</strong>. Elle montre également
     * les trois callbacks de subscription : succès, erreur et complétion.</p>
     *
     * <h2 style="color: #FF6348;">⚙️ Fonctionnement :</h2>
     * <ul>
     *     <li><code style="color: #10AC84;">Mono.just("Hello")</code> : Crée un Mono contenant la valeur <strong>"Hello"</strong></li>
     *     <li><code style="color: #26DE81;">subscribe()</code> : Active le flux avec 3 callbacks :</li>
     *     <ul>
     *         <li><span style="color: #26DE81;">onNext</span> : Appelé quand une valeur est émise ✅</li>
     *         <li><span style="color: #EE5A6F;">onError</span> : Appelé en cas d'erreur ❌</li>
     *         <li><span style="color: #4B7BEC;">onComplete</span> : Appelé quand le flux se termine 🏁</li>
     *     </ul>
     * </ul>
     *
     * <h2 style="color: #FF6348;">📊 Séquence d'exécution :</h2>
     * <pre style="color: #4B7BEC;">
     * 1. Création du Mono avec "Hello"
     * 2. Appel subscribe()
     * 3. onNext → "received : Hello" ✅
     * 4. onComplete → "done" 🏁
     * (onError n'est jamais appelé car pas d'erreur)
     * </pre>
     *
     * <h2 style="color: #FF6348;">🖨️ Sortie attendue :</h2>
     * <pre style="color: #4B7BEC;">
     * received : Hello
     * done
     * </pre>
     *
     * <h2 style="color: #FF6348;">💡 Cas d'usage typiques :</h2>
     * <ul>
     *     <li>Valeur immédiatement disponible (cache, constante) 💾</li>
     *     <li>Résultat d'une opération synchrone simple 🔄</li>
     *     <li>Tests unitaires avec données fixes 🧪</li>
     *     <li>Valeurs par défaut ou configurations 📋</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">🔍 Anatomie du Mono :</h2>
     * <p><strong style="color: #10AC84;">Mono</strong> = "0 ou 1 élément" ⚡</p>
     * <ul>
     *     <li>Peut émettre <strong style="color: #26DE81;">UNE valeur</strong> puis compléter ✅</li>
     *     <li>Peut émettre <strong style="color: #EE5A6F;">UNE erreur</strong> ❌</li>
     *     <li>Peut <strong style="color: #4B7BEC;">compléter vide</strong> (aucune valeur) ⭕</li>
     * </ul>
     *
     * <p><strong style="color: #A5B1C2;">📝 Note :</strong> <code>just()</code> est <em>eager</em> (évaluation immédiate).
     * La valeur est capturée au moment de la création du Mono, pas à l'abonnement.</p>
     */
    private static void getMono() {
        var mono = Mono.just("Hello");
        mono.subscribe(
                v -> System.out.println("received : " + v),
                error -> System.out.println("Error: " + error.getMessage()),
                () -> System.out.println("done"));
    }

    /**
     * <h1 style="color: #2E86DE;">Démontre Mono.empty() + switchIfEmpty() - Gestion des cas vides</h1>
     *
     * <p>Cette méthode illustre comment gérer les Monos qui ne produisent aucune valeur en basculant
     * automatiquement vers un <strong style="color: #FFA502;">Mono de secours (fallback)</strong>.</p>
     *
     * <h2 style="color: #FF6348;">⚙️ Fonctionnement :</h2>
     * <ul>
     *     <li><code style="color: #EE5A6F;">Mono.&lt;String&gt;empty()</code> : Crée un Mono qui complète immédiatement <strong>sans émettre de valeur</strong> ⭕</li>
     *     <li><code style="color: #FFA502;">Mono.just("Fallback")</code> : Mono de secours contenant "Fallback"</li>
     *     <li><code style="color: #26DE81;">switchIfEmpty(fallback)</code> : Si le Mono source est vide, bascule vers le fallback 🔄</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">📊 Séquence d'exécution :</h2>
     * <pre style="color: #4B7BEC;">
     * 1. empty complète sans émettre de valeur ⭕
     * 2. switchIfEmpty() détecte l'absence de valeur
     * 3. Bascule vers fallback ("Fallback") 🔄
     * 4. onNext → "Getting Value: Fallback" ✅
     * 5. onComplete → "Completed" 🏁
     * </pre>
     *
     * <h2 style="color: #FF6348;">🖨️ Sortie attendue :</h2>
     * <pre style="color: #4B7BEC;">
     * Getting Value: Fallback
     * Completed
     * </pre>
     *
     * <h2 style="color: #FF6348;">💡 Cas d'usage typiques :</h2>
     * <ul>
     *     <li><strong>Cache miss</strong> : Chercher en cache, si vide → charger depuis DB 🗄️</li>
     *     <li><strong>Recherche</strong> : Chercher par ID, si absent → valeur par défaut 🔍</li>
     *     <li><strong>API optionnelle</strong> : Appel API qui peut ne rien retourner 🌐</li>
     *     <li><strong>Configuration</strong> : Valeur custom ou fallback sur valeur par défaut ⚙️</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">🔍 Opérateurs similaires :</h2>
     * <ul>
     *     <li><strong style="color: #26DE81;">switchIfEmpty()</strong> : Bascule vers un autre Mono si vide 🔄</li>
     *     <li><strong style="color: #FFA502;">defaultIfEmpty(value)</strong> : Émet une valeur par défaut si vide (pas un Mono) 📦</li>
     *     <li><strong style="color: #5F27CD;">repeatWhenEmpty()</strong> : Réessaie jusqu'à obtenir une valeur ♻️</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">📖 Analogie :</h2>
     * <p style="color: #4B7BEC;">C'est comme un <strong style="color: #FFA502;">distributeur automatique</strong> 🏧 :
     * Si le produit sélectionné est en rupture de stock (empty), le distributeur propose automatiquement
     * un produit de remplacement similaire (fallback).</p>
     *
     * <p><strong style="color: #A5B1C2;">📝 Note :</strong> Si le Mono source émettait une valeur,
     * le fallback ne serait jamais utilisé. Essayez avec <code>Mono.just("Original")</code> pour voir !</p>
     */
    private static void switchIfEmpty() {
        var empty = Mono.<String>empty();
        var fallback = Mono.just("Fallback");
        empty.switchIfEmpty(fallback)
                .subscribe(v -> System.out.println("Getting Value: " + v),
                        e -> System.out.println("Error: " + e.getMessage()),
                        () -> System.out.println("Completed"));
    }

    /**
     * <h1 style="color: #2E86DE;">Démontre Mono.error() - Émission d'une erreur</h1>
     *
     * <p>Cette méthode illustre comment créer un <strong style="color: #EE5A6F;">Mono qui émet immédiatement une erreur</strong>,
     * sans produire de valeur. Utile pour simuler des erreurs ou propager des exceptions de manière réactive.</p>
     *
     * <h2 style="color: #FF6348;">⚙️ Fonctionnement :</h2>
     * <ul>
     *     <li><code style="color: #EE5A6F;">Mono.error(new RuntimeException("Simulated error"))</code> : Crée un Mono qui émettra l'exception ❌</li>
     *     <li>Lors du <code>subscribe()</code>, le callback <strong style="color: #EE5A6F;">onError</strong> est appelé</li>
     *     <li>Le callback <code>onNext</code> n'est jamais appelé (pas de valeur émise) 🚫</li>
     *     <li>Le callback <code>onComplete</code> n'est jamais appelé (l'erreur termine le flux) ⛔</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">📊 Séquence d'exécution :</h2>
     * <pre style="color: #4B7BEC;">
     * 1. Création du Mono.error()
     * 2. Appel subscribe()
     * 3. onError → "Received Error: Simulated error" ❌
     * (onNext et onComplete ne sont jamais appelés)
     * </pre>
     *
     * <h2 style="color: #FF6348;">🖨️ Sortie attendue :</h2>
     * <pre style="color: #4B7BEC;">
     * Received Error: Simulated error
     * </pre>
     *
     * <h2 style="color: #FF6348;">💡 Cas d'usage typiques :</h2>
     * <ul>
     *     <li><strong>Validation</strong> : Retourner immédiatement une erreur si les paramètres sont invalides ⚠️</li>
     *     <li><strong>Court-circuit</strong> : Arrêter le traitement dès détection d'un problème 🛑</li>
     *     <li><strong>Tests</strong> : Simuler des erreurs pour tester la gestion d'exceptions 🧪</li>
     *     <li><strong>Propagation d'erreur</strong> : Transformer une exception en Mono.error() 🔄</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">🔍 Gestion d'erreur en mode réactif :</h2>
     * <p>Contrairement à l'impératif où on utilise <code>try/catch</code>, en réactif on gère les erreurs via des opérateurs :</p>
     * <ul>
     *     <li><strong style="color: #FFA502;">onErrorReturn(value)</strong> : Remplace l'erreur par une valeur par défaut 🔄</li>
     *     <li><strong style="color: #26DE81;">onErrorResume(fallback)</strong> : Bascule vers un Mono de secours 🔄</li>
     *     <li><strong style="color: #5F27CD;">onErrorContinue()</strong> : Continue le flux en ignorant l'erreur ⏭️</li>
     *     <li><strong style="color: #00D2D3;">onErrorMap()</strong> : Transforme l'exception en une autre 🔀</li>
     *     <li><strong style="color: #C44569;">retry()</strong> : Réessaie automatiquement en cas d'erreur ♻️</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">📖 Exemple de transformation d'exception :</h2>
     * <pre style="color: #26DE81;">
     * Mono.error(new IllegalArgumentException("Invalid input"))
     *     .onErrorReturn("Default value")
     *     .subscribe(v -> System.out.println("Received: " + v));
     *
     * // Sortie : Received: Default value
     * </pre>
     *
     * <p><strong style="color: #A5B1C2;">📝 Note :</strong> Dans un pipeline réactif, une erreur non gérée
     * termine le flux et peut propager jusqu'à l'abonné. Toujours prévoir une stratégie de gestion d'erreur !</p>
     *
     * @see #fallbackOnError() Exemple de gestion d'erreur avec onErrorReturn()
     */
    private static void getError() {
        var errorMono = Mono.error(new RuntimeException("Simulated error"));
        errorMono.subscribe(
                v -> System.out.println("received : " + v),
                error -> System.out.println("Received Error: " + error.getMessage()));
    }

    /**
     * <h1 style="color: #2E86DE;">Démontre fromSupplier() - Exécution paresseuse (lazy) d'une fonction</h1>
     *
     * <p>Cette méthode illustre la différence entre <strong style="color: #10AC84;">Mono.just()</strong> (eager, évaluation immédiate)
     * et <strong style="color: #C44569;">Mono.fromSupplier()</strong> (lazy, évaluation différée à l'abonnement).</p>
     *
     * <h2 style="color: #FF6348;">⚙️ Fonctionnement :</h2>
     * <ul>
     *     <li><code style="color: #C44569;">Mono.fromSupplier(() -> {...})</code> : La lambda n'est <strong>PAS exécutée immédiatement</strong> ⏸️</li>
     *     <li>La fonction <code>Supplier</code> est exécutée <strong style="color: #26DE81;">UNIQUEMENT lors du subscribe()</strong> ⚡</li>
     *     <li>À chaque nouvel abonnement, le Supplier est ré-exécuté (cold) ♻️</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">📊 Séquence d'exécution :</h2>
     * <pre style="color: #4B7BEC;">
     * 1. Création du Mono → <strong style="color: #C44569;">Supplier NON exécuté</strong> ⏸️
     * 2. Appel subscribe() → <strong style="color: #26DE81;">Supplier EXÉCUTÉ</strong> ⚡
     *    → Affiche "Getting Data (supplier executed)"
     *    → Retourne "LazyValue"
     * 3. onNext → "Supplier result: LazyValue" ✅
     * </pre>
     *
     * <h2 style="color: #FF6348;">🖨️ Sortie attendue :</h2>
     * <pre style="color: #4B7BEC;">
     * Getting Data (supplier executed)
     * Supplier result: LazyValue
     * </pre>
     *
     * <h2 style="color: #FF6348;">⚡ Différence EAGER vs LAZY :</h2>
     *
     * <h3 style="color: #EE5A6F;">❌ EAGER (Mono.just) :</h3>
     * <pre style="color: #EE5A6F;">
     * System.out.println("Getting Data");
     * var mono = Mono.just(expensiveOperation()); // ⚠️ EXÉCUTÉ IMMÉDIATEMENT!
     * // ... (peut-être qu'on ne s'abonne jamais)
     * mono.subscribe(v -> System.out.println(v));
     *
     * // Problème : expensiveOperation() est appelée même si on ne subscribe() pas !
     * </pre>
     *
     * <h3 style="color: #26DE81;">✅ LAZY (Mono.fromSupplier) :</h3>
     * <pre style="color: #26DE81;">
     * var mono = Mono.fromSupplier(() -> {
     *     System.out.println("Getting Data");
     *     return expensiveOperation(); // ✅ EXÉCUTÉ SEULEMENT au subscribe()
     * });
     * // ... (rien n'est encore exécuté)
     * mono.subscribe(v -> System.out.println(v)); // 👈 Ici seulement !
     *
     * // Avantage : expensiveOperation() est appelée UNIQUEMENT si nécessaire
     * </pre>
     *
     * <h2 style="color: #FF6348;">💡 Cas d'usage typiques :</h2>
     * <ul>
     *     <li><strong>Opérations coûteuses</strong> : Calculs lourds, I/O (ne les faire que si nécessaire) 💰</li>
     *     <li><strong>Accès base de données</strong> : Query exécutée seulement à l'abonnement 🗄️</li>
     *     <li><strong>Appels réseau</strong> : HTTP request différée jusqu'au subscribe() 🌐</li>
     *     <li><strong>Génération de timestamp</strong> : Date actuelle au moment de l'abonnement, pas de la création ⏰</li>
     *     <li><strong>Valeurs dynamiques</strong> : Recalculées à chaque abonnement 🔄</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">🔍 Autres constructeurs lazy :</h2>
     * <ul>
     *     <li><strong style="color: #C44569;">Mono.fromSupplier()</strong> : Fonction synchrone sans arguments 📦</li>
     *     <li><strong style="color: #5F27CD;">Mono.fromCallable()</strong> : Fonction synchrone pouvant throw une exception ⚠️</li>
     *     <li><strong style="color: #FFA502;">Mono.defer()</strong> : Fonction retournant un Mono complet 🔄</li>
     *     <li><strong style="color: #00D2D3;">Mono.fromFuture()</strong> : Conversion d'un CompletableFuture ⚡</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">📖 Analogie :</h2>
     * <p style="color: #4B7BEC;"><strong style="color: #10AC84;">Mono.just()</strong> est comme une <strong style="color: #EE5A6F;">pizza toute faite</strong> 🍕 :
     * Elle est préparée immédiatement, même si personne ne la mange.</p>
     * <p style="color: #4B7BEC;"><strong style="color: #C44569;">Mono.fromSupplier()</strong> est comme une <strong style="color: #26DE81;">commande à la carte</strong> 📝 :
     * La pizza n'est préparée que quand quelqu'un commande (subscribe).</p>
     *
     * <p><strong style="color: #A5B1C2;">📝 Note :</strong> Si plusieurs abonnés subscribe() au même Mono.fromSupplier(),
     * le Supplier sera exécuté plusieurs fois (cold publisher). Pour partager le résultat, utilisez <code>.cache()</code>.</p>
     */
    private static void fromSupplier() {
        var data = Mono.fromSupplier(() -> {
            System.out.println("Getting Data (supplier executed)");
            return "LazyValue";
        });
        data.subscribe(v -> System.out.println("Supplier result: " + v));
    }

    /**
     * <h1 style="color: #2E86DE;">Démontre map() - Transformation de la donnée</h1>
     *
     * <p>Cette méthode illustre l'opérateur <strong style="color: #10AC84;">map()</strong> qui permet de transformer
     * la valeur émise par un Mono en une autre valeur via une fonction de mapping. Les transformations peuvent être chaînées.</p>
     *
     * <h2 style="color: #FF6348;">⚙️ Fonctionnement :</h2>
     * <ul>
     *     <li><code style="color: #5F27CD;">Mono.just("42")</code> : Crée un Mono avec la String "42"</li>
     *     <li><code style="color: #10AC84;">map(String::length)</code> : Transforme "42" → <strong>2</strong> (longueur de la String) 🔄</li>
     *     <li><code style="color: #FFA502;">map(v -> v * 10)</code> : Transforme 2 → <strong>20</strong> (multiplication) ✖️</li>
     *     <li>Les transformations sont appliquées séquentiellement 📋</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">📊 Séquence d'exécution :</h2>
     * <pre style="color: #4B7BEC;">
     * 1. Mono émet "42" (String)
     * 2. Premier map : "42" → 2 (String::length)
     * 3. Deuxième map : 2 → 20 (v * 10)
     * 4. onNext → "Transformed value: 20" ✅
     * </pre>
     *
     * <h2 style="color: #FF6348;">🖨️ Sortie attendue :</h2>
     * <pre style="color: #4B7BEC;">
     * Transformed value: 20
     * </pre>
     *
     * <h2 style="color: #FF6348;">💡 Cas d'usage typiques :</h2>
     * <ul>
     *     <li><strong>Conversion de types</strong> : String → Integer, DTO → Entity 🔄</li>
     *     <li><strong>Extraction de propriétés</strong> : User → User.getName() 📦</li>
     *     <li><strong>Calculs</strong> : Prix HT → Prix TTC (ajouter TVA) 💰</li>
     *     <li><strong>Formatage</strong> : Timestamp → Date formatée 📅</li>
     *     <li><strong>Enrichissement</strong> : Ajouter des métadonnées 📝</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">🔍 Transformations synchrones vs asynchrones :</h2>
     *
     * <h3 style="color: #10AC84;">map() - Transformation synchrone (1 → 1) :</h3>
     * <pre style="color: #10AC84;">
     * Mono.just("hello")
     *     .map(String::toUpperCase) // Transformation immédiate
     *     → "HELLO"
     * </pre>
     *
     * <h3 style="color: #C44569;">flatMap() - Transformation asynchrone (1 → Mono) :</h3>
     * <pre style="color: #C44569;">
     * Mono.just("userId123")
     *     .flatMap(id -> userRepository.findById(id)) // Retourne un Mono
     *     → Mono&lt;User&gt;
     * </pre>
     *
     * <h2 style="color: #FF6348;">📖 Exemple de chaînage complexe :</h2>
     * <pre style="color: #26DE81;">
     * Mono.just("  Hello World  ")
     *     .map(String::trim)          // "Hello World"
     *     .map(String::toLowerCase)   // "hello world"
     *     .map(s -> s.split(" "))     // ["hello", "world"]
     *     .map(arr -> arr[0])         // "hello"
     *     .map(String::length)        // 5
     *     .subscribe(len -> System.out.println("Length: " + len));
     *
     * // Sortie : Length: 5
     * </pre>
     *
     * <h2 style="color: #FF6348;">⚡ Opérateurs de transformation similaires :</h2>
     * <ul>
     *     <li><strong style="color: #10AC84;">map()</strong> : Transformation synchrone 1:1 🔄</li>
     *     <li><strong style="color: #C44569;">flatMap()</strong> : Transformation asynchrone retournant un Mono ⚡</li>
     *     <li><strong style="color: #FFA502;">cast()</strong> : Cast vers un type spécifique 🎭</li>
     *     <li><strong style="color: #5F27CD;">handle()</strong> : Transformation avec possibilité de filtrer 🔧</li>
     *     <li><strong style="color: #00D2D3;">transform()</strong> : Applique une fonction de transformation de Mono 🔀</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">📖 Analogie :</h2>
     * <p style="color: #4B7BEC;"><code>map()</code> est comme une <strong style="color: #10AC84;">chaîne de montage</strong> 🏭 :
     * Chaque station (map) transforme le produit et le passe à la station suivante. L'objet est transformé étape par étape
     * jusqu'au résultat final.</p>
     *
     * <p><strong style="color: #A5B1C2;">📝 Note :</strong> Si la fonction de map throw une exception,
     * le Mono émettra une erreur. Utilisez <code>onErrorReturn()</code> ou <code>onErrorResume()</code> pour gérer ça.</p>
     *
     * @see #fallbackOnError() Exemple de gestion d'erreur dans une transformation
     */
    private static void mapOperator() {
        var integerMono = Mono.just("42")
                .map(String::length)    // transforme String -> Integer
                .map(v -> v * 10);     // transforme Integer -> Integer * 10
        integerMono.subscribe(v -> System.out.println("Transformed value: " + v));
    }

    /**
     * <h1 style="color: #2E86DE;">Démontre onErrorReturn() - Valeur de secours en cas d'erreur</h1>
     *
     * <p>Cette méthode illustre <strong style="color: #FFA502;">onErrorReturn()</strong>, un opérateur de gestion d'erreur
     * qui remplace une exception par une valeur de fallback, permettant au flux de compléter normalement.</p>
     *
     * <h2 style="color: #FF6348;">⚙️ Fonctionnement :</h2>
     * <ul>
     *     <li><code style="color: #5F27CD;">Mono.just("10")</code> : Émet la String "10"</li>
     *     <li><code style="color: #10AC84;">map(Integer::parseInt)</code> : Convertit "10" → <strong>10</strong> (Integer)</li>
     *     <li><code style="color: #EE5A6F;">map(i -> 100 / (i - 10))</code> : Calcule 100 / (10 - 10) = <strong>100 / 0</strong> ⚠️ → <strong>ArithmeticException</strong> ❌</li>
     *     <li><code style="color: #FFA502;">onErrorReturn(-1)</code> : Capture l'exception et retourne <strong>-1</strong> à la place ✅</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">📊 Séquence d'exécution :</h2>
     * <pre style="color: #4B7BEC;">
     * 1. Mono émet "10"
     * 2. Premier map : "10" → 10 (Integer)
     * 3. Deuxième map : 100 / (10 - 10) → Division par zéro ! ❌
     * 4. onErrorReturn() intercepte l'erreur → Retourne -1 ✅
     * 5. onNext → "Getting Value: -1"
     * 6. Flux complète normalement 🏁
     * (onError n'est jamais appelé car l'erreur a été remplacée)
     * </pre>
     *
     * <h2 style="color: #FF6348;">🖨️ Sortie attendue :</h2>
     * <pre style="color: #4B7BEC;">
     * Getting Value: -1
     * </pre>
     *
     * <h2 style="color: #FF6348;">💡 Cas d'usage typiques :</h2>
     * <ul>
     *     <li><strong>Valeurs par défaut</strong> : Si erreur → retourner 0, "", null, etc. 📦</li>
     *     <li><strong>Données optionnelles</strong> : API échoue → retourner objet vide 🌐</li>
     *     <li><strong>Calculs sécurisés</strong> : Division par zéro → retourner -1 ou NaN 🧮</li>
     *     <li><strong>Cache miss</strong> : Erreur de cache → valeur par défaut 💾</li>
     *     <li><strong>Graceful degradation</strong> : Service indisponible → fonctionnalité limitée ⚙️</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">🔍 Stratégies de gestion d'erreur :</h2>
     *
     * <h3 style="color: #FFA502;">1️⃣ onErrorReturn(value) - Valeur statique :</h3>
     * <pre style="color: #FFA502;">
     * Mono.error(new RuntimeException("Oops"))
     *     .onErrorReturn("Default")
     *     → Émet "Default" et complète ✅
     * </pre>
     *
     * <h3 style="color: #26DE81;">2️⃣ onErrorResume(fallback) - Mono de secours :</h3>
     * <pre style="color: #26DE81;">
     * Mono.error(new RuntimeException("Oops"))
     *     .onErrorResume(e -> Mono.just("Fallback from " + e.getMessage()))
     *     → Émet "Fallback from Oops" et complète ✅
     * </pre>
     *
     * <h3 style="color: #5F27CD;">3️⃣ onErrorContinue() - Ignore et continue :</h3>
     * <pre style="color: #5F27CD;">
     * Flux.just(1, 0, 3)
     *     .map(i -> 10 / i) // Erreur sur 0
     *     .onErrorContinue((e, v) -> System.out.println("Skipping " + v))
     *     → Émet 10, skip 0, émet 3 ✅
     * </pre>
     *
     * <h3 style="color: #C44569;">4️⃣ onErrorMap() - Transforme l'exception :</h3>
     * <pre style="color: #C44569;">
     * Mono.error(new IllegalArgumentException("Bad input"))
     *     .onErrorMap(e -> new CustomException("Wrapped: " + e.getMessage()))
     *     → Émet CustomException ❌
     * </pre>
     *
     * <h3 style="color: #00D2D3;">5️⃣ retry() - Réessaie automatiquement :</h3>
     * <pre style="color: #00D2D3;">
     * unstableMono()
     *     .retry(3) // Réessaie jusqu'à 3 fois
     *     .onErrorReturn("Failed after retries")
     *     → Réessaie puis retourne fallback ♻️
     * </pre>
     *
     * <h2 style="color: #FF6348;">📖 Analogie :</h2>
     * <p style="color: #4B7BEC;"><code>onErrorReturn()</code> est comme un <strong style="color: #FFA502;">airbag de voiture</strong> 🚗💨 :
     * En cas d'accident (erreur), au lieu que tout explose, l'airbag se déploie (valeur de fallback) pour limiter les dégâts.
     * Le système reste fonctionnel avec un mode dégradé.</p>
     *
     * <p><strong style="color: #A5B1C2;">📝 Note :</strong> <code>onErrorReturn()</code> termine toujours le flux avec succès.
     * Si vous voulez propager l'erreur après traitement, utilisez <code>doOnError()</code> + <code>onErrorResume()</code>.</p>
     */
    private static void fallbackOnError() {
        Mono.just("10")
                .map(Integer::parseInt)
                .map(i -> 100 / (i - 10)) // provoque une division par zéro
                .onErrorReturn(-1)        // fallback en cas d'erreur
                .subscribe(
                        v -> System.out.println("Getting Value: " + v),
                        e -> System.out.println("error: " + e.getMessage()));
    }

    /**
     * <h1 style="color: #2E86DE;">Démontre doOn...() - Effets de bord (side effects) pour logging et debug</h1>
     *
     * <p>Cette méthode illustre les opérateurs <strong style="color: #4B7BEC;">doOn...()</strong> qui permettent d'exécuter
     * des actions sans modifier le flux. Parfaits pour le logging, le debug, les métriques ou la notification.</p>
     *
     * <h2 style="color: #FF6348;">⚙️ Fonctionnement :</h2>
     * <ul>
     *     <li><code style="color: #5F27CD;">doOnSubscribe()</code> : Exécuté quand quelqu'un s'abonne 📡</li>
     *     <li><code style="color: #10AC84;">doOnNext()</code> : Exécuté à chaque valeur émise (avant l'abonné) 📦</li>
     *     <li><code style="color: #26DE81;">doOnSuccess()</code> : Exécuté quand le Mono complète avec succès ✅</li>
     *     <li><code style="color: #4B7BEC;">doFinally()</code> : Exécuté dans TOUS les cas (succès, erreur, annulation) 🏁</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">📊 Séquence d'exécution :</h2>
     * <pre style="color: #4B7BEC;">
     * 1. subscribe() appelé
     *    → doOnSubscribe : "someone subscribe" 📡
     * 2. Mono émet "Hello"
     *    → doOnNext : "Getting Next: Hello" 📦
     * 3. Valeur reçue par l'abonné
     *    → subscribe() callback : "Received: Hello" 👤
     * 4. Mono complète avec succès
     *    → doOnSuccess : "Success: Hello" ✅
     * 5. Flux termine
     *    → doFinally : "Finally: onComplete" 🏁
     * </pre>
     *
     * <h2 style="color: #FF6348;">🖨️ Sortie attendue :</h2>
     * <pre style="color: #4B7BEC;">
     * someone subscribe
     * Getting Next: Hello
     * Received: Hello
     * Success: Hello
     * Finally: onComplete
     * </pre>
     *
     * <h2 style="color: #FF6348;">💡 Cas d'usage typiques :</h2>
     * <ul>
     *     <li><strong>Logging</strong> : Tracer le flux des données 📝</li>
     *     <li><strong>Debug</strong> : Observer les valeurs intermédiaires 🐛</li>
     *     <li><strong>Métriques</strong> : Compter les éléments, mesurer le temps ⏱️</li>
     *     <li><strong>Notifications</strong> : Envoyer des alertes sur certains événements 🔔</li>
     *     <li><strong>Cleanup</strong> : Libérer des ressources dans doFinally() 🧹</li>
     *     <li><strong>Audit</strong> : Enregistrer les actions utilisateur 📊</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">🔍 Famille complète des doOn...() :</h2>
     *
     * <h3 style="color: #5F27CD;">Lifecycle hooks :</h3>
     * <ul>
     *     <li><strong style="color: #5F27CD;">doOnSubscribe()</strong> : Lors de l'abonnement 📡</li>
     *     <li><strong style="color: #10AC84;">doOnNext()</strong> : À chaque valeur émise 📦</li>
     *     <li><strong style="color: #EE5A6F;">doOnError()</strong> : En cas d'erreur ❌</li>
     *     <li><strong style="color: #26DE81;">doOnSuccess()</strong> : Succès (Mono uniquement) ✅</li>
     *     <li><strong style="color: #FFA502;">doOnComplete()</strong> : Quand le flux complète (Flux) 🏁</li>
     *     <li><strong style="color: #00D2D3;">doOnCancel()</strong> : Si l'abonné annule 🚫</li>
     *     <li><strong style="color: #4B7BEC;">doFinally()</strong> : Dans TOUS les cas 🔄</li>
     * </ul>
     *
     * <h3 style="color: #C44569;">Request/Demand hooks :</h3>
     * <ul>
     *     <li><strong style="color: #C44569;">doOnRequest()</strong> : Quand l'abonné demande des éléments (backpressure) 📥</li>
     *     <li><strong style="color: #FFA502;">doOnDiscard()</strong> : Quand un élément est abandonné 🗑️</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">📖 Exemple de debugging complet :</h2>
     * <pre style="color: #26DE81;">
     * Mono.just("data")
     *     .doOnSubscribe(s -> log.info("📡 Subscribed"))
     *     .map(String::toUpperCase)
     *     .doOnNext(v -> log.info("📦 Transformed: {}", v))
     *     .flatMap(v -> externalService.call(v))
     *     .doOnSuccess(v -> log.info("✅ Success: {}", v))
     *     .doOnError(e -> log.error("❌ Error: {}", e.getMessage()))
     *     .doFinally(signal -> log.info("🏁 Completed with signal: {}", signal))
     *     .subscribe();
     * </pre>
     *
     * <h2 style="color: #FF6348;">⚡ doFinally() vs doOnSuccess/Error/Complete :</h2>
     * <table border="1" style="border-collapse: collapse;">
     *     <tr style="background-color: #F8F9FA;">
     *         <th>Scénario</th>
     *         <th>doOnSuccess</th>
     *         <th>doOnError</th>
     *         <th>doOnCancel</th>
     *         <th><strong>doFinally</strong></th>
     *     </tr>
     *     <tr>
     *         <td>Succès</td>
     *         <td><span style="color: #26DE81;">✅ Appelé</span></td>
     *         <td>❌</td>
     *         <td>❌</td>
     *         <td><span style="color: #4B7BEC;">✅ Appelé</span></td>
     *     </tr>
     *     <tr>
     *         <td>Erreur</td>
     *         <td>❌</td>
     *         <td><span style="color: #EE5A6F;">✅ Appelé</span></td>
     *         <td>❌</td>
     *         <td><span style="color: #4B7BEC;">✅ Appelé</span></td>
     *     </tr>
     *     <tr>
     *         <td>Annulation</td>
     *         <td>❌</td>
     *         <td>❌</td>
     *         <td><span style="color: #00D2D3;">✅ Appelé</span></td>
     *         <td><span style="color: #4B7BEC;">✅ Appelé</span></td>
     *     </tr>
     * </table>
     *
     * <h2 style="color: #FF6348;">📖 Analogie :</h2>
     * <p style="color: #4B7BEC;">Les <code>doOn...()</code> sont comme des <strong style="color: #4B7BEC;">caméras de surveillance</strong> 📹
     * dans une usine : elles observent et enregistrent ce qui se passe sans modifier le processus de production.
     * Si la chaîne fonctionne ou tombe en panne, les caméras capturent tout !</p>
     *
     * <p><strong style="color: #A5B1C2;">📝 Note :</strong> Les <code>doOn...()</code> ne doivent PAS modifier l'état du flux
     * (pas de map, filter, etc.). Ils sont uniquement pour des <em>side effects</em> (effets de bord) comme le logging.</p>
     */
    private static void sideEffect() {
        Mono.just("Hello")
                .doOnSubscribe(s -> System.out.println("someone subscribe"))
                .doOnNext(v -> System.out.println("Getting Next: " + v))
                .doOnSuccess(v -> System.out.println("Success: " + v))
                .doFinally(s -> System.out.println("Finally: " + s))
                .subscribe(v -> System.out.println("Received: " + v));
    }
}
