package com.example.samplemain;

import reactor.core.publisher.Flux;
import reactor.util.function.Tuple2;

import java.time.Duration;

public class FluxSimple {

    public static void main(String[] args) {

        System.out.println("1) Flux.just() + map() + onErrorContinue()");
        transformWithOnErrorContinue();

        System.out.println("\n2) Flux.range()");
        rangeDemo();

        System.out.println("\n3) Flux.interval()");
        intervalDemo();

        System.out.println("\n4) zipWith() (synchronisation de deux flux)");
        zipDemo();

        System.out.println("\n5) flatMap() vs concatMap()");
        flatMapVsConcatMap();

        // Laisser le temps aux flux asynchrones (interval, delayElements, etc.) de s'exécuter
        try {
            Thread.sleep(Duration.ofSeconds(10).toMillis());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * <h1 style="color: #2E86DE;">Démontre Flux.just() avec map() et gestion d'erreurs non bloquantes via onErrorContinue()</h1>
     *
     * <p>Cette méthode illustre comment <strong style="color: #10AC84;">onErrorContinue()</strong> permet de gérer les erreurs
     * sans interrompre le flux, contrairement à <code style="color: #EE5A6F;">onErrorReturn()</code> ou <code style="color: #EE5A6F;">onErrorResume()</code>.</p>
     *
     * <h2 style="color: #FF6348;">⚙️ Fonctionnement :</h2>
     * <ul>
     *     <li>Source : <code style="color: #5F27CD;">Flux.just(5, 2, 0, 4)</code> émet 4 valeurs</li>
     *     <li>Transformation : <code style="color: #10AC84;">map(i -> 10 / i)</code> effectue une division</li>
     *     <li>Piège : La division par <strong style="color: #EE5A6F;">0</strong> génère une <code>ArithmeticException</code> ⚠️</li>
     *     <li>Gestion : <strong style="color: #26DE81;">onErrorContinue()</strong> capture l'erreur et continue avec les éléments suivants</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">📊 Séquence d'exécution :</h2>
     * <ol style="color: #4B7BEC;">
     *     <li>10 / 5 = <strong style="color: #26DE81;">2</strong> ✅ → émis</li>
     *     <li>10 / 2 = <strong style="color: #26DE81;">5</strong> ✅ → émis</li>
     *     <li>10 / 0 = <strong style="color: #EE5A6F;">ArithmeticException</strong> ❌ → erreur capturée, message affiché, flux continue</li>
     *     <li>10 / 4 = <strong style="color: #26DE81;">2</strong> ✅ → émis (le flux n'est pas interrompu!)</li>
     * </ol>
     *
     * <h2 style="color: #FF6348;">🖨️ Sortie attendue :</h2>
     * <pre style="color: #4B7BEC;">
     * Résultat: 2
     * Résultat: 5
     * Non bloquant -> erreur / by zero pour valeur 0
     * Résultat: 2
     * </pre>
     *
     * <h2 style="color: #FF6348;">💡 Cas d'usage typiques :</h2>
     * <ul>
     *     <li>Traitement par lot où quelques erreurs ne doivent pas bloquer le tout 📦</li>
     *     <li>Import de données avec validation (ignorer les lignes invalides) 📄</li>
     *     <li>APIs externes où certaines requêtes peuvent échouer 🌐</li>
     *     <li>Traitement de logs où certaines entrées sont corrompues 📝</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">⚡ Différence avec autres opérateurs d'erreur :</h2>
     * <ul>
     *     <li><strong style="color: #EE5A6F;">onErrorReturn()</strong> : Remplace l'erreur par une valeur par défaut et termine le flux 🛑</li>
     *     <li><strong style="color: #EE5A6F;">onErrorResume()</strong> : Bascule vers un flux de secours et termine le flux original 🔄</li>
     *     <li><strong style="color: #26DE81;">onErrorContinue()</strong> : Ignore l'élément en erreur et continue avec les suivants ⏭️</li>
     * </ul>
     */
    private static void transformWithOnErrorContinue() {
        Flux.just(5, 2, 0, 4)
                .map(i -> 10 / i) // division par zéro possible
                .onErrorContinue((e, v) -> System.out.println("Non bloquant -> erreur " + e.getMessage() + " pour valeur " + v))
                .subscribe(v -> System.out.println("Résultat: " + v));
    }

    /**
     * <h1 style="color: #2E86DE;">Démontre Flux.range() pour générer une séquence d'entiers</h1>
     *
     * <p>Cette méthode illustre l'utilisation de <strong style="color: #10AC84;">Flux.range()</strong> pour créer
     * un flux séquentiel d'entiers, avec des opérateurs de filtrage <code>skip()</code> et <code>take()</code>.</p>
     *
     * <h2 style="color: #FF6348;">⚙️ Fonctionnement :</h2>
     * <ul>
     *     <li><code style="color: #5F27CD;">Flux.range(1, 10)</code> : Génère les entiers de <strong>1 à 10</strong> (inclusif)</li>
     *     <li><code style="color: #FFA502;">skip(5)</code> : Ignore les <strong>5 premiers</strong> éléments (1, 2, 3, 4, 5)</li>
     *     <li><code style="color: #00D2D3;">take(3)</code> : Prend seulement les <strong>3 suivants</strong> (6, 7, 8)</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">📊 Séquence de traitement :</h2>
     * <pre style="color: #4B7BEC;">
     * Flux.range(1, 10) → [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]
     *                      └─── skip(5) ───┘
     *                                        └─ take(3) ─┘
     *
     * Résultat final : [6, 7, 8]
     * </pre>
     *
     * <h2 style="color: #FF6348;">🖨️ Sortie attendue :</h2>
     * <pre style="color: #4B7BEC;">
     * Range item: 6
     * Range item: 7
     * Range item: 8
     * </pre>
     *
     * <h2 style="color: #FF6348;">💡 Cas d'usage typiques :</h2>
     * <ul>
     *     <li>Pagination : <code>skip(page * size).take(size)</code> 📄</li>
     *     <li>Génération de séquences numériques (IDs, indices) 🔢</li>
     *     <li>Tests avec données séquentielles prédictibles 🧪</li>
     *     <li>Itération sur une plage d'entiers de manière réactive ♻️</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">🔍 Opérateurs de sélection :</h2>
     * <ul>
     *     <li><strong style="color: #FFA502;">skip(n)</strong> : Ignore les n premiers éléments ⏭️</li>
     *     <li><strong style="color: #00D2D3;">take(n)</strong> : Prend seulement les n premiers éléments ✂️</li>
     *     <li><strong style="color: #26DE81;">skipLast(n)</strong> : Ignore les n derniers éléments</li>
     *     <li><strong style="color: #5F27CD;">takeLast(n)</strong> : Prend seulement les n derniers éléments</li>
     * </ul>
     *
     * <p><strong style="color: #A5B1C2;">📝 Note :</strong> <code>Flux.range()</code> est <em>synchrone et immédiat</em>,
     * contrairement à <code>Flux.interval()</code> qui est asynchrone.</p>
     */
    private static void rangeDemo() {
        Flux.range(1, 10)
                .skip(5)
                .take(3)
                .subscribe(v -> System.out.println("Range item: " + v));
    }

    /**
     * <h1 style="color: #2E86DE;">Démontre Flux.interval() pour une émission périodique d'éléments</h1>
     *
     * <p>Cette méthode illustre <strong style="color: #C44569;">Flux.interval()</strong>, un flux asynchrone
     * qui émet des valeurs séquentielles à intervalles réguliers (comme un métronome ⏲️).</p>
     *
     * <h2 style="color: #FF6348;">⚙️ Fonctionnement :</h2>
     * <ul>
     *     <li><code style="color: #C44569;">Flux.interval(Duration.ofSeconds(1))</code> : Émet un Long toutes les <strong>1 seconde</strong></li>
     *     <li><strong style="color: #5F27CD;">Commence à 0</strong> et incrémente à chaque émission (0, 1, 2, 3, ...)</li>
     *     <li><code style="color: #00D2D3;">take(5)</code> : Limite à <strong>5 émissions</strong> puis complète le flux</li>
     *     <li><code style="color: #10AC84;">map()</code> : Transforme les Longs en Strings formatés</li>
     *     <li><strong style="color: #EE5A6F;">⚠️ Asynchrone</strong> : S'exécute sur un thread dédié (parallel scheduler)</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">⏱️ Timeline d'émission :</h2>
     * <pre style="color: #4B7BEC;">
     * t=0s    → "Item 0" ✅
     * t=1s    → "Item 1" ✅
     * t=2s    → "Item 2" ✅
     * t=3s    → "Item 3" ✅
     * t=4s    → "Item 4" ✅
     * t=5s    → Flux complète 🏁
     * </pre>
     *
     * <h2 style="color: #FF6348;">🖨️ Sortie attendue :</h2>
     * <pre style="color: #4B7BEC;">
     * Interval: Item 0
     * Interval: Item 1  (après 1s)
     * Interval: Item 2  (après 2s)
     * Interval: Item 3  (après 3s)
     * Interval: Item 4  (après 4s)
     * </pre>
     *
     * <h2 style="color: #FF6348;">💡 Cas d'usage typiques :</h2>
     * <ul>
     *     <li>Polling périodique d'une API ou base de données 🔄</li>
     *     <li>Rafraîchissement automatique de données (dashboard) 📊</li>
     *     <li>Heartbeat ou ping régulier vers un serveur 💓</li>
     *     <li>Tâches planifiées (vérification de santé, nettoyage) 🧹</li>
     *     <li>Animation ou mise à jour d'interface à intervalles réguliers 🎬</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">⚡ Variantes d'interval :</h2>
     * <ul>
     *     <li><code style="color: #C44569;">interval(Duration period)</code> : Émission régulière, première émission après period ⏰</li>
     *     <li><code style="color: #FFA502;">interval(Duration delay, Duration period)</code> : Délai initial personnalisé ⏳</li>
     * </ul>
     *
     * <p><strong style="color: #EE5A6F;">⚠️ Important :</strong> <code>interval()</code> est infini par défaut!
     * Utilisez toujours <code style="color: #00D2D3;">take(n)</code>, <code>takeUntil()</code> ou <code>timeout()</code>
     * pour éviter une exécution sans fin.</p>
     *
     * <p><strong style="color: #A5B1C2;">📝 Note :</strong> Le thread principal doit attendre (via <code>Thread.sleep()</code>)
     * pour observer les émissions, sinon il se termine avant les émissions asynchrones.</p>
     */
    private static void intervalDemo() {
        Flux.interval(Duration.ofSeconds(1))
                .take(5)
                .map(v -> "Item " + v)
                .subscribe(v -> System.out.println("Interval: " + v));
    }

    /**
     * <h1 style="color: #2E86DE;">Démontre zipWith() pour synchroniser deux flux temporellement</h1>
     *
     * <p>Cette méthode illustre <strong style="color: #10AC84;">zipWith()</strong>, un opérateur qui combine
     * deux flux élément par élément, créant des paires (Tuple2) synchronisées.</p>
     *
     * <h2 style="color: #FF6348;">⚙️ Fonctionnement :</h2>
     * <ul>
     *     <li>Flux <span style="color: #5F27CD;">source</span> : <code>Flux.just("Alpha", "Beta", "Gamma", "Delta", "Epsilon")</code> - 5 String immédiatement disponibles</li>
     *     <li>Flux <span style="color: #C44569;">interval</span> : <code>Flux.interval(Duration.ofSeconds(1))</code> - émet 0, 1, 2, 3, 4... toutes les 1 seconde ⏰</li>
     *     <li><code style="color: #10AC84;">zipWith(interval)</code> : Crée des paires <code>(String, Long)</code></li>
     *     <li><code style="color: #FFA502;">map(Tuple2::getT1)</code> : Extrait uniquement le String de chaque paire</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">🔄 Comportement de synchronisation :</h2>
     * <p>Même si <em>source</em> a tous ses éléments disponibles immédiatement, <strong style="color: #EE5A6F;">zipWith()</strong>
     * attend qu'<em>interval</em> émette avant de créer chaque paire. Le résultat : <strong>émission régulée à 1 élément/seconde</strong> 🐌</p>
     *
     * <h2 style="color: #FF6348;">⏱️ Timeline d'émission :</h2>
     * <pre style="color: #4B7BEC;">
     * t=0s    → Pas d'émission (interval démarre après 1s)
     * t=1s    → ("Alpha", 0)   → extrait → <strong>"Alpha"</strong> ✅
     * t=2s    → ("Beta", 1)    → extrait → <strong>"Beta"</strong> ✅
     * t=3s    → ("Gamma", 2)   → extrait → <strong>"Gamma"</strong> ✅
     * t=4s    → ("Delta", 3)   → extrait → <strong>"Delta"</strong> ✅
     * t=5s    → ("Epsilon", 4) → extrait → <strong>"Epsilon"</strong> ✅
     * t=6s    → Flux complète (source n'a plus d'éléments) 🏁
     * </pre>
     *
     * <h2 style="color: #FF6348;">🖨️ Sortie attendue :</h2>
     * <pre style="color: #4B7BEC;">
     * Zipped: Alpha     (après ~1s)
     * Zipped: Beta      (après ~2s)
     * Zipped: Gamma     (après ~3s)
     * Zipped: Delta     (après ~4s)
     * Zipped: Epsilon   (après ~5s)
     * </pre>
     *
     * <h2 style="color: #FF6348;">💡 Cas d'usage typiques :</h2>
     * <ul>
     *     <li><strong style="color: #26DE81;">Throttling</strong> : Ralentir un flux rapide avec un interval 🚦</li>
     *     <li>Affichage progressif d'éléments (animation de liste) 📜</li>
     *     <li>Rate limiting : Limiter le débit d'émission ⏱️</li>
     *     <li>Synchronisation de données provenant de sources différentes 🔗</li>
     *     <li>Associer des timestamps à des événements ⏰</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">⚡ Différence avec d'autres opérateurs :</h2>
     * <ul>
     *     <li><strong style="color: #10AC84;">zipWith()</strong> : Synchronisation stricte 1:1, s'arrête quand le flux le plus court complète ✋</li>
     *     <li><strong style="color: #FF9FF3;">merge()</strong> : Fusionne sans synchronisation, émet dès qu'une valeur arrive ⚡</li>
     *     <li><strong style="color: #C44569;">combineLatest()</strong> : Combine les dernières valeurs, émet à chaque changement 🔄</li>
     * </ul>
     *
     * <p><strong style="color: #A5B1C2;">📝 Note :</strong> <code>zipWith()</code> complète le flux dès que l'un des deux flux se termine.
     * Ici, <em>source</em> a 5 éléments, donc le flux complète après 5 secondes même si <em>interval</em> est infini.</p>
     */
    private static void zipDemo() {
        var source = Flux.just("Alpha", "Beta", "Gamma", "Delta", "Epsilon");
        var interval = Flux.interval(Duration.ofSeconds(1));

        source
                .zipWith(interval)
                .map(Tuple2::getT1)
                .subscribe(v -> System.out.println("Zipped: " + v));
    }

    /**
     * <h1 style="color: #2E86DE;">Démontre la différence entre flatMap() et concatMap()</h1>
     *
     * <p>Cette méthode compare deux opérateurs de transformation qui appliquent une fonction retournant un Flux,
     * mais avec des comportements radicalement différents concernant l'ordre et le parallélisme.</p>
     *
     * <h2 style="color: #FF6348;">📦 Configuration du scénario :</h2>
     * <ul>
     *     <li>Flux <span style="color: #5F27CD;">users</span> : <code>Flux.just("User 1", "User 2", "User 3")</code> - 3 utilisateurs</li>
     *     <li>Flux <span style="color: #00D2D3;">data</span> : <code>Flux.just("Data A", "Data B").delayElements(1s)</code> - 2 données avec délai</li>
     *     <li>Chaque user génère 2 combinaisons : <code>"User X - Data Y"</code></li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">🔀 flatMap() - Traitement concurrent (non ordonné)</h2>
     *
     * <h3 style="color: #FF9FF3;">⚙️ Comportement :</h3>
     * <ul>
     *     <li><strong style="color: #26DE81;">Parallèle</strong> : Tous les flux internes s'exécutent simultanément ⚡</li>
     *     <li><strong style="color: #EE5A6F;">Ordre NON garanti</strong> : Les résultats arrivent dans l'ordre de complétion ❌</li>
     *     <li><strong style="color: #C44569;">Entrelacement possible</strong> : Les émissions de différents users se mélangent 🔀</li>
     *     <li>Performance : Plus rapide car concurrent 🚀</li>
     * </ul>
     *
     * <h3 style="color: #FF9FF3;">⏱️ Timeline approximative :</h3>
     * <pre style="color: #4B7BEC;">
     * t=0s     → Démarre 3 flux internes en parallèle
     * t=1s     → "User 1 - Data A", "User 2 - Data A", "User 3 - Data A" (ordre variable) 🔀
     * t=2s     → "User 1 - Data B", "User 2 - Data B", "User 3 - Data B" (ordre variable) 🔀
     *
     * Durée totale : ~2 secondes ⚡
     * </pre>
     *
     * <h3 style="color: #FF9FF3;">🖨️ Sortie possible (ordre NON déterministe) :</h3>
     * <pre style="color: #4B7BEC;">
     * User 2 - Data A
     * User 1 - Data A
     * User 3 - Data A
     * User 1 - Data B
     * User 3 - Data B
     * User 2 - Data B
     * </pre>
     *
     * <h2 style="color: #FF6348;">🔗 concatMap() - Traitement séquentiel (ordonné)</h2>
     *
     * <h3 style="color: #10AC84;">⚙️ Comportement :</h3>
     * <ul>
     *     <li><strong style="color: #EE5A6F;">Séquentiel</strong> : Chaque flux interne attend la complétion du précédent ⏳</li>
     *     <li><strong style="color: #26DE81;">Ordre GARANTI</strong> : Les résultats suivent strictement l'ordre de la source ✅</li>
     *     <li><strong style="color: #5F27CD;">Pas d'entrelacement</strong> : User 1 termine complètement avant User 2 📋</li>
     *     <li>Performance : Plus lent car séquentiel 🐌</li>
     * </ul>
     *
     * <h3 style="color: #10AC84;">⏱️ Timeline stricte :</h3>
     * <pre style="color: #4B7BEC;">
     * t=0s     → Démarre flux de User 1 uniquement
     * t=1s     → "User 1 - Data A" ✅
     * t=2s     → "User 1 - Data B" ✅ → User 1 terminé, démarre User 2
     * t=3s     → "User 2 - Data A" ✅
     * t=4s     → "User 2 - Data B" ✅ → User 2 terminé, démarre User 3
     * t=5s     → "User 3 - Data A" ✅
     * t=6s     → "User 3 - Data B" ✅ → Flux complète
     *
     * Durée totale : ~6 secondes 🐌
     * </pre>
     *
     * <h3 style="color: #10AC84;">🖨️ Sortie garantie (ordre déterministe) :</h3>
     * <pre style="color: #4B7BEC;">
     * User 1 - Data A
     * User 1 - Data B
     * User 2 - Data A
     * User 2 - Data B
     * User 3 - Data A
     * User 3 - Data B
     * </pre>
     *
     * <h2 style="color: #FF6348;">📊 Tableau comparatif :</h2>
     * <table border="1" style="border-collapse: collapse;">
     *     <tr style="background-color: #F8F9FA;">
     *         <th>Critère</th>
     *         <th><span style="color: #FF9FF3;">flatMap()</span></th>
     *         <th><span style="color: #10AC84;">concatMap()</span></th>
     *     </tr>
     *     <tr>
     *         <td><strong>Ordre</strong></td>
     *         <td><span style="color: #EE5A6F;">❌ Non garanti</span></td>
     *         <td><span style="color: #26DE81;">✅ Garanti</span></td>
     *     </tr>
     *     <tr>
     *         <td><strong>Parallélisme</strong></td>
     *         <td><span style="color: #26DE81;">✅ Concurrent</span></td>
     *         <td><span style="color: #EE5A6F;">❌ Séquentiel</span></td>
     *     </tr>
     *     <tr>
     *         <td><strong>Performance</strong></td>
     *         <td><span style="color: #26DE81;">⚡ Rapide</span></td>
     *         <td><span style="color: #EE5A6F;">🐌 Lent</span></td>
     *     </tr>
     *     <tr>
     *         <td><strong>Entrelacement</strong></td>
     *         <td><span style="color: #26DE81;">✅ Possible</span></td>
     *         <td><span style="color: #EE5A6F;">❌ Impossible</span></td>
     *     </tr>
     * </table>
     *
     * <h2 style="color: #FF6348;">💡 Quand utiliser quoi ?</h2>
     *
     * <h3 style="color: #FF9FF3;">Utilisez flatMap() quand :</h3>
     * <ul>
     *     <li>L'ordre n'est pas important 🔀</li>
     *     <li>Vous voulez maximiser la performance ⚡</li>
     *     <li>Requêtes API parallèles (recherche, appels REST) 🌐</li>
     *     <li>Traitement indépendant de données 📊</li>
     * </ul>
     *
     * <h3 style="color: #10AC84;">Utilisez concatMap() quand :</h3>
     * <ul>
     *     <li>L'ordre est critique ✅</li>
     *     <li>Les opérations sont dépendantes (transaction séquentielle) 📋</li>
     *     <li>Écriture en base de données où l'ordre compte 💾</li>
     *     <li>Traitement de workflow avec étapes ordonnées 🔄</li>
     * </ul>
     *
     * <p><strong style="color: #A5B1C2;">📝 Note :</strong> Il existe aussi <code style="color: #C44569;">flatMapSequential()</code>
     * qui combine les avantages : exécution parallèle mais réordonnancement des résultats pour préserver l'ordre source.</p>
     */
    private static void flatMapVsConcatMap() {
        var users = Flux.just("User 1", "User 2", "User 3");

        var data = Flux.just("Data A", "Data B")
                .delayElements(Duration.ofSeconds(1));

        System.out.println("-- flatMap (concurrent, ordre non garanti) --");
        users.flatMap(u -> data.map(d -> u + " - " + d))
                .subscribe(System.out::println);

        // Petite pause visuelle entre les deux démonstrations
        try {
            Thread.sleep(500);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        System.out.println("-- concatMap (séquentiel, ordre conservé) --");
        users.concatMap(u -> data.map(d -> u + " - " + d))
                .subscribe(System.out::println);
    }
}
