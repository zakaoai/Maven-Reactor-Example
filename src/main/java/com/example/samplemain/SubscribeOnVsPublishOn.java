package com.example.samplemain;

import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.time.Duration;

public class SubscribeOnVsPublishOn {

    public static void main(String[] args) throws InterruptedException {

        System.out.println("Main Thread : " + Thread.currentThread().getName());

        System.out.println("\n1) subscribeOn() demo — déplace l'upstream (source + opérateurs avant publishOn)");
        subscribeOn();
        Thread.sleep(Duration.ofSeconds(1).toMillis());

        System.out.println("\n2) publishOn() demo — change le thread à partir du point d'appel");
        publishOn();
        Thread.sleep(Duration.ofSeconds(1).toMillis());

        System.out.println("\n3) subscribeOn() + publishOn() demo — combinaison et basculements");
        subscribeAndPublish();

        // laisser le temps aux flux asynchrones de s'exécuter
        Thread.sleep(Duration.ofSeconds(5).toMillis());

    }

    // subscribeOn(Scheduler) : définit le thread utilisé pour l'ensemble du flux (upstream).
    /**
     * <h1 style="color: #2E86DE;">Démontre subscribeOn() - Définit le thread pour l'UPSTREAM (source + opérateurs en amont)</h1>
     *
     * <p>Cette méthode illustre <strong style="color: #5F27CD;">subscribeOn()</strong>, un opérateur qui contrôle
     * le thread d'exécution de la <em>source</em> et de tous les opérateurs situés <strong>AVANT</strong> un éventuel
     * <code>publishOn()</code>. Sa position dans la chaîne n'a <strong style="color: #EE5A6F;">PAS d'importance</strong> !</p>
     *
     * <h2 style="color: #FF6348;">⚙️ Fonctionnement :</h2>
     * <ul>
     *     <li><code style="color: #C44569;">Mono.fromCallable(() -> {...})</code> : Source lazy qui sera exécutée sur le thread défini par subscribeOn()</li>
     *     <li><code style="color: #10AC84;">map(s -> {...})</code> (1er) : AVANT subscribeOn() → exécuté sur le thread défini par subscribeOn() ✅</li>
     *     <li><code style="color: #5F27CD;">subscribeOn(Schedulers.single())</code> : Définit que TOUTE la source et l'upstream s'exécuteront sur un thread "single" 🎯</li>
     *     <li><code style="color: #FFA502;">map(s -> {...})</code> (2ème) : APRÈS subscribeOn() → <strong>aussi</strong> exécuté sur "single" ✅</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">🎯 Règle d'or de subscribeOn() :</h2>
     * <p style="color: #EE5A6F; font-weight: bold;">
     * ⚠️ subscribeOn() affecte TOUTE la chaîne en AMONT (upstream), peu importe où il est placé !
     * </p>
     * <pre style="color: #4B7BEC;">
     * source()
     *   .map()           ←─┐
     *   .map()           ←─┤ TOUS sur "single"
     *   .subscribeOn(Schedulers.single())  ←─┘
     *   .map()           ←─── AUSSI sur "single" (pas de publishOn pour changer)
     *   .subscribe()
     * </pre>
     *
     * <h2 style="color: #FF6348;">📊 Séquence d'exécution attendue :</h2>
     * <pre style="color: #4B7BEC;">
     * Main Thread : main
     *
     * Source Thread : <strong style="color: #5F27CD;">single-1</strong>           👈 Sur thread "single"
     * Map 1 Thread : <strong style="color: #5F27CD;">single-1</strong>            👈 Sur thread "single"
     * Map 2 Thread : <strong style="color: #5F27CD;">single-1</strong>            👈 Sur thread "single"
     * Subscriber Thread : <strong style="color: #5F27CD;">single-1</strong>       👈 Sur thread "single"
     * </pre>
     *
     * <h2 style="color: #FF6348;">🔍 Observation clé :</h2>
     * <p style="color: #26DE81;"><strong>TOUT s'exécute sur "single-1"</strong> car :</p>
     * <ul>
     *     <li>subscribeOn() définit le thread de la source ✅</li>
     *     <li>Map 1 (avant subscribeOn) → exécuté sur "single" ✅</li>
     *     <li>Map 2 (après subscribeOn) → <strong>aussi</strong> sur "single" car aucun publishOn() pour changer ✅</li>
     *     <li>Subscriber → exécuté sur le dernier thread actif ("single") ✅</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">💡 Cas d'usage typiques :</h2>
     * <ul>
     *     <li><strong>I/O bloquant</strong> : Déplacer les requêtes DB/fichiers sur un thread dédié 🗄️</li>
     *     <li><strong>Calculs lourds</strong> : Exécuter sur un pool de threads parallèle 🧮</li>
     *     <li><strong>Isolation</strong> : Éviter de bloquer le thread principal/UI 🚫</li>
     *     <li><strong>Sources externes</strong> : HTTP, Kafka, WebSocket sur threads dédiés 🌐</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">🔧 Types de Schedulers :</h2>
     * <ul>
     *     <li><strong style="color: #5F27CD;">Schedulers.single()</strong> : Un seul thread réutilisé (ordonnancement séquentiel) 🔒</li>
     *     <li><strong style="color: #00D2D3;">Schedulers.parallel()</strong> : Pool de threads (nb CPU) pour calculs parallèles ⚡</li>
     *     <li><strong style="color: #FFA502;">Schedulers.boundedElastic()</strong> : Pool élastique pour I/O bloquant (limité) 📦</li>
     *     <li><strong style="color: #26DE81;">Schedulers.immediate()</strong> : Thread actuel (pas de changement) 👉</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">📖 Analogie :</h2>
     * <p style="color: #4B7BEC;"><code>subscribeOn()</code> est comme <strong style="color: #5F27CD;">choisir l'usine</strong> 🏭 où fabriquer un produit :
     * Peu importe où vous passez la commande (position de subscribeOn dans le code), toute la production initiale
     * (source + transformations amont) se fait dans l'usine choisie.</p>
     *
     * <h2 style="color: #FF6348;">⚡ Différence avec publishOn() :</h2>
     * <p><strong style="color: #5F27CD;">subscribeOn()</strong> : "Sur quel thread la source démarre-t-elle ?" 🎬</p>
     * <p><strong style="color: #FFA502;">publishOn()</strong> : "À partir de maintenant, sur quel thread continuer ?" 🔀</p>
     *
     * @see #publishOn() Voir comment publishOn() change le thread downstream
     * @see #subscribeAndPublish() Combinaison des deux pour un contrôle fin
     */
    private static void subscribeOn() {
        Mono.fromCallable(() -> {
                    System.out.println("Source Thread : " + Thread.currentThread().getName());
                    return "Hello";
                })
                .map(s -> {
                    System.out.println("Map 1 Thread : " + Thread.currentThread().getName());
                    return s + " World";
                })
                .subscribeOn(Schedulers.single())
                .map(s -> {
                    System.out.println("Map 2 Thread : " + Thread.currentThread().getName());
                    return s + " !!!";
                })
                .subscribe(v -> System.out.println("Subscriber Thread : " + Thread.currentThread().getName() + " Value : " + v));
    }


    // publishOn(Scheduler) : change le thread à partir du point où il est appelé (downstream).
    private static void publishOn() {
        Mono.fromCallable(() -> {
                    System.out.println("Source Thread : " + Thread.currentThread().getName());
                    return "Hello";
                })
                .map(s -> {
                    System.out.println("Map 1 Thread : " + Thread.currentThread().getName());
                    return s + " World";
                })
                .publishOn(Schedulers.parallel())
                .map(s -> {
                    System.out.println("Map 2 Thread : " + Thread.currentThread().getName());
                    return s + " !!!";
                })
                .subscribe(v -> System.out.println("Subscriber Thread : " + Thread.currentThread().getName() + " Value : " + v));
    }

    // combinaison : subscribeOn définit le thread de la source, publishOn change le thread à son point d'appel.
    /**
     * <h1 style="color: #2E86DE;">Démontre la combinaison subscribeOn() + publishOn() - Contrôle total des threads</h1>
     *
     * <p>Cette méthode illustre comment <strong style="color: #5F27CD;">subscribeOn()</strong> et
     * <strong style="color: #FFA502;">publishOn()</strong> peuvent être combinés pour créer un
     * <strong style="color: #26DE81;">pipeline multi-threads sophistiqué</strong> avec bascules de threads à des points précis.</p>
     *
     * <h2 style="color: #FF6348;">⚙️ Configuration du pipeline :</h2>
     * <ul>
     *     <li><code style="color: #C44569;">Mono.fromCallable(() -> {...})</code> : Source lazy</li>
     *     <li><code style="color: #5F27CD;">subscribeOn(Schedulers.boundedElastic())</code> : Définit que la source s'exécute sur un thread "boundedElastic" 🎯</li>
     *     <li><code style="color: #10AC84;">map()</code> (1er) : Exécuté sur "boundedElastic" (upstream) 📍</li>
     *     <li><code style="color: #FFA502;">publishOn(Schedulers.parallel())</code> : Bascule sur "parallel" 🔀</li>
     *     <li><code style="color: #00D2D3;">map()</code> (2ème) : Exécuté sur "parallel" ⚡</li>
     *     <li><code style="color: #FFA502;">publishOn(Schedulers.single())</code> : Bascule sur "single" 🔀</li>
     *     <li><code style="color: #4B7BEC;">map()</code> (3ème) : Exécuté sur "single" 🔒</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">🎯 Architecture du pipeline multi-threads :</h2>
     * <pre style="color: #4B7BEC;">
     * ┌─────────────────────┐
     * │ Source              │ ← subscribeOn(boundedElastic)
     * │ Thread: boundedElastic-1 │
     * └──────────┬──────────┘
     *            │
     * ┌──────────▼──────────┐
     * │ Map 1 "Hello World" │ ← Upstream (boundedElastic)
     * │ Thread: boundedElastic-1 │
     * └──────────┬──────────┘
     *            │
     *     publishOn(parallel) 🔀 Point de bascule 1
     *            │
     * ┌──────────▼──────────┐
     * │ Map 2 "... !!!"     │ ← Downstream (parallel)
     * │ Thread: parallel-1  │
     * └──────────┬──────────┘
     *            │
     *     publishOn(single) 🔀 Point de bascule 2
     *            │
     * ┌──────────▼──────────┐
     * │ Map 3 "... single"  │ ← Downstream (single)
     * │ Thread: single-1    │
     * └──────────┬──────────┘
     *            │
     * ┌──────────▼──────────┐
     * │ Subscriber          │
     * │ Thread: single-1    │
     * └─────────────────────┘
     * </pre>
     *
     * <h2 style="color: #FF6348;">📊 Séquence d'exécution attendue :</h2>
     * <pre style="color: #4B7BEC;">
     * Main Thread : main
     *
     * Source Thread : <strong style="color: #5F27CD;">boundedElastic-1</strong>    👈 Défini par subscribeOn()
     * Map 1 Thread : <strong style="color: #5F27CD;">boundedElastic-1</strong>     👈 Upstream
     *
     * 🔀 <strong style="color: #FFA502;">publishOn(parallel)</strong> → Bascule de thread
     *
     * Map 2 Thread : <strong style="color: #00D2D3;">parallel-1</strong>           👈 Downstream après 1er publishOn
     *
     * 🔀 <strong style="color: #FFA502;">publishOn(single)</strong> → Bascule de thread
     *
     * Map 3 Thread : <strong style="color: #4B7BEC;">single-1</strong>             👈 Downstream après 2ème publishOn
     * Subscriber Thread : <strong style="color: #4B7BEC;">single-1</strong>       👈 Reste sur le dernier thread
     * </pre>
     *
     * <h2 style="color: #FF6348;">🔍 Observations clés :</h2>
     * <ul>
     *     <li><strong style="color: #5F27CD;">subscribeOn()</strong> définit le thread de la <em>source + Map 1</em> 📍</li>
     *     <li><strong style="color: #FFA502;">Premier publishOn()</strong> bascule de "boundedElastic" vers "parallel" 🔀</li>
     *     <li><strong style="color: #FFA502;">Deuxième publishOn()</strong> bascule de "parallel" vers "single" 🔀</li>
     *     <li>Le subscriber s'exécute sur le dernier thread actif ("single") ✅</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">💡 Cas d'usage typiques de cette combinaison :</h2>
     *
     * <h3 style="color: #5F27CD;">1️⃣ Pipeline I/O → Compute → UI :</h3>
     * <pre style="color: #26DE81;">
     * readFromDatabase()                      // I/O bloquant
     *     .subscribeOn(Schedulers.boundedElastic())
     *     .map(data -> parseData(data))       // Toujours sur boundedElastic
     *     .publishOn(Schedulers.parallel())
     *     .map(parsed -> heavyComputation(parsed))  // Calcul sur parallel
     *     .publishOn(Schedulers.fromExecutor(uiExecutor))
     *     .subscribe(result -> updateUI(result));    // UI thread
     * </pre>
     *
     * <h3 style="color: #00D2D3;">2️⃣ Requête HTTP → Traitement → Sauvegarde :</h3>
     * <pre style="color: #26DE81;">
     * httpClient.get("/api/data")             // Requête HTTP
     *     .subscribeOn(Schedulers.boundedElastic())
     *     .publishOn(Schedulers.parallel())
     *     .map(response -> transform(response))     // Transformation CPU-intensive
     *     .publishOn(Schedulers.single())
     *     .flatMap(data -> saveToDb(data))          // Écriture séquentielle en DB
     *     .subscribe();
     * </pre>
     *
     * <h3 style="color: #FFA502;">3️⃣ Stream processing avec étapes isolées :</h3>
     * <pre style="color: #26DE81;">
     * readLogFile()                                 // I/O
     *     .subscribeOn(Schedulers.boundedElastic())
     *     .publishOn(Schedulers.parallel())
     *     .map(line -> parseLogLine(line))          // Parsing parallèle
     *     .publishOn(Schedulers.single())
     *     .map(log -> aggregate(log))               // Agrégation séquentielle
     *     .subscribe(stats -> sendMetrics(stats));
     * </pre>
     *
     * <h2 style="color: #FF6348;">⚡ Règles de combinaison :</h2>
     * <table border="1" style="border-collapse: collapse;">
     *     <tr style="background-color: #F8F9FA;">
     *         <th>Opérateur</th>
     *         <th>Portée</th>
     *         <th>Position importante ?</th>
     *         <th>Peut être multiple ?</th>
     *     </tr>
     *     <tr>
     *         <td><strong style="color: #5F27CD;">subscribeOn()</strong></td>
     *         <td>Source + Upstream</td>
     *         <td><span style="color: #EE5A6F;">❌ Non</span></td>
     *         <td><span style="color: #A5B1C2;">⚠️ Oui mais seul le 1er compte</span></td>
     *     </tr>
     *     <tr>
     *         <td><strong style="color: #FFA502;">publishOn()</strong></td>
     *         <td>Downstream uniquement</td>
     *         <td><span style="color: #26DE81;">✅ Oui</span></td>
     *         <td><span style="color: #26DE81;">✅ Oui, chaque appel bascule</span></td>
     *     </tr>
     * </table>
     *
     * <h2 style="color: #FF6348;">🎨 Visualisation des threads :</h2>
     * <pre style="color: #4B7BEC;">
     * Time →
     *
     * <span style="color: #5F27CD;">boundedElastic</span>  ████████████░░░░░░░░░░░░░░░  (Source + Map 1)
     *                                  ↓ publishOn(parallel)
     * <span style="color: #00D2D3;">parallel</span>        ░░░░░░░░░░░░████████░░░░░░  (Map 2)
     *                                  ↓ publishOn(single)
     * <span style="color: #4B7BEC;">single</span>          ░░░░░░░░░░░░░░░░░░░████████  (Map 3 + Subscriber)
     * </pre>
     *
     * <h2 style="color: #FF6348;">🔧 Caractéristiques des Schedulers utilisés :</h2>
     * <ul>
     *     <li><strong style="color: #5F27CD;">Schedulers.boundedElastic()</strong> : Pool élastique borné, idéal pour I/O bloquant 🗄️
     *         <ul>
     *             <li>Max threads: 10 × nb CPU</li>
     *             <li>Queue size: 100,000</li>
     *             <li>TTL: 60 secondes</li>
     *         </ul>
     *     </li>
     *     <li><strong style="color: #00D2D3;">Schedulers.parallel()</strong> : Pool fixe pour calculs CPU-bound ⚡
     *         <ul>
     *             <li>Threads: nb CPU</li>
     *             <li>Pas de queue (bounded)</li>
     *         </ul>
     *     </li>
     *     <li><strong style="color: #4B7BEC;">Schedulers.single()</strong> : Un seul thread réutilisé 🔒
     *         <ul>
     *             <li>Threads: 1</li>
     *             <li>Garantit l'ordre séquentiel</li>
     *         </ul>
     *     </li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">⚠️ Pièges à éviter :</h2>
     * <ul>
     *     <li><strong style="color: #EE5A6F;">Trop de publishOn()</strong> : Coût de changement de contexte, utiliser judicieusement 💸</li>
     *     <li><strong style="color: #EE5A6F;">Bloquer sur parallel</strong> : Réserver parallel pour calculs CPU, pas I/O bloquant 🚫</li>
     *     <li><strong style="color: #EE5A6F;">Multiple subscribeOn()</strong> : Seul le premier compte, les autres sont ignorés ❌</li>
     *     <li><strong style="color: #EE5A6F;">Oublier le contexte</strong> : ThreadLocal non propagé automatiquement entre threads ⚠️</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">📖 Analogie :</h2>
     * <p style="color: #4B7BEC;">Cette combinaison est comme une <strong style="color: #26DE81;">chaîne de montage automobile</strong> 🏭 :</p>
     * <ul>
     *         <li><span style="color: #5F27CD;">subscribeOn()</span> : L'usine où les pièces sont fabriquées (source)</li>
     *         <li><span style="color: #FFA502;">publishOn()</span> : Convoyeurs qui transportent vers différents ateliers (bascules)</li>
     *         <li>Chaque atelier (thread pool) a sa spécialité : fonderie (I/O), usinage (compute), peinture (UI)</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">💡 Best Practices :</h2>
     * <ol>
     *     <li><strong>I/O bloquant</strong> : Toujours sur <code>boundedElastic</code> 🗄️</li>
     *     <li><strong>Calculs CPU</strong> : Sur <code>parallel</code> ⚡</li>
     *     <li><strong>Ordre séquentiel</strong> : Sur <code>single</code> 🔒</li>
     *     <li><strong>UI updates</strong> : Sur le thread UI dédié 🖥️</li>
     *     <li><strong>Minimiser les bascules</strong> : Chaque publishOn() a un coût ⚖️</li>
     * </ol>
     *
     * <p><strong style="color: #A5B1C2;">📝 Note :</strong> Cette approche est au cœur des applications réactives performantes,
     * permettant d'isoler les opérations bloquantes, de paralléliser les calculs, et de garantir l'ordre quand nécessaire.</p>
     *
     * @see #subscribeOn() Pour comprendre subscribeOn() seul
     * @see #publishOn() Pour comprendre publishOn() seul
     */
    private static void subscribeAndPublish() {
        Mono.fromCallable(() -> {
                    System.out.println("Source Thread : " + Thread.currentThread().getName());
                    return "Hello";
                })
                // pool de thread pour l'upstream
                .subscribeOn(Schedulers.boundedElastic())
                .map(s -> {
                    System.out.println("Map 1 Thread : " + Thread.currentThread().getName());
                    return s + " World";
                })
                .publishOn(Schedulers.parallel())
                .map(s -> {
                    System.out.println("Map 2 Thread : " + Thread.currentThread().getName());
                    return s + " !!!";
                })
                .publishOn(Schedulers.single())
                .map(s -> {
                    System.out.println("Map 3 Thread : " + Thread.currentThread().getName());
                    return s + " !!! single";
                })
                .subscribe(v -> System.out.println("Subscriber Thread : " + Thread.currentThread().getName() + " Value : " + v));
    }



}
