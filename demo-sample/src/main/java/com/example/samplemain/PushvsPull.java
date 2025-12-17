package com.example.samplemain;

import reactor.core.publisher.Flux;

import java.time.Duration;
import java.util.List;

public class PushvsPull {
    private static final List<String> VALUES = List.of("Banana", "Apple", "Citrus", "Ananas");

    public static void main(String[] args) {
        System.out.println("🔹 Pull (style impératif) — blocking");
        usePull();

        System.out.println("\n🔹 Push (style réactif) — non bloquant, asynchrone");
        usePush();

    }

    /**
     * <h1 style="color: #2E86DE;">Démontre le modèle PULL (impératif/bloquant) - Le consommateur tire les données</h1>
     *
     * <p>Cette méthode illustre le paradigme <strong style="color: #EE5A6F;">PULL traditionnel</strong> où le consommateur
     * contrôle le flux de données en demandant explicitement chaque élément. C'est l'approche <em>impérative classique</em>
     * de la programmation synchrone.</p>
     *
     * <h2 style="color: #FF6348;">🔻 Caractéristiques du modèle PULL :</h2>
     * <ul>
     *     <li><strong style="color: #EE5A6F;">Bloquant (Blocking)</strong> : Le thread attend la disponibilité de chaque donnée ⏸️</li>
     *     <li><strong style="color: #EE5A6F;">Synchrone</strong> : Exécution séquentielle, une opération à la fois 🔒</li>
     *     <li><strong style="color: #5F27CD;">Contrôle par le consommateur</strong> : C'est le code appelant qui décide quand demander 👆</li>
     *     <li><strong style="color: #A5B1C2;">Thread occupé</strong> : Le thread reste bloqué pendant l'attente (inefficace) 💤</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">⚙️ Fonctionnement :</h2>
     * <ul>
     *     <li>Boucle <code style="color: #FFA502;">for</code> classique itérant sur 4 éléments (indices 0 à 3)</li>
     *     <li>Chaque itération appelle <code style="color: #EE5A6F;">getDataBlocking(i)</code> qui simule une opération lente (1 seconde)</li>
     *     <li>Le thread principal <strong style="color: #EE5A6F;">ATTEND</strong> (bloqué) la fin de chaque appel avant de continuer 🛑</li>
     *     <li>Récupération des valeurs depuis <code style="color: #5F27CD;">VALUES</code> : ["Banana", "Apple", "Citrus", "Ananas"]</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">⏱️ Timeline d'exécution :</h2>
     * <pre style="color: #4B7BEC;">
     * t=0s     → Appel getDataBlocking(0) → Thread BLOQUÉ ⏸️
     * t=1s     → Reçoit "Banana" → Affiche "Processing Data :Banana" ✅
     *          → Appel getDataBlocking(1) → Thread BLOQUÉ ⏸️
     * t=2s     → Reçoit "Apple" → Affiche "Processing Data :Apple" ✅
     *          → Appel getDataBlocking(2) → Thread BLOQUÉ ⏸️
     * t=3s     → Reçoit "Citrus" → Affiche "Processing Data :Citrus" ✅
     *          → Appel getDataBlocking(3) → Thread BLOQUÉ ⏸️
     * t=4s     → Reçoit "Ananas" → Affiche "Processing Data :Ananas" ✅
     *          → Fin de la boucle 🏁
     *
     * <strong style="color: #EE5A6F;">Durée totale : ~4 secondes (1s × 4 éléments)</strong>
     * </pre>
     *
     * <h2 style="color: #FF6348;">🖨️ Sortie attendue :</h2>
     * <pre style="color: #4B7BEC;">
     * Démarrage Pull - demande et attente explicite
     * Processing Data :Banana   (après 1s d'attente)
     * Processing Data :Apple    (après 1s d'attente)
     * Processing Data :Citrus   (après 1s d'attente)
     * Processing Data :Ananas   (après 1s d'attente)
     * </pre>
     *
     * <h2 style="color: #FF6348;">📊 Diagramme de flux :</h2>
     * <pre style="color: #4B7BEC;">
     * Consommateur (Thread Principal)          Producteur (getDataBlocking)
     *      │                                           │
     *      ├─────── Demande "Banana" ────────────────>│
     *      │ BLOQUÉ (attend 1s) 💤                     │ sleep(1000ms)
     *      │<────── Retourne "Banana" ─────────────────┤
     *      │ Traite "Banana" ✅                        │
     *      │                                           │
     *      ├─────── Demande "Apple" ─────────────────>│
     *      │ BLOQUÉ (attend 1s) 💤                     │ sleep(1000ms)
     *      │<────── Retourne "Apple" ──────────────────┤
     *      │ Traite "Apple" ✅                         │
     *      ...                                        ...
     * </pre>
     *
     * <h2 style="color: #FF6348;">❌ Inconvénients du modèle PULL :</h2>
     * <ul>
     *     <li><strong style="color: #EE5A6F;">Blocage du thread</strong> : Gaspillage de ressources CPU pendant l'attente 💤</li>
     *     <li><strong style="color: #EE5A6F;">Mauvaise scalabilité</strong> : Un thread par opération bloquante = limite vite atteinte 📉</li>
     *     <li><strong style="color: #EE5A6F;">Pas de parallélisme</strong> : Impossible de traiter plusieurs éléments simultanément 🔒</li>
     *     <li><strong style="color: #EE5A6F;">Latence cumulée</strong> : Les délais s'additionnent (4 × 1s = 4s) ⏱️</li>
     *     <li><strong style="color: #EE5A6F;">Complexité pour gérer l'asynchronisme</strong> : Nécessite des threads supplémentaires 🧵</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">💡 Cas d'usage typiques du PULL :</h2>
     * <ul>
     *     <li>Scripts simples avec peu de données 📜</li>
     *     <li>Opérations locales rapides (lecture mémoire) 💾</li>
     *     <li>Code legacy ou intégrations avec APIs bloquantes 🏛️</li>
     *     <li>Traitements où l'ordre strict et le contrôle explicite sont critiques 📋</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">📖 Analogie :</h2>
     * <p style="color: #4B7BEC;">Le modèle PULL est comme un <strong style="color: #EE5A6F;">guichet de banque</strong> 🏦 :
     * Vous faites la queue, attendez votre tour (bloqué), le guichetier traite votre demande, puis vous partez.
     * Pendant l'attente, vous ne pouvez rien faire d'autre. Si vous avez 4 opérations, vous devez attendre 4 fois.</p>
     *
     * <h2 style="color: #FF6348;">⚡ Différence avec le modèle PUSH :</h2>
     * <p>Voir <code style="color: #26DE81;">usePush()</code> pour découvrir comment le modèle réactif
     * <strong style="color: #26DE81;">PUSH</strong> résout ces problèmes en permettant au producteur de pousser
     * les données de manière asynchrone, libérant le thread principal.</p>
     *
     * @see #getDataBlocking(int) Simule l'opération bloquante (I/O, API, DB)
     * @see #usePush() Modèle PUSH réactif alternatif
     */
    private static void usePull() {
        System.out.println("Démarrage Pull - demande et attente explicite");

        for (int i = 0; i < VALUES.size(); i++) {
            System.out.println("Processing Data :" + getDataBlocking(i));
        }
    }

    // Simule une opération bloquante (I/O, calcul, etc.).
    private static String getDataBlocking(int i) {
        try {
            Thread.sleep(1000);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
        return VALUES.get(i);
    }

    /**
     * <h1 style="color: #2E86DE;">Démontre le modèle PUSH (réactif/non-bloquant) - Le producteur pousse les données</h1>
     *
     * <p>Cette méthode illustre le paradigme <strong style="color: #26DE81;">PUSH réactif</strong> où le producteur
     * contrôle le flux et pousse les données vers le consommateur de manière <em>asynchrone et non bloquante</em>.
     * C'est le cœur de la <strong>programmation réactive</strong>.</p>
     *
     * <h2 style="color: #FF6348;">✅ Caractéristiques du modèle PUSH :</h2>
     * <ul>
     *     <li><strong style="color: #26DE81;">Non-bloquant</strong> : Le thread n'attend jamais, il continue immédiatement ⚡</li>
     *     <li><strong style="color: #26DE81;">Asynchrone</strong> : Les opérations se font en arrière-plan sur d'autres threads 🔄</li>
     *     <li><strong style="color: #26DE81;">Contrôle par le producteur</strong> : Le flux décide quand émettre les données 📡</li>
     *     <li><strong style="color: #26DE81;">Thread libéré</strong> : Le thread principal peut faire autre chose (très efficace) 🚀</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">⚙️ Fonctionnement :</h2>
     * <ul>
     *     <li><code style="color: #5F27CD;">Flux.fromIterable(VALUES)</code> : Crée un flux réactif depuis la liste</li>
     *     <li><code style="color: #FFA502;">delayElements(Duration.ofSeconds(1))</code> : Émet chaque élément avec 1s de délai <strong style="color: #26DE81;">NON BLOQUANT</strong></li>
     *     <li><code style="color: #26DE81;">subscribe()</code> : Enregistre un callback exécuté à chaque émission ⚡</li>
     *     <li><strong style="color: #26DE81;">Le thread principal retourne immédiatement</strong> sans attendre ! 🚀</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">⏱️ Timeline d'exécution :</h2>
     * <pre style="color: #4B7BEC;">
     * t=0s     → Affiche "Getting Data" ✅
     *          → Appel subscribe() → <strong style="color: #26DE81;">Retourne IMMÉDIATEMENT</strong> ⚡
     *          → Affiche "Done" ✅
     *          → Thread principal libre (pourrait faire autre chose) 🆓
     *
     *          [En arrière-plan, sur un autre thread:]
     * t=1s     → Flux émet "Banana" → Callback appelé → Affiche "Processing Data :Banana" 📡
     * t=2s     → Flux émet "Apple" → Callback appelé → Affiche "Processing Data :Apple" 📡
     * t=3s     → Flux émet "Citrus" → Callback appelé → Affiche "Processing Data :Citrus" 📡
     * t=4s     → Flux émet "Ananas" → Callback appelé → Affiche "Processing Data :Ananas" 📡
     *          → Flux complète 🏁
     *
     * <strong style="color: #26DE81;">Le thread principal n'a JAMAIS été bloqué ! ✅</strong>
     * </pre>
     *
     * <h2 style="color: #FF6348;">🖨️ Sortie attendue :</h2>
     * <pre style="color: #4B7BEC;">
     * Getting Data
     * Done                           👈 <strong style="color: #26DE81;">Affiché IMMÉDIATEMENT (pas d'attente!)</strong>
     * Processing Data :Banana        (après ~1s, en arrière-plan)
     * Processing Data :Apple         (après ~2s, en arrière-plan)
     * Processing Data :Citrus        (après ~3s, en arrière-plan)
     * Processing Data :Ananas        (après ~4s, en arrière-plan)
     * </pre>
     *
     * <h2 style="color: #FF6348;">📊 Diagramme de flux :</h2>
     * <pre style="color: #4B7BEC;">
     * Thread Principal                    Thread Réactif (parallel)
     *      │                                    │
     *      ├─ Flux.fromIterable() ──────────────>│ Flux créé
     *      ├─ .delayElements()                   │
     *      ├─ .subscribe()                       │
     *      │   └─> Enregistre callback           │
     *      │                                     │
     *      ├─ RETOURNE IMMÉDIATEMENT ⚡          │
     *      ├─ println("Done")                    │
     *      ├─ Thread LIBRE 🆓                    │
     *      │                                     │
     *      │                                     ├─ (1s plus tard) Émet "Banana"
     *      │<──── Callback appelé ───────────────┤    println("Processing...")
     *      │                                     │
     *      │                                     ├─ (1s plus tard) Émet "Apple"
     *      │<──── Callback appelé ───────────────┤    println("Processing...")
     *      ...                                  ...
     * </pre>
     *
     * <h2 style="color: #FF6348;">✅ Avantages du modèle PUSH :</h2>
     * <ul>
     *     <li><strong style="color: #26DE81;">Thread libéré</strong> : Peut traiter d'autres requêtes/tâches 🚀</li>
     *     <li><strong style="color: #26DE81;">Scalabilité</strong> : Des milliers d'opérations avec peu de threads 📈</li>
     *     <li><strong style="color: #26DE81;">Parallélisme</strong> : Plusieurs flux peuvent s'exécuter simultanément ⚡</li>
     *     <li><strong style="color: #26DE81;">Réactivité</strong> : L'application reste réactive même sous charge 💪</li>
     *     <li><strong style="color: #26DE81;">Composition</strong> : Facile de chaîner, combiner, transformer les flux 🔗</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">💡 Cas d'usage typiques du PUSH :</h2>
     * <ul>
     *     <li><strong>APIs REST réactives</strong> : Spring WebFlux, Vert.x 🌐</li>
     *     <li><strong>Streaming de données</strong> : Kafka, RabbitMQ, WebSocket 📡</li>
     *     <li><strong>Microservices</strong> : Communication asynchrone entre services 🔄</li>
     *     <li><strong>Applications temps réel</strong> : Chat, notifications, dashboards 💬</li>
     *     <li><strong>I/O intensif</strong> : Accès DB, fichiers, réseau 💾</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">📖 Analogie :</h2>
     * <p style="color: #4B7BEC;">Le modèle PUSH est comme un <strong style="color: #26DE81;">restaurant avec buzzer</strong> 🍔 :
     * Vous commandez (subscribe), on vous donne un buzzer, et vous êtes libre de faire autre chose (lire, discuter).
     * Quand votre commande est prête, le buzzer vibre (callback) et vous allez chercher votre plat.
     * Vous n'avez jamais attendu immobile devant le comptoir ! ⚡</p>
     *
     * <h2 style="color: #FF6348;">⚡ Différence avec le modèle PULL :</h2>
     * <table border="1" style="border-collapse: collapse;">
     *     <tr style="background-color: #F8F9FA;">
     *         <th>Critère</th>
     *         <th><span style="color: #EE5A6F;">PULL (Impératif)</span></th>
     *         <th><span style="color: #26DE81;">PUSH (Réactif)</span></th>
     *     </tr>
     *     <tr>
     *         <td><strong>Thread</strong></td>
     *         <td>Bloqué pendant l'attente 💤</td>
     *         <td>Libéré immédiatement ⚡</td>
     *     </tr>
     *     <tr>
     *         <td><strong>Contrôle</strong></td>
     *         <td>Par le consommateur 👆</td>
     *         <td>Par le producteur 📡</td>
     *     </tr>
     *     <tr>
     *         <td><strong>Exécution</strong></td>
     *         <td>Synchrone, séquentielle 🔒</td>
     *         <td>Asynchrone, parallèle 🔄</td>
     *     </tr>
     *     <tr>
     *         <td><strong>Scalabilité</strong></td>
     *         <td>Limitée (1 thread/opération) 📉</td>
     *         <td>Excellente (threads réutilisés) 📈</td>
     *     </tr>
     *     <tr>
     *         <td><strong>Exemple</strong></td>
     *         <td>Boucle for + sleep() 🏛️</td>
     *         <td>Flux + delayElements() 🚀</td>
     *     </tr>
     * </table>
     *
     * <p><strong style="color: #A5B1C2;">📝 Note :</strong> Le <code>Thread.sleep(5000)</code> à la fin est nécessaire
     * pour empêcher le thread principal de terminer avant que les émissions asynchrones soient complètes.
     * Dans une vraie application (serveur web, etc.), le thread principal resterait actif naturellement.</p>
     *
     * @see #usePull() Modèle PULL bloquant alternatif
     */
    private static  void usePush() {
        Flux<String> flux = Flux.fromIterable(VALUES)
                .delayElements(Duration.ofSeconds(1)); // émission asynchrone espacée
        System.out.println("Getting Data ");
        flux.subscribe(e -> System.out.println("Processing Data :" + e));
        System.out.println("Done");

        // Laisser le temps aux éléments asynchrones d'être traités
        try {
            Thread.sleep(Duration.ofSeconds(5));
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
    }
}
