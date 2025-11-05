package com.example.samplemain;

import reactor.core.publisher.BufferOverflowStrategy;
import reactor.core.publisher.Flux;
import reactor.core.scheduler.Schedulers;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

public class BackPressureExemple {

    /**
     * <h1 style="color: #2E86DE;">🚀 Point d'entrée principal - Démonstration des stratégies de backpressure Reactor</h1>
     *
     * <p>Cette méthode démontre les <strong style="color: #EE5A6F;">4 stratégies principales de gestion de backpressure</strong>
     * dans Project Reactor lorsqu'un <strong style="color: #FF6348;">producteur rapide</strong> 📤 surpasse un
     * <strong style="color: #00D2D3;">consommateur lent</strong> 📥.</p>
     *
     * <h2 style="color: #FF6348;">🎯 Problématique de backpressure :</h2>
     * <p>Lorsque le producteur émet des éléments plus vite que le consommateur ne peut les traiter,
     * il faut une stratégie pour gérer cette surcharge. Ce programme teste 4 approches différentes.</p>
     *
     * <h2 style="color: #FF6348;">📋 Les 4 stratégies testées :</h2>
     * <ol>
     *     <li><strong style="color: #5F27CD;">BUFFER</strong> 📦 : Buffer limité (5 éléments) avec suppression des plus anciens</li>
     *     <li><strong style="color: #FFA502;">DROP</strong> 🗑️ : Supprime les nouveaux éléments qui ne peuvent pas être traités</li>
     *     <li><strong style="color: #EE5A6F;">ERROR</strong> ❌ : Lance une exception dès qu'il y a surcharge</li>
     *     <li><strong style="color: #26DE81;">LATEST</strong> 🔄 : Garde uniquement le dernier élément émis</li>
     * </ol>
     *
     * <h2 style="color: #FF6348;">⚙️ Configuration du scénario :</h2>
     * <ul>
     *     <li><strong style="color: #FF6348;">Producteur rapide</strong> : Émet <strong>40 éléments</strong> instantanément sur un thread parallèle ⚡</li>
     *     <li><strong style="color: #00D2D3;">Consommateur lent</strong> : Traite chaque élément en <strong>100ms</strong> 🐌</li>
     *     <li><strong style="color: #C44569;">Buffer de demande</strong> : Limité à <strong>1 élément</strong> via <code>publishOn(Schedulers.single(), 1)</code></li>
     *     <li><strong style="color: #A5B1C2;">Ratio</strong> : Le producteur est ~4000x plus rapide que le consommateur!</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">🔧 Implémentation technique :</h2>
     * <ul>
     *     <li><code style="color: #5F27CD;">AtomicInteger consumed</code> : Compteur thread-safe des éléments consommés ✅</li>
     *     <li><code style="color: #FFA502;">AtomicInteger dropped</code> : Compteur thread-safe des éléments abandonnés 🗑️</li>
     *     <li><code style="color: #26DE81;">CountDownLatch</code> : Synchronisation pour attendre la fin de chaque stratégie ⏳</li>
     *     <li><code style="color: #4B7BEC;">.log()</code> : Active les logs détaillés Reactor pour observer le flux 📝</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">📊 Comportement attendu par stratégie :</h2>
     *
     * <h3 style="color: #5F27CD;">1️⃣ BUFFER (buffer limité à 5 + DROP_OLDEST)</h3>
     * <ul>
     *     <li>Les 6 premiers éléments entrent (1 en traitement + 5 en buffer)</li>
     *     <li>À partir du 7ème : le plus ancien dans le buffer est supprimé</li>
     *     <li><strong style="color: #26DE81;">Résultat</strong> : ~6 éléments consommés, ~34 abandonnés</li>
     * </ul>
     *
     * <h3 style="color: #FFA502;">2️⃣ DROP (abandon des nouveaux)</h3>
     * <ul>
     *     <li>Les 2 premiers éléments sont traités (1 en cours + 1 en attente)</li>
     *     <li>Tous les autres sont immédiatement abandonnés</li>
     *     <li><strong style="color: #26DE81;">Résultat</strong> : ~2 éléments consommés, ~38 abandonnés</li>
     * </ul>
     *
     * <h3 style="color: #EE5A6F;">3️⃣ ERROR (exception sur surcharge)</h3>
     * <ul>
     *     <li>Commence le traitement normalement</li>
     *     <li>Dès que le buffer est plein → <code style="color: #EE5A6F;">OverflowException</code> ❌</li>
     *     <li><strong style="color: #26DE81;">Résultat</strong> : Flux interrompu prématurément avec erreur</li>
     * </ul>
     *
     * <h3 style="color: #26DE81;">4️⃣ LATEST (garde le dernier)</h3>
     * <ul>
     *     <li>Garde toujours le dernier élément émis en attente</li>
     *     <li>Les éléments intermédiaires sont écrasés silencieusement</li>
     *     <li><strong style="color: #26DE81;">Résultat</strong> : Peu d'éléments traités, mais les plus récents</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">🔄 Déroulement de l'exécution :</h2>
     * <pre style="color: #4B7BEC;">
     * Pour chaque stratégie :
     *   1. Initialisation des compteurs (consumed, dropped)
     *   2. Création du producteur rapide (40 éléments)
     *   3. Application de la stratégie de backpressure
     *   4. Publication sur un scheduler single avec prefetch=1
     *   5. Traitement lent (100ms par élément)
     *   6. Affichage des statistiques finales
     *   7. Attente de la complétion via CountDownLatch
     * </pre>
     *
     * <h2 style="color: #FF6348;">💡 Cas d'usage réels :</h2>
     * <ul>
     *     <li><strong style="color: #5F27CD;">BUFFER</strong> : Pics de charge temporaires (file d'attente de messages) 📬</li>
     *     <li><strong style="color: #FFA502;">DROP</strong> : Données en temps réel où seules les dernières comptent (monitoring) 📊</li>
     *     <li><strong style="color: #EE5A6F;">ERROR</strong> : Flux critiques où la perte de données est inacceptable 🚨</li>
     *     <li><strong style="color: #26DE81;">LATEST</strong> : Streaming vidéo, prix boursiers (seule la valeur actuelle importe) 📹💹</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">🖥️ Modes d'exécution :</h2>
     * <ul>
     *     <li><strong style="color: #5F27CD;">IntelliJ IDEA</strong> : Cliquer sur ▶️ à côté de <code>main()</code> (recommandé pour voir les logs)</li>
     *     <li><strong style="color: #00D2D3;">Maven</strong> : <code>mvn exec:java -Dexec.mainClass="com.example.samplemain.BackPressureExemple"</code></li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">⏱️ Durée d'exécution estimée :</h2>
     * <p style="color: #4B7BEC; font-weight: bold;">
     * Variable selon les stratégies (~5 secondes avec BUFFER, quasi instantané avec ERROR)
     * </p>
     *
     * <h2 style="color: #FF6348;">📈 Statistiques affichées :</h2>
     * <ul>
     *     <li><code style="color: #26DE81;">Total Consumed</code> : Nombre d'éléments effectivement traités ✅</li>
     *     <li><code style="color: #FFA502;">Total Dropped</code> : Nombre d'éléments abandonnés/perdus 🗑️</li>
     *     <li><code style="color: #4B7BEC;">Signal</code> : Type de complétion (onComplete, onError, cancel) 🏁</li>
     * </ul>
     *
     * @param args Arguments de ligne de commande (non utilisés)
     * @throws InterruptedException Si le thread est interrompu pendant <code>await()</code>
     *
     * @see #fastProducer(int) Producteur rapide émettant sur un thread parallèle
     * @see #slowProcess(int) Simulateur de traitement lent (100ms par élément)
     */
    public static void main(String[] args) throws InterruptedException {

        String[] strategy = {"BUFFER", "DROP", "ERROR", "LATEST"};

        for (String s : strategy) {

            var  consumed = new AtomicInteger();
            var dropped = new AtomicInteger();

            var sem = new CountDownLatch(1);

            System.out.println("Strategy : " + s);
            var producer = fastProducer(40)
                    .log();

            var withBackPressure = switch (s) {
                case "BUFFER" -> producer.onBackpressureBuffer(5, droppedItem -> {
                    System.out.println("Dropped " + droppedItem);
                    dropped.incrementAndGet();

                }, BufferOverflowStrategy.DROP_OLDEST);
                case "DROP" -> producer.onBackpressureDrop( droppedItem -> {
                    System.out.println("Dropped " + droppedItem);
                    dropped.incrementAndGet();

                });
                case "ERROR" -> producer.onBackpressureError();
                case "LATEST" -> producer.onBackpressureLatest();
                default -> producer;
            };

            withBackPressure.publishOn(Schedulers.single(), 1)
                    .doOnNext(i -> {
                        slowProcess(100);
                        int c = consumed.incrementAndGet();

                        System.out.println("Producer : " + i);
                    })
                    .doOnError( e -> System.out.println("Error : " + e.getMessage()))
                    .doFinally( signal -> {
                        System.out.println("Finally " + signal);
                        System.out.println("Total Consumed " + consumed.get());
                        System.out.println("Total Dropped " + dropped.get());
                        sem.countDown();
                    })
                    .subscribe();

            sem.await();
        }


    }

    private static void slowProcess(int millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
    }

    public static Flux<Integer> fastProducer(int count) {
        return Flux.<Integer>create(s -> {
            for (int i = 1; i <= count; i++) {
                System.out.println("Producing " + i);
                s.next(i);
            }
            s.complete();


        }).subscribeOn(Schedulers.parallel());
    }
}
