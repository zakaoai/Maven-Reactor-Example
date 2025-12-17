package com.example.samplemain;

import reactor.core.publisher.Flux;

import java.time.Duration;

public class Fluxfusion {

    public static void main(String[] args) throws InterruptedException {
        System.out.println("1) Flux.zip() : combinaison élément par élément");
        zipPattern();
        Thread.sleep(Duration.ofSeconds(2).toMillis());

        System.out.println("2) Flux.merge() : fusion parallèle (non ordonné)");
        mergePattern();
        Thread.sleep(Duration.ofSeconds(3).toMillis());

        System.out.println("3) Flux.concat() : concaténation séquentielle");
        concatPattern();
        Thread.sleep(Duration.ofSeconds(2).toMillis());

        System.out.println("4) Flux.combineLatest() : combiner les dernières valeurs");
        combineLatestPattern();
        Thread.sleep(Duration.ofSeconds(3).toMillis());
    }

    /**
     * <h1 style="color: #2E86DE;">Démontre l'utilisation de l'opérateur zip() pour combiner deux flux réactifs</h1>
     *
     * <p>Cette méthode illustre comment <strong style="color: #10AC84;">zip()</strong> associe les éléments de deux Flux élément par élément,
     * en attendant qu'un élément soit disponible dans chaque flux avant de les combiner.</p>
     *
     * <h2 style="color: #FF6348;">⚙️ Fonctionnement :</h2>
     * <ul>
     *     <li>Le flux <span style="color: #5F27CD;">'order'</span> émet 3 commandes avec un délai de <strong>300ms</strong> entre chaque</li>
     *     <li>Le flux <span style="color: #00D2D3;">'shipment'</span> émet 3 colis avec un délai de <strong>500ms</strong> entre chaque (plus lent)</li>
     *     <li>Le flux <span style="color: #FFA502;">'padded'</span> ajoute 2 commandes supplémentaires au flux 'order' (total: 5 commandes)</li>
     *     <li><strong style="color: #10AC84;">zip()</strong> combine les éléments des deux flux selon leur position (1er avec 1er, 2ème avec 2ème, etc.)</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">📊 Résultat attendu :</h2>
     * <p style="color: #EE5A6F;"><strong>⚠️ Important :</strong> Seuls <strong>3 paires</strong> seront émises car le flux 'shipment' ne contient que 3 éléments.</p>
     * <p>Les commandes <em style="color: #A5B1C2;">"order 4"</em> et <em style="color: #A5B1C2;">"order 5"</em> ne seront pas traitées car
     * <strong style="color: #10AC84;">zip()</strong> s'arrête quand le flux le plus court est complété.</p>
     *
     * <h2 style="color: #FF6348;">🖨️ Sortie :</h2>
     * <ul style="color: #4B7BEC;">
     *     <li>"order 1 -> parcel 1" (après ~500ms)</li>
     *     <li>"order 2 -> parcel 2" (après ~500ms)</li>
     *     <li>"order 3 -> parcel 3" (après ~500ms)</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">💡 Cas d'usage typiques :</h2>
     * <ul>
     *     <li>Associer des commandes avec leurs livraisons</li>
     *     <li>Combiner des données de sources multiples (prix + quantité)</li>
     *     <li>Synchroniser des flux parallèles</li>
     * </ul>
     *
     * <p><strong style="color: #A5B1C2;">📝 Note :</strong> Cette méthode retourne immédiatement car <code>subscribe()</code> est asynchrone.
     * Un <code>Thread.sleep()</code> dans le main() permet d'attendre la fin de l'exécution.</p>
     */
    private static void zipPattern() {
        var order = Flux.just("order 1", "order 2", "order 3")
                .delayElements(Duration.ofMillis(300));

        var shipment = Flux.just("parcel 1", "parcel 2", "parcel 3")
                .delayElements(Duration.ofMillis(500));

        var padded = order.concatWith(Flux.just("order 4", "order 5"));

        Flux.zip(padded, shipment, (o, s) -> o + " -> " + s)
                .subscribe(System.out::println);
    }

    /**
     * <h1 style="color: #2E86DE;">Démontre l'utilisation de l'opérateur merge() pour fusionner plusieurs flux en parallèle</h1>
     *
     * <p>Cette méthode simule trois capteurs qui émettent des données à des fréquences différentes.
     * L'opérateur <strong style="color: #FF9FF3;">merge()</strong> fusionne les trois flux en un seul, en émettant les valeurs dès qu'elles
     * sont disponibles, sans attendre les autres flux (contrairement à <strong style="color: #10AC84;">zip()</strong>).</p>
     *
     * <h2 style="color: #FF6348;">📡 Caractéristiques des flux :</h2>
     * <ul>
     *     <li><span style="color: #5F27CD;">Capteur 1</span> : émet toutes les <strong>100ms</strong> (fréquence moyenne) 🔵</li>
     *     <li><span style="color: #00D2D3;">Capteur 2</span> : émet toutes les <strong>180ms</strong> (le plus lent) 🐌</li>
     *     <li><span style="color: #FFA502;">Capteur 3</span> : émet toutes les <strong>70ms</strong> (le plus rapide) ⚡</li>
     *     <li>Chaque capteur émet <strong>6 valeurs</strong> (0 à 5) via <code>interval()</code></li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">🔄 Comportement de merge() :</h2>
     * <ul>
     *     <li>Les flux s'exécutent en <strong style="color: #26DE81;">PARALLÈLE</strong> et de manière asynchrone</li>
     *     <li>L'ordre d'émission dépend du <em style="color: #EE5A6F;">timing de chaque capteur</em></li>
     *     <li>Les valeurs sont émises dès leur disponibilité (mode <em>"eager"</em>)</li>
     *     <li><strong style="color: #EE5A6F;">⚠️ Aucune synchronisation</strong> entre les flux</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">📈 Ordre d'émission attendu (approximatif) :</h2>
     * <ul>
     *     <li><span style="color: #FFA502;">Capteur 3</span> émettra plus fréquemment (toutes les 70ms)</li>
     *     <li><span style="color: #5F27CD;">Capteur 1</span> émettra régulièrement (toutes les 100ms)</li>
     *     <li><span style="color: #00D2D3;">Capteur 2</span> émettra plus lentement (toutes les 180ms)</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">🖨️ Exemple de sortie possible :</h2>
     * <pre style="color: #4B7BEC;">
     * "Capteur 3 - 0"  (0ms)
     * "Capteur 3 - 1"  (70ms)
     * "Capteur 1 - 0"  (100ms)
     * "Capteur 3 - 2"  (140ms)
     * "Capteur 2 - 0"  (180ms)
     * "Capteur 1 - 1"  (200ms)
     * ... (18 valeurs au total)
     * </pre>
     *
     * <h2 style="color: #FF6348;">💡 Cas d'usage typiques :</h2>
     * <ul>
     *     <li>Agrégation de données provenant de multiples sources asynchrones</li>
     *     <li>Monitoring de plusieurs capteurs IoT en temps réel 🌡️📊</li>
     *     <li>Fusion de flux d'événements indépendants</li>
     *     <li>Traitement de logs provenant de plusieurs serveurs</li>
     * </ul>
     *
     * <p><strong style="color: #A5B1C2;">📝 Note :</strong> Cette méthode retourne immédiatement car <code>subscribe()</code> est asynchrone.
     * Le <code>Thread.sleep()</code> dans le main() permet d'attendre que tous les flux complètent.</p>
     */
    private static void mergePattern() {
        var sensor1 = Flux.interval(Duration.ofMillis(100))
                .take(6)
                .map(i -> "Capteur 1 - " + i);

        var sensor2 = Flux.interval(Duration.ofMillis(180))
                .take(6)
                .map(i -> "Capteur 2 - " + i);

        var sensor3 = Flux.interval(Duration.ofMillis(70))
                .take(6)
                .map(i -> "Capteur 3 - " + i);

        System.out.println("Merging (ordre non garanti) :");
        // merger directement les trois flux
        Flux.merge(sensor1, sensor2, sensor3)
                .subscribe(System.out::println);
    }



    /**
     * <h1 style="color: #2E86DE;">Démontre l'utilisation de l'opérateur concat() pour concaténer plusieurs flux de manière séquentielle.</h1>
     *
     * <p>Cette méthode illustre comment <strong style="color: #10AC84;">concat()</strong> traite les flux l'un après l'autre, en préservant
     * l'ordre strict des flux sources. Le flux suivant ne commence que lorsque le précédent est complété.</p>
     *
     * <h2 style="color: #FF6348;">Caractéristiques des flux :</h2>
     * <ul>
     *     <li><span style="color: #5F27CD;">Flux A</span> : émet 3 éléments (A1, A2, A3) toutes les <strong>120ms</strong></li>
     *     <li><span style="color: #00D2D3;">Flux B</span> : émet 3 éléments (B1, B2, B3) toutes les <strong>200ms</strong></li>
     *     <li><span style="color: #FFA502;">Flux C</span> : émet 3 éléments (C1, C2, C3) toutes les <strong>80ms</strong></li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">Comportement de concat() :</h2>
     * <ul>
     *     <li>Exécution <strong style="color: #EE5A6F;">SÉQUENTIELLE</strong> : chaque flux attend la complétion du précédent</li>
     *     <li>Ordre <strong style="color: #26DE81;">GARANTI</strong> : toujours A puis B puis C, peu importe les délais</li>
     *     <li>Pas de parallélisme : <em style="color: #A5B1C2;">un seul flux actif à la fois</em></li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">Ordre d'émission garanti :</h2>
     * <p style="color: #4B7BEC; font-weight: bold;">
     * A1 → A2 → A3 → B1 → B2 → B3 → C1 → C2 → C3
     * </p>
     *
     * <h2 style="color: #FF6348;">Durée totale approximative :</h2>
     * <ul>
     *     <li>Flux A : 3 * 120ms = <strong style="color: #5F27CD;">360ms</strong></li>
     *     <li>Flux B : 3 * 200ms = <strong style="color: #00D2D3;">600ms</strong></li>
     *     <li>Flux C : 3 * 80ms = <strong style="color: #FFA502;">240ms</strong></li>
     *     <li>Total : <strong style="color: #26DE81;">~1200ms</strong></li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">Cas d'usage typiques :</h2>
     * <ul>
     *     <li>Traitement de tâches dans un ordre strict (étapes d'un workflow)</li>
     *     <li>Chargement de données par priorité (cache → DB locale → API distante)</li>
     *     <li>Opérations dépendantes où chaque flux doit terminer avant le suivant</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">Différence avec merge() :</h2>
     * <p><strong style="color: #10AC84;">concat()</strong> préserve l'ordre et attend la complétion,
     * alors que <strong style="color: #FF9FF3;">merge()</strong> émet dès qu'une valeur est disponible (parallèle).</p>
     */
    private static void concatPattern() {
        var a = Flux.just("A1", "A2", "A3").delayElements(Duration.ofMillis(120));
        var b = Flux.just("B1", "B2", "B3").delayElements(Duration.ofMillis(200));
        var c = Flux.just("C1", "C2", "C3").delayElements(Duration.ofMillis(80));

        System.out.println("Concatenating (séquentiel, ordre conservé) :");
        Flux.concat(a, b, c)
                .subscribe(System.out::println);
    }

    /**
     * <h1 style="color: #2E86DE;">Démontre l'utilisation de l'opérateur combineLatest() pour combiner les dernières valeurs émises</h1>
     *
     * <p>Cette méthode illustre comment <strong style="color: #C44569;">combineLatest()</strong> émet une nouvelle combinaison chaque fois
     * que l'un des flux sources émet une valeur, en utilisant la dernière valeur connue de l'autre flux.</p>
     *
     * <h2 style="color: #FF6348;">📊 Caractéristiques des flux :</h2>
     * <ul>
     *     <li>Flux <span style="color: #5F27CD;">'stock'</span> : émet 3 valeurs (100, 101, 102) toutes les <strong>150ms</strong> 📈</li>
     *     <li>Flux <span style="color: #00D2D3;">'volume'</span> : émet 3 valeurs (200, 201, 202) toutes les <strong>300ms</strong> 📊</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">🔄 Comportement de combineLatest() :</h2>
     * <ul>
     *     <li>Attend que <strong style="color: #EE5A6F;">TOUS</strong> les flux aient émis au moins <strong>UNE</strong> valeur avant de commencer ⏳</li>
     *     <li>Émet à chaque nouvelle valeur de <em style="color: #26DE81;">n'importe quel flux</em> ⚡</li>
     *     <li>Combine toujours avec la <strong style="color: #C44569;">DERNIÈRE</strong> valeur des autres flux 🔄</li>
     *     <li>Exécution <strong style="color: #26DE81;">parallèle</strong> des flux sources</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">⏱️ Séquence d'émission attendue :</h2>
     * <ol style="color: #4B7BEC;">
     *     <li><strong>t=150ms</strong> : stock émet 100 <em style="color: #A5B1C2;">(attend encore volume)</em></li>
     *     <li><strong>t=300ms</strong> : volume émet 200 → combine → <span style="color: #26DE81;">"Stock: 100 Volume: 200"</span> ✅</li>
     *     <li><strong>t=300ms</strong> : stock émet 101 → combine → <span style="color: #26DE81;">"Stock: 101 Volume: 200"</span> ✅</li>
     *     <li><strong>t=450ms</strong> : stock émet 102 → combine → <span style="color: #26DE81;">"Stock: 102 Volume: 200"</span> ✅</li>
     *     <li><strong>t=600ms</strong> : volume émet 201 → combine → <span style="color: #26DE81;">"Stock: 102 Volume: 201"</span> ✅</li>
     *     <li><strong>t=900ms</strong> : volume émet 202 → combine → <span style="color: #26DE81;">"Stock: 102 Volume: 202"</span> ✅</li>
     * </ol>
     *
     * <p><strong style="color: #C44569;">📊 Total d'émissions : 5 combinaisons</strong></p>
     *
     * <h2 style="color: #FF6348;">💡 Cas d'usage typiques :</h2>
     * <ul>
     *     <li>Tableaux de bord en temps réel (prix + volume, température + humidité) 📊🌡️</li>
     *     <li>Calculs dépendant de plusieurs sources de données changeantes 📈</li>
     *     <li>Formulaires réactifs où le résultat dépend de plusieurs champs 📝</li>
     *     <li>Synchronisation d'états de plusieurs composants 🔄</li>
     *     <li>Trading algorithmique (combiner prix, volume, indicateurs) 💹</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">⚡ Différence avec zip() :</h2>
     * <p><strong style="color: #10AC84;">zip()</strong> attend un élément de chaque flux pour créer une paire,
     * alors que <strong style="color: #C44569;">combineLatest()</strong> émet à chaque changement en réutilisant les dernières valeurs.</p>
     */
    private static void combineLatestPattern() {
        var stock = Flux.just(100, 101, 102).delayElements(Duration.ofMillis(150));
        var volume = Flux.just(200, 201, 202).delayElements(Duration.ofMillis(300));

        System.out.println("Combining Latest :");
        Flux.combineLatest(stock, volume, (s, v) -> "Stock: " + s + " Volume: " + v)
                .subscribe(System.out::println);
    }

    //AIzaSyBN8T-tNTKl1Z8fWCZkJAtfRSA0jL5bIo8 -- a utiliser plus tard
}
