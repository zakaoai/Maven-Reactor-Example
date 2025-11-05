package com.example.samplemain;

import reactor.core.publisher.Flux;

import java.time.Duration;

public class HotVsCold {

    public static void main(String[] args) throws InterruptedException {
        System.out.println("1) Cold Publisher — chaque abonné reçoit sa propre séquence");
        coldExample();

        System.out.println("2) Hot Publisher — flux partagé entre abonnés");
        hotExample();
    }


    /**
     * <h1 style="color: #2E86DE;">Démontre un Hot Publisher - Flux partagé entre tous les abonnés</h1>
     *
     * <p>Cette méthode illustre les <strong style="color: #FF6348;">Hot Publishers</strong>, des flux qui émettent
     * indépendamment du nombre d'abonnés. Les abonnés <em>partagent le même flux</em> et ne reçoivent que les valeurs
     * émises <strong style="color: #EE5A6F;">après</strong> leur abonnement (sauf si <code>replay()</code> est utilisé).</p>
     *
     * <h2 style="color: #FF6348;">🔥 Caractéristiques d'un Hot Publisher :</h2>
     * <ul>
     *     <li><strong style="color: #EE5A6F;">Multicast</strong> : Un seul flux partagé entre tous les abonnés 📡</li>
     *     <li><strong style="color: #EE5A6F;">Émission continue</strong> : Produit des valeurs même sans abonné (selon config) ⚡</li>
     *     <li><strong style="color: #EE5A6F;">Pas de replay complet</strong> : Les nouveaux abonnés "ratent" les valeurs passées ⏩</li>
     *     <li><strong style="color: #26DE81;">Ressources partagées</strong> : Une seule source de données pour tous 🔗</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">⚙️ Configuration du flux Hot :</h2>
     * <ul>
     *     <li><code style="color: #5F27CD;">Flux.range(1, 5)</code> : Génère les entiers de 1 à 5</li>
     *     <li><code style="color: #FFA502;">delayElements(400ms)</code> : Délai de <strong>400ms</strong> entre chaque émission ⏱️</li>
     *     <li><code style="color: #C44569;">replay(2)</code> : Conserve les <strong>2 derniers</strong> éléments pour les nouveaux abonnés 🔄</li>
     *     <li><code style="color: #26DE81;">autoConnect(1)</code> : Démarre l'émission dès le <strong>1er abonné</strong> 🚀</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">🔧 Opérateurs Hot expliqués :</h2>
     *
     * <h3 style="color: #C44569;">📦 replay(2) :</h3>
     * <ul>
     *     <li>Met en cache les <strong>2 derniers éléments</strong> émis</li>
     *     <li>Les nouveaux abonnés reçoivent immédiatement ces 2 éléments en cache</li>
     *     <li>Puis reçoivent les émissions suivantes en temps réel</li>
     *     <li>Sans <code>replay()</code>, les nouveaux abonnés ne recevraient QUE les futures émissions</li>
     * </ul>
     *
     * <h3 style="color: #26DE81;">🚦 autoConnect(1) :</h3>
     * <ul>
     *     <li>Démarre l'émission du flux dès qu'il y a <strong>1 abonné</strong></li>
     *     <li>Le flux continue d'émettre même si tous les abonnés se désabonnent ⚠️</li>
     *     <li>Alternative : <code style="color: #FFA502;">refCount(1)</code> arrête le flux si tous se désabonnent 🔌</li>
     *     <li>Alternative : <code style="color: #00D2D3;">share()</code> = <code>publish().refCount(1)</code> raccourci 🎯</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">⏱️ Timeline d'exécution détaillée :</h2>
     *
     * <pre style="color: #4B7BEC;">
     * t=0s       → Sub 1 s'abonne → Flux démarre (autoConnect(1))
     * t=0.4s     → Émet 1 → Sub 1 : 1 ✅
     * t=0.8s     → Émet 2 → Sub 1 : 2 ✅
     * t=1.2s     → Émet 3 → Sub 1 : 3 ✅
     * t=1.6s     → Émet 4 → Sub 1 : 4 ✅
     *
     * t=2s       → Sub 2 s'abonne 👈 <strong style="color: #FF6348;">Moment clé!</strong>
     *            → Sub 2 reçoit immédiatement les 2 derniers du cache (3 et 4)
     *            → Sub 2 : 3 ♻️ (rejoue depuis replay)
     *            → Sub 2 : 4 ♻️ (rejoue depuis replay)
     *
     * t=2.0s     → Émet 5 → Sub 1 : 5 ✅
     *                      → Sub 2 : 5 ✅ (en temps réel)
     *
     * t=2.0s     → Flux complète 🏁
     * </pre>
     *
     * <h2 style="color: #FF6348;">🖨️ Sortie attendue :</h2>
     * <pre style="color: #4B7BEC;">
     * 2) Hot Publisher — flux partagé entre abonnés
     * Sub 1 : 1
     * Sub 1 : 2
     * Sub 1 : 3
     * Sub 1 : 4
     * Sub 2 : 3    👈 <strong style="color: #C44569;">Replay des 2 derniers éléments</strong>
     * Sub 2 : 4    👈 <strong style="color: #C44569;">Replay</strong>
     * Sub 1 : 5
     * Sub 2 : 5    👈 <strong style="color: #26DE81;">En temps réel maintenant</strong>
     * </pre>
     *
     * <h2 style="color: #FF6348;">🔍 Observations clés :</h2>
     * <ul>
     *     <li><strong style="color: #EE5A6F;">Pas de restart</strong> : Sub 2 ne redémarre PAS la séquence depuis 1 ❌</li>
     *     <li><strong style="color: #C44569;">Replay partiel</strong> : Sub 2 reçoit les 2 derniers (3, 4) grâce à <code>replay(2)</code> ♻️</li>
     *     <li><strong style="color: #26DE81;">Partage en temps réel</strong> : Les deux reçoivent 5 simultanément 🔗</li>
     *     <li><strong style="color: #5F27CD;">Une seule source</strong> : Le flux n'est exécuté qu'une fois, pas deux 🎯</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">🎛️ Variantes de configuration (commentées dans le code) :</h2>
     *
     * <h3 style="color: #FFA502;">Sans replay() - publish().autoConnect(1) :</h3>
     * <ul>
     *     <li>Sub 2 ne recevrait QUE la valeur 5 (pas de cache)</li>
     *     <li>Les valeurs 1, 2, 3, 4 sont "perdues" pour Sub 2 🗑️</li>
     * </ul>
     *
     * <h3 style="color: #00D2D3;">Avec refCount(1) au lieu de autoConnect(1) :</h3>
     * <ul>
     *     <li>Si tous les abonnés se désabonnent, le flux s'arrête 🔌</li>
     *     <li>Un nouvel abonnement redémarrerait le flux depuis le début ♻️</li>
     * </ul>
     *
     * <h3 style="color: #26DE81;">Avec share() :</h3>
     * <ul>
     *     <li>Raccourci pour <code>publish().refCount(1)</code> 🎯</li>
     *     <li>Pas de replay, démarre au premier abonné, s'arrête quand le dernier part</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">💡 Cas d'usage typiques des Hot Publishers :</h2>
     * <ul>
     *     <li><strong>WebSocket / SSE</strong> : Flux d'événements serveur partagé entre clients 🌐</li>
     *     <li><strong>Capteurs IoT</strong> : Stream de données en temps réel (température, etc.) 🌡️</li>
     *     <li><strong>Prix boursiers</strong> : Flux de cotations partagé entre traders 💹</li>
     *     <li><strong>Notifications</strong> : Système de push notif pour plusieurs listeners 🔔</li>
     *     <li><strong>Events UI</strong> : Flux de clics/touches clavier partagé 🖱️</li>
     *     <li><strong>Logs système</strong> : Stream de logs distribué à plusieurs dashboards 📊</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">📊 Analogie :</h2>
     * <p style="color: #4B7BEC;">Un Hot Publisher est comme une <strong style="color: #FF6348;">diffusion TV en direct</strong> 📺 :
     * Le programme démarre à une heure fixe. Si vous allumez la TV en retard, vous ne voyez que ce qui est diffusé
     * <em>après</em> votre arrivée. Avec <code>replay()</code>, c'est comme si on vous montrait les 2 dernières minutes
     * que vous avez ratées avant de continuer en direct.</p>
     *
     * <h2 style="color: #FF6348;">⚡ Différence avec Cold Publisher :</h2>
     * <table border="1" style="border-collapse: collapse;">
     *     <tr style="background-color: #F8F9FA;">
     *         <th>Critère</th>
     *         <th><span style="color: #5F27CD;">Cold</span></th>
     *         <th><span style="color: #FF6348;">Hot</span></th>
     *     </tr>
     *     <tr>
     *         <td><strong>Démarrage</strong></td>
     *         <td>À l'abonnement</td>
     *         <td>Indépendant des abonnements</td>
     *     </tr>
     *     <tr>
     *         <td><strong>Données reçues</strong></td>
     *         <td>Toutes depuis le début</td>
     *         <td>Seulement après abonnement</td>
     *     </tr>
     *     <tr>
     *         <td><strong>Partage</strong></td>
     *         <td>❌ Chacun sa séquence</td>
     *         <td>✅ Flux partagé</td>
     *     </tr>
     *     <tr>
     *         <td><strong>Exemple</strong></td>
     *         <td>Netflix (VOD) 📺</td>
     *         <td>TV en direct 📡</td>
     *     </tr>
     * </table>
     *
     * <p><strong style="color: #EE5A6F;">⚠️ Important :</strong> Les Hot Publishers consomment des ressources même sans abonné actif.
     * Utilisez <code>refCount()</code> si vous voulez libérer les ressources quand personne n'écoute.</p>
     *
     * @throws InterruptedException Si le thread est interrompu pendant les sleep()
     */
    private static void hotExample() throws InterruptedException {
        var hot = Flux.range(1, 5)
                .delayElements(Duration.ofMillis(400))
//              .publish()
                .replay(2)        // conserve les 2 derniers éléments pour nouveaux abonnés
                .autoConnect(1) // commence à émettre dès le 1er abonné
//              .refCount(1)
//              .share()
                ;


        hot.subscribe(i -> System.out.println("Sub 1 : " + i));
        Thread.sleep(Duration.ofSeconds(2));
        hot.subscribe(i -> System.out.println("Sub 2 : " + i));
        Thread.sleep(Duration.ofSeconds(5));
    }

    /**
     * <h1 style="color: #2E86DE;">Démontre un Cold Publisher - Chaque abonné reçoit sa propre séquence indépendante</h1>
     *
     * <p>Cette méthode illustre le comportement par défaut de Reactor : les <strong style="color: #5F27CD;">Cold Publishers</strong>.
     * Chaque abonnement déclenche une <em>nouvelle exécution complète</em> de la source, garantissant que chaque abonné
     * reçoit toutes les valeurs depuis le début, indépendamment du moment où il s'abonne.</p>
     *
     * <h2 style="color: #FF6348;">❄️ Caractéristiques d'un Cold Publisher :</h2>
     * <ul>
     *     <li><strong style="color: #26DE81;">Unicast</strong> : Chaque abonné a sa propre source de données indépendante 🔒</li>
     *     <li><strong style="color: #26DE81;">Réactivité pure</strong> : La production ne démarre que lors d'un abonnement ⏸️</li>
     *     <li><strong style="color: #26DE81;">Séquence complète</strong> : Chaque abonné reçoit toutes les valeurs depuis le début ♻️</li>
     *     <li><strong style="color: #26DE81;">Isolation</strong> : Les abonnés ne s'influencent pas mutuellement 🚧</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">⚙️ Configuration du flux :</h2>
     * <ul>
     *     <li><code style="color: #5F27CD;">Flux.range(1, 10)</code> : Génère les entiers de 1 à 10</li>
     *     <li><code style="color: #FFA502;">delayElements(Duration.ofSeconds(1))</code> : Délai de <strong>1 seconde</strong> entre chaque émission ⏱️</li>
     *     <li>Durée totale par abonné : <strong>~10 secondes</strong></li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">⏱️ Timeline d'exécution :</h2>
     *
     * <h3 style="color: #5F27CD;">📍 Abonné 1 (Sub 1) - t=0s</h3>
     * <pre style="color: #4B7BEC;">
     * t=0s     → Subscription → Démarre sa propre séquence
     * t=1s     → Sub 1 : 1
     * t=2s     → Sub 1 : 2    👈 <em style="color: #FFA502;">Sub 2 s'abonne ICI</em>
     * t=3s     → Sub 1 : 3
     * t=4s     → Sub 1 : 4
     * t=5s     → Sub 1 : 5
     * ...
     * t=10s    → Sub 1 : 10   → Complète ✅
     * </pre>
     *
     * <h3 style="color: #00D2D3;">📍 Abonné 2 (Sub 2) - t=2s</h3>
     * <pre style="color: #4B7BEC;">
     * t=2s     → Subscription → Démarre SA PROPRE séquence depuis le début ♻️
     * t=3s     → Sub 2 : 1    (commence à 1, pas à 3!)
     * t=4s     → Sub 2 : 2
     * t=5s     → Sub 2 : 3
     * t=6s     → Sub 2 : 4
     * t=7s     → Sub 2 : 5    👈 <em style="color: #A5B1C2;">Thread.sleep(5s) se termine ICI</em>
     * ...      → (continue après la fin du main)
     * t=12s    → Sub 2 : 10   → Complète ✅
     * </pre>
     *
     * <h2 style="color: #FF6348;">🖨️ Sortie attendue (extrait) :</h2>
     * <pre style="color: #4B7BEC;">
     * cold exemple : Each sub has its own sequence
     * Sub 1 : 1
     * Sub 1 : 2
     * Sub 2 : 1    👈 <strong style="color: #26DE81;">Sub 2 démarre à 1, pas à 3!</strong>
     * Sub 1 : 3
     * Sub 2 : 2
     * Sub 1 : 4
     * Sub 2 : 3
     * Sub 1 : 5
     * Sub 2 : 4
     * ...
     * </pre>
     *
     * <h2 style="color: #FF6348;">🔍 Observations clés :</h2>
     * <ul>
     *     <li><strong style="color: #EE5A6F;">Pas de partage</strong> : Sub 2 ne "rejoint" pas Sub 1, il démarre sa propre séquence 🔄</li>
     *     <li><strong style="color: #26DE81;">Émissions entrelacées</strong> : Les deux séquences progressent en parallèle 🔀</li>
     *     <li><strong style="color: #5F27CD;">Indépendance totale</strong> : Si Sub 1 annule, Sub 2 continue normalement 🚦</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">💡 Cas d'usage typiques des Cold Publishers :</h2>
     * <ul>
     *     <li><strong>Requêtes HTTP</strong> : Chaque abonné déclenche sa propre requête 🌐</li>
     *     <li><strong>Lecture de fichiers</strong> : Chaque abonné lit le fichier depuis le début 📄</li>
     *     <li><strong>Requêtes base de données</strong> : Chaque abonné exécute sa propre query 🗄️</li>
     *     <li><strong>Génération de données</strong> : range(), interval() avec auto-démarrage 🔢</li>
     *     <li><strong>Calculs à la demande</strong> : La computation ne se fait qu'à l'abonnement 🧮</li>
     * </ul>
     *
     * <h2 style="color: #FF6348;">📊 Analogie :</h2>
     * <p style="color: #4B7BEC;">Un Cold Publisher est comme une <strong style="color: #5F27CD;">vidéo on-demand (Netflix)</strong> 📺 :
     * Chaque spectateur démarre le film depuis le début quand il veut, et peut mettre pause/reprendre indépendamment des autres.</p>
     *
     * <h2 style="color: #FF6348;">⚡ Différence avec Hot Publisher :</h2>
     * <p>Voir <code style="color: #FF6348;">hotExample()</code> pour le comportement opposé où les abonnés
     * <strong style="color: #EE5A6F;">partagent le même flux</strong> et ne reçoivent que les valeurs émises après leur abonnement.</p>
     *
     * @throws InterruptedException Si le thread est interrompu pendant les sleep()
     */
    private static void coldExample() throws InterruptedException {
        System.out.println("cold exemple : Each sub has its own sequence");
        var coldFlux = Flux.range(1, 10).delayElements(Duration.ofSeconds(1));
        coldFlux.subscribe(i -> System.out.println("Sub 1 : " + i));
        Thread.sleep(Duration.ofSeconds(2));
        coldFlux.subscribe(v -> System.out.println("Sub 2 : " + v));
        Thread.sleep(Duration.ofSeconds(5));
    }

}
