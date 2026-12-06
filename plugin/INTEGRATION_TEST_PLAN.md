# Plan de validation en environnement réel

Ce plan complète les tests simulés de la CI. Il doit être exécuté sur une instance de test HolyArrs et qBittorrent, jamais directement sur une bibliothèque de production.

## 1. Préparer un environnement isolé

- [ ] Utiliser une instance HolyArrs de test et un compte propriétaire dédié.
- [ ] Utiliser un qBittorrent de test avec un répertoire de téléchargement temporaire.
- [ ] Ne placer dans ce répertoire que des médias de test dont l'utilisation est autorisée.
- [ ] Monter les volumes de téléchargement dans le conteneur du plugin en lecture seule.
- [ ] Monter le dossier de données du plugin en lecture/écriture et vérifier sa persistance après recréation du conteneur.
- [ ] Autoriser explicitement l'hôte et le port qBittorrent dans les permissions réseau HolyArrs.
- [ ] Configurer les correspondances de chemins si les chemins vus par qBittorrent et le plugin diffèrent.
- [ ] Commencer impérativement en mode `observe`.
- [ ] Conserver une copie des réglages qBittorrent initiaux et des journaux de démarrage.

## 1 bis. Installer la version de développement

- [ ] Dans HolyArrs, ouvrir **Plugins → Ajouter (+) → Build with code → Turn on developer mode**.
- [ ] Récupérer l'artefact CI correspondant à l'architecture Linux du serveur : `forced-detect-linux-amd64`, `forced-detect-linux-arm64` ou `forced-detect-linux-arm7`. Le binaire est construit sans cgo ; le rendre exécutable après extraction.
- [ ] Créer `/config/plugins/_dev/forced-detect/` dans le dossier de configuration HolyArrs (adapter le chemin si le dossier de configuration n'est pas celui du conteneur Docker).
- [ ] Copier le binaire sous le nom exact `plugin` et `holyarrs-plugin.json` dans ce dossier. Le nom du dossier doit correspondre à l'identifiant `forced-detect`.
- [ ] Sur la page Plugins, choisir **Install from folder**, puis approuver les accès affichés. L'extension reste marquée comme non signée en mode développeur.
- [ ] Pour qBittorrent sur le réseau local, utiliser un nom DNS local autorisé par HolyArrs (plutôt qu'une adresse IP numérique) et ajouter ce serveur dans **Also allow your own server** / l'autorisation d'hôte du plugin. Renseigner exactement ce nom et le port dans l'adresse qBittorrent du plugin.
- [ ] Si le binaire est remplacé, recopier le fichier `plugin` puis sélectionner **Reload** dans HolyArrs.
- [ ] À la fin des essais, arrêter puis retirer le plugin de développement et désactiver le mode développeur si aucun autre plugin n'en a besoin.

Le mode développeur exécute le même bac à sable et conserve les permissions approuvées, mais le plugin est non signé, ne reçoit pas de mise à jour automatique et ne démarre que tant que ce mode est actif. Ne jamais utiliser un binaire d'une autre architecture.


## 2. Vérifier la configuration et les permissions

- [ ] Vérifier les diagnostics de démarrage HolyArrs et qBittorrent.
- [ ] Vérifier que le plugin ne peut lire que les volumes explicitement autorisés.
- [ ] Vérifier que le montage des volumes est bien en lecture seule depuis le conteneur du plugin.
- [ ] Vérifier qu'un chemin hors volume autorisé ou une sortie par lien symbolique est refusé.
- [ ] Vérifier que les secrets, cookies et jetons n'apparaissent pas dans les journaux.
- [ ] Vérifier que la page Forced Detect affiche les inspections persistées.

## 3. Valider le cycle sans action destructive

En mode `observe`, les décisions doivent être enregistrées sans pause, suppression ni recherche de remplacement.

- [ ] Ajouter un torrent de test avec un fichier Matroska dont les métadonnées sont disponibles dès le début.
- [ ] Vérifier la réception de `download.grab`, la corrélation avec le bon identifiant HolyArrs et le bon hash qBittorrent.
- [ ] Vérifier que seules les premières/dernières pièces sont temporairement priorisées.
- [ ] Vérifier que le mode séquentiel initial n'est jamais modifié.
- [ ] Vérifier la restauration des réglages qBittorrent après inspection.
- [ ] Vérifier que les métadonnées, les pistes et la décision sont visibles dans la page de suivi.
- [ ] Répéter avec un MP4 dont la boîte `moov` est placée à la fin.
- [ ] Répéter avec un téléchargement incomplet : le plugin doit attendre des pièces vérifiées et ne doit pas interpréter des métadonnées absentes comme des pistes absentes.
- [ ] Redémarrer le conteneur pendant l'attente, puis vérifier la reprise depuis `pending-grabs.json` et la restauration des options qBittorrent.
- [ ] Couper temporairement l'accès réseau à qBittorrent, vérifier que l'événement reste en attente, puis rétablir l'accès et vérifier la reprise.
- [ ] Vérifier les cas ambigus (plusieurs fichiers vidéo dominants, conteneur non pris en charge, pistes/langues inconnues) : ils doivent conduire à REVIEW, jamais à un REJECT déduit.

## 4. Vérifier les décisions en mode enforce

Ne passer en mode `enforce` qu'après validation complète de la section précédente. Utiliser exclusivement des torrents sacrifiables dans le répertoire temporaire : une décision REJECT demande à HolyArrs de supprimer le téléchargement et ses fichiers puis de rechercher un remplacement.

- [ ] PASS : vérifier que le téléchargement continue normalement et que les réglages qBittorrent sont restaurés.
- [ ] REVIEW : vérifier que le téléchargement est mis en pause et que les raisons sont visibles.
- [ ] REVIEW déjà en pause avant l'intervention : vérifier que Forced Detect ne revendique pas cette pause et ne propose pas de reprise.
- [ ] REVIEW mis en pause par Forced Detect : vérifier que seule une action humaine explicite dans la page peut demander la reprise.
- [ ] REJECT : avec un torrent de test jetable, vérifier le refus HolyArrs, la suppression attendue et la demande de recherche suivante.
- [ ] Redémarrer après chaque action distante et vérifier qu'aucune action destructive n'est répétée.
- [ ] Vérifier que les alertes REVIEW/REJECT sont envoyées et que leur état est persisté.

## 5. Vérifier les incidents et la restauration

- [ ] Interrompre le plugin après création d'un snapshot qBittorrent, puis redémarrer : les réglages initiaux doivent être restaurés.
- [ ] Simuler une panne qBittorrent pendant la restauration : le snapshot doit rester présent jusqu'à restauration complète.
- [ ] Simuler une réponse réseau perdue après que qBittorrent a effectivement appliqué la restauration : après redémarrage, Forced Detect doit relire l'état réel, ne pas rejouer la bascule et ne supprimer le snapshot qu'après confirmation.
- [ ] Simuler une panne temporaire de l'API HolyArrs : les actions et notifications en attente doivent rester récupérables.
- [ ] Vérifier la réconciliation périodique après un événement manqué.
- [ ] Vérifier qu'un événement déjà traité mais rejoué ne provoque ni nouvelle analyse inutile ni double action.
- [ ] Vérifier l'arrêt propre du plugin : les réglages qBittorrent temporaires doivent être restaurés lorsque l'API est disponible.

## 6. Compte rendu de validation

Pour chaque exécution, consigner :

- Versions exactes de HolyArrs, du plugin, de qBittorrent et de sa Web API.
- Architecture et mode de déploiement.
- Volumes autorisés (sans exposer de chemins sensibles dans un rapport public).
- Résultat attendu, résultat observé et extrait de journal expurgé pour chaque cas.
- État qBittorrent avant/après, notamment le mode séquentiel et la priorité première/dernière pièce.
- Redémarrages et interruptions testés.
- Toute différence entre le comportement simulé de la CI et le comportement réel.

La validation réelle ne peut être déclarée réussie qu'après exécution et consignation de tous les cas applicables. Tant que ce plan n'a pas été exécuté, Forced Detect reste expérimental et ne doit pas être utilisé en production.
