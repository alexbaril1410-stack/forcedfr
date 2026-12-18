# Forced Detect

Plugin HolyArrs destiné à contrôler les pistes audio et les sous-titres d'une release avant la fin de son téléchargement.

## État actuel

Le plugin dispose maintenant d'un client HTTP HolyArrs authentifié, lit la vue des téléchargements, corrèle un événement `download.grab` à une ligne active par identifiant de titre (et, pour les séries, par recoupement des identifiants d'épisodes), puis interroge qBittorrent par empreinte et récupère la liste de fichiers ainsi que leurs plages de pièces déclarées. La session qBittorrent utilise le cookie Web API, avec prise en charge des réponses de connexion `200 Ok.` et `204 No Content` des versions récentes. Après connexion, le plugin lit `app/version` et `app/webapiVersion` ; il refuse de considérer la session comme prête si la version de l’API est absente, malformée ou inférieure au niveau 2.0 requis. Les capacités des endpoints sont ensuite confirmées par leurs réponses réelles, sans supposer qu’une fonction non vérifiée est disponible. Pendant une inspection, les informations du torrent sont relues avant et après la lecture des fichiers, de la géométrie des pièces et de leur état. Si le torrent est déplacé, sa disposition change ou le nombre de pièces ne correspond pas à la géométrie annoncée, l'inspection est différée et le grab reste en attente ; les changements normaux de progression sont tolérés. La réconciliation qBittorrent s'exécute indépendamment de la disponibilité de l'API HolyArrs. Elle vérifie les snapshots d'options laissés par une inspection interrompue : un snapshot n'est nettoyé qu'après confirmation que le torrent a disparu ; les erreurs réseau préservent les sauvegardes. Le plugin lit aussi les plages de pièces des fichiers et l'état de chaque pièce, et sait déterminer si le début d'un fichier est effectivement disponible avant toute lecture. Des commandes idempotentes permettent de lire et restaurer les options qBittorrent. Avant l'inspection, le plugin sauvegarde les réglages initiaux dans `torrent-options.json` et active uniquement la priorité première/dernière pièce ; il ne force jamais le téléchargement séquentiel, afin de préserver la santé de l'essaim. La priorité temporaire est restaurée après analyse ou au redémarrage/à l'arrêt ; toute préférence séquentielle préexistante est conservée. Les sessions qBittorrent sont invalidées après une réponse 401/403. Les lectures peuvent être réauthentifiées et rejouées ; les commandes de modification non idempotentes (bascule de priorité) ne sont jamais rejouées automatiquement. La réconciliation suivante se reconnecte, relit l'état distant et n'applique une bascule que si elle est réellement nécessaire. La réconciliation périodique inventorie les torrents actifs et réessaie les événements `download.grab` conservés après une panne temporaire. Si HolyArrs signale plus de 1 000 événements manqués, le plugin persiste ce besoin puis reconstruit une file de travail à partir des téléchargements torrent actifs qui ne possèdent pas encore d'inspection ; chaque téléchargement est ciblé par son identifiant HolyArrs exact, sans ambiguïté entre plusieurs releases d'un même titre. La réconciliation reste en attente si l'inventaire échoue ou dépasse la limite de sécurité de 500 lignes. À ce stade, le plugin lit et analyse les préfixes/suffixes vérifiés des fichiers Matroska/EBML et MP4, puis persiste les résultats dans `inspections.json`. Le moteur déterministe compare maintenant les pistes aux critères configurés. Le mode « observe » est activé par défaut : il enregistre les décisions sans appeler d'action distante. En mode « enforce », PASS laisse le téléchargement suivre son cours normal après restauration des réglages qBittorrent, REJECT appelle l'API HolyArrs pour refuser la release, supprimer le téléchargement et rechercher un remplacement, et REVIEW met le téléchargement en pause. Un téléchargement déjà en pause reste inchangé. Le plugin ne le reprend pas automatiquement : la page native Forced Detect affiche une action « Valider et reprendre le téléchargement » uniquement pour les REVIEW que le plugin a lui-même mis en pause. Le clic appelle la route officielle de reprise HolyArrs depuis le pont sécurisé de la page ; le résultat est affiché et aucun bouton n'est proposé si le téléchargement était déjà en pause avant l'intervention du plugin. Les alertes REVIEW/REJECT sont envoyées et leur état est persisté. Les actions en attente sont réessayées à chaque réconciliation, ce qui permet de passer du mode observation au mode enforce sans perdre les décisions déjà prises. À chaque réconciliation, le plugin vérifie l'état rapporté par HolyArrs et enregistre `resumed_manually` lorsque le téléchargement précédemment mis en pause par Forced Detect est de nouveau actif. Les essais sur instance réelle restent à valider. Lorsque les clés API Groq et Brave Search sont renseignées, le plugin n'interroge l'IA qu'après une non-conformité détectée techniquement. Il recherche des informations sur le titre et son édition avec Brave Search, puis transmet à Groq le contexte HolyArrs (synopsis, langue originale, genres, année et durée), le nom de la release, les critères linguistiques sélectionnés, les pistes détectées et les anomalies. Groq décide si l'écart est normal, anormal ou indéterminé. Une confiance insuffisante, une réponse incertaine ou une erreur conduit à REVIEW. Aucun fichier vidéo ni chemin local n'est transmis. La validation humaine des cas REVIEW est disponible dans la page native. D'autres fournisseurs IA et les essais d'intégration sur une instance réelle restent à développer. Le plugin ne doit pas être utilisé en production avant validation complète des tests et essais d'intégration.

## Configuration prévue

- Jusqu'à dix volumes de téléchargement qBittorrent, autorisés en lecture seule dans les permissions du plugin.
- Adresse de l'interface Web qBittorrent.
- Identifiant et mot de passe qBittorrent, enregistrés dans les réglages sécurisés de HolyArrs.
- Hôte qBittorrent ajouté à la liste des hôtes autorisés par HolyArrs.
- Mode de fonctionnement : `observe` (par défaut, aucune action distante) ou `enforce` (refus/recherche suivante et pause des cas REVIEW).
- Langues audio et langues de sous-titres forcés attendues, sous forme de codes séparés par des virgules.
- Facultatif : clés API Groq et Brave Search (champs secrets), modèle Groq, nombre de résultats Brave et seuil de confiance. Les hôtes `api.groq.com` et `api.search.brave.com` doivent être autorisés dans les permissions réseau HolyArrs.

Le chemin choisi dans les permissions doit correspondre à un chemin réellement visible depuis l'environnement du plugin. Si qBittorrent voit `/downloads` alors que le plugin voit un autre chemin, renseigner la correspondance dans le réglage « Correspondance des chemins qBittorrent », une ligne par volume au format `chemin_qBittorrent=chemin_autorisé_plugin`. La cible doit rester dans un volume approuvé.

Le manifeste demande uniquement les permissions nécessaires aux opérations réellement utilisées : lecture des titres et téléchargements, contrôle/pause, suppression d'une release rejetée, notifications et page d'inspection. Il ne demande pas les permissions de contrôle direct des clients torrent via l'API HolyArrs, car qBittorrent est interrogé directement par son Web API. Seul l'événement `download.grab` est souscrit.

## Décisions d'architecture

- Les événements `download.*` sont reçus sur l'entrée standard du processus (et non par un serveur ou un long-poll du plugin). Le dernier identifiant traité est conservé dans le dossier de données.
- La vue `/api/v1/downloads/view` expose l'identifiant HolyArrs, l'identifiant du titre, l'identifiant du client torrent et l'empreinte. Une correspondance multiple est refusée plutôt que devinée.
- La connexion qBittorrent utilise `/api/v2/auth/login`, `/api/v2/app/version`, `/api/v2/app/webapiVersion` (niveau minimal 2.0), `/api/v2/torrents/info` et `/api/v2/torrents/files` et `/api/v2/torrents/pieceStates` ; les cookies de session ne sont jamais journalisés.
- Les requêtes qBittorrent utilisent explicitement le proxy réseau isolé fourni par HolyArrs (`HTTP_PROXY`/`HTTPS_PROXY`) ; les diagnostics d'erreur indiquent si la requête est passée par ce proxy ou a été envoyée directement, sans révéler ses identifiants. L'hôte qBittorrent doit être autorisé dans les hôtes personnels du plugin, avec son port.
- Les événements `download.grab` non traités sont conservés dans `pending-grabs.json` et réessayés lors de la réconciliation périodique.
- qBittorrent expose les plages de pièces des fichiers, la taille réelle des pièces et l'état de chaque pièce ; l'API permet d'activer le mode séquentiel et la priorité première/dernière pièce, mais pas de fixer directement une priorité arbitraire pour une plage de pièces.
- Les réglages qBittorrent initiaux sont sauvegardés avant modification et restaurés après inspection ; les snapshots sont aussi récupérés au démarrage et à l'arrêt. Une réponse réseau perdue après une bascule est traitée comme un résultat ambigu : le snapshot est conservé et l'état distant est relu avant toute tentative ultérieure. Les commandes de bascule ne sont pas rejouées après 401/403.
- Les décisions REVIEW mettent en pause le téléchargement via l'action HolyArrs `downloads.control` ; après une réponse positive, le plugin relit la vue des téléchargements et ne revendique la pause que si l'état `paused*` est confirmé. La page native propose une reprise explicite uniquement pour un téléchargement mis en pause par Forced Detect ; l'appel utilise `POST /api/v1/downloads/{id}/resume` par le pont de page sécurisé. Un téléchargement déjà en pause avant l'intervention du plugin n'est pas proposé à la reprise. Le plugin ne reprend jamais automatiquement un téléchargement après REVIEW.
- Les lectures partielles vérifient les pièces terminées et les chemins autorisés avant d'ouvrir le fichier ; les lectures sont limitées à 32 Mio par plage.
- Les résultats d'inspection sont conservés dans `inspections.json` avec les statuts internes `metadata_ready` ou `review_required`, la décision, ses raisons, l'évaluation Groq et les sources Brave Search, ainsi que l'état de l'action distante.
- Les réglages « Langues audio obligatoires » et « Langues de sous-titres forcés obligatoires » acceptent des codes de langue séparés par des virgules. La configuration vide ne valide aucune exigence : elle produit REVIEW pour éviter un PASS sans critères.
- L'analyse IA est facultative : clés Groq et Brave Search dans des champs secrets, modèle configurable (par défaut `openai/gpt-oss-120b`), langues audio et sous-titres sélectionnées dans HolyArrs et seuil de confiance configurable (0,80 par défaut).
- La requête IA ne transmet pas les fichiers ni les chemins de téléchargement. Elle transmet uniquement les métadonnées du titre, le nom de la release, les pistes détectées, les anomalies et les résultats documentaires Brave Search. La confiance renvoyée par le modèle est une estimation déclarative, pas une mesure statistiquement calibrée ; elle ne suffit pas à elle seule à valider un cas incertain.
- Le refus HolyArrs utilise les paramètres explicites de refus, suppression du téléchargement et recherche suivante. Avant un nouvel appel après redémarrage, le plugin vérifie que le téléchargement est toujours actif.
- Avant d'accepter un torrent, le chemin renvoyé par qBittorrent doit être résolu vers l'un des dossiers explicitement autorisés ; toute cible extérieure est refusée.

- Go pur, sans cgo ni exécutable externe.
- Événements HolyArrs complétés par une réconciliation périodique.
- Lecture seule des volumes médias.
- Les actions de pause, reprise et refus passent par les API prévues.
- Une analyse incomplète ou incertaine mène à REVIEW, jamais à un rejet automatique.
- Aucun connecteur propre à un tracker.

## Développement

Voir `ROADMAP.md` pour le suivi détaillé. Les tests unitaires et la vérification CI passent pour la corrélation des téléchargements, la session qBittorrent, la file de reprises et les compilations Linux amd64, arm64 et arm/v7. Le plan de validation sur une vraie instance HolyArrs/qBittorrent est détaillé dans [`INTEGRATION_TEST_PLAN.md`](INTEGRATION_TEST_PLAN.md) ; il doit être exécuté en environnement isolé avant toute utilisation en production.


## Analyse partielle — état du développement

Le plugin sait maintenant sélectionner prudemment un fichier vidéo candidat dans un torrent. Les torrents contenant plusieurs vidéos comparables restent volontairement ambigus et ne sont pas devinés.

Les briques de lecture partielle comprennent la lecture des propriétés de pièces qBittorrent, le calcul conservateur des octets contigus disponibles, la lecture limitée à 32 Mio dans un volume autorisé, le contrôle des liens symboliques et des parseurs EBML/Matroska et ISO BMFF/MP4. Le parseur MP4 recherche aussi `moov` dans le suffixe lorsque cette boîte est placée à la fin. Les informations extraites comprennent notamment les langues, codecs, drapeaux forcés explicitement signalés, dimensions, canaux audio, données couleur HDR et indicateurs Dolby Vision pris en charge.

Ces composants sont testés avec des données synthétiques et la CI, et le pipeline est branché à `download.grab`. Les décisions déterministes sont persistées ; les refus explicites déclenchent l'action HolyArrs de remplacement. REVIEW met le téléchargement en pause en mode `enforce`, sauf s'il était déjà en pause ; la page native propose une reprise humaine explicite pour les pauses déclenchées par le plugin. Le besoin réel de sous-titres forcés est évalué à partir du contexte du média avec une assistance Groq + Brave Search facultative. Le plugin ne constitue pas encore une intégration prête pour la production.


## Historique des décisions

Chaque dossier d'inspection conserve maintenant un historique des changements d'état : résultat d'analyse, décision PASS/REJECT/REVIEW, motifs et état de l'action HolyArrs (en attente, appliquée ou mise en pause). Les transitions identiques rejouées par la réconciliation ne créent pas de doublons. L'historique est enregistré avec le dossier dans `inspections.json`, de façon atomique, et les 100 dernières transitions par torrent sont conservées. Cette trace est destinée au diagnostic et à l'interface de suivi. Pour les décisions REVIEW effectivement mises en pause par le plugin, la page propose maintenant une reprise volontaire via HolyArrs ; les cas déjà en pause avant l'intervention du plugin restent sans bouton de reprise. La réconciliation enregistre ensuite l'état `resumed_manually` uniquement si HolyArrs confirme que le téléchargement est redevenu actif.


## Volumes et correspondance des chemins

HolyArrs peut autoriser jusqu'à dix dossiers de téléchargement en lecture seule. Le premier est transmis au plugin sous `HOLYARRS_PLUGIN_FOLDER_DOWNLOADS`, puis les suivants sous `HOLYARRS_PLUGIN_FOLDER_DOWNLOADS_2` à `HOLYARRS_PLUGIN_FOLDER_DOWNLOADS_10`. Chaque dossier doit être monté dans le conteneur du plugin et son chemin doit correspondre à celui configuré dans les permissions de l'extension. Les volumes secondaires sont facultatifs ; un volume non configuré n'est pas considéré comme autorisé.

Si qBittorrent et le plugin ne voient pas les téléchargements au même emplacement, utiliser une ligne par correspondance dans le réglage `qbittorrent_path_mappings` :

```text
/chemin/vu/par/qbittorrent=/chemin/autorise/dans/le/plugin
```

La partie gauche doit être le chemin absolu renvoyé par qBittorrent. La partie droite doit être un chemin absolu situé dans l'un des dossiers autorisés ci-dessus. La correspondance la plus précise est prioritaire. Une destination hors des volumes autorisés est refusée. Si les deux conteneurs partagent déjà le même chemin, aucune correspondance n'est nécessaire.

## Diagnostics au démarrage

Au démarrage, Forced Detect vérifie séparément :
- la présence de l'adresse et du jeton internes HolyArrs ;
- la disponibilité en lecture/écriture du dossier de données (où sont conservés les files d'attente et historiques) ;
- la présence et la possibilité de parcourir chaque volume de téléchargement ;
- la syntaxe et la sécurité des correspondances de chemins ;
- la présence d'une adresse Web API qBittorrent valide et des identifiants.

Il effectue également une première vérification distante : lecture de la liste des téléchargements HolyArrs et authentification qBittorrent avec lecture de la version Web API. En cas d'échec, le plugin continue de démarrer et réessaie lors des traitements/réconciliations suivants ; les contrôles ne déclenchent aucun refus de release à eux seuls.

| Message / situation | Vérification à effectuer |
|---|---|
| Volume absent ou non accessible | Vérifier le montage du dossier dans les permissions HolyArrs, le chemin du conteneur et les droits de lecture |
| Correspondance invalide | Vérifier le format absolu `source=destination` et que la destination est dans un volume autorisé |
| Hôte qBittorrent inaccessible | Autoriser l'hôte et le port qBittorrent dans les permissions réseau HolyArrs ; vérifier l'adresse, le port, le réseau Docker et l'activation de l'interface Web |
| Authentification qBittorrent refusée | Vérifier le nom d'utilisateur et le mot de passe dans les réglages du plugin |
| API HolyArrs inaccessible | Vérifier le jeton injecté par HolyArrs et l'accès à son API interne |
| Dossier de données non inscriptible | Vérifier le montage et les droits du dossier de données du plugin |

Les diagnostics ne consignent pas les mots de passe, les jetons ni les cookies. Les messages relatifs aux volumes identifient leur numéro de configuration, pas leur chemin local.


## Notifications de décision

Lorsque l'analyse aboutit à `REVIEW` ou `REJECT`, Forced Detect enregistre une notification à envoyer au propriétaire via les alertes HolyArrs. Le message indique le titre et les motifs de la décision. Les décisions `PASS` ne génèrent pas d'alerte.

La notification est indépendante du mode `observe` ou `enforce` : même en observation, un cas nécessitant une attention est signalé, sans mettre en pause ni refuser le téléchargement. Les envois sont persistés avec l'inspection, retentés au maximum trois fois en cas d'échec, puis marqués en échec pour éviter une boucle d'envoi. HolyArrs limite les plugins à 20 notifications par heure. Le plugin doit donc être autorisé à utiliser `alerts.webhooks.send` et les alertes du propriétaire doivent accepter les messages des plugins.


## Page de suivi dans HolyArrs

Le plugin déclare une page **Forced Detect** dans le menu des plugins HolyArrs. Elle affiche l'historique local des inspections : titre, décision, motifs, pistes détectées, volume analysé, état de l'action et état de la notification. Le contenu est généré à la demande depuis le dossier persistant du plugin ; aucun serveur HTTP n'est ouvert par Forced Detect et aucune API locale supplémentaire n'est exposée.

La page est réservée au propriétaire HolyArrs et reste principalement en lecture seule. Pour les téléchargements mis en pause par Forced Detect à la suite d'une décision REVIEW, elle propose une action explicite « Valider et reprendre le téléchargement ». Cette action exige une intervention humaine et passe par le pont sécurisé de HolyArrs ; aucun téléchargement n'est repris automatiquement. Les téléchargements déjà en pause avant l'intervention du plugin ne disposent pas de cette action.


## Analyse des anomalies avec Groq et Brave Search

Le moteur d'IA reprend le principe de ForcedFR : recherche documentaire Brave Search, puis analyse structurée par Groq avec réponse JSON, confiance minimale, justification et sources conservées. Il n'est sollicité que lorsqu'une langue de sous-titres forcés sélectionnée est absente. Une langue audio obligatoire manquante reste une non-conformité stricte et ne peut pas être annulée par l'IA. Il doit déterminer si l'écart est normal pour le titre et l'édition ou s'il constitue une véritable non-conformité. Une conclusion normale annule le rejet technique ; une anomalie confirmée conserve le rejet ; une conclusion incertaine, une confiance insuffisante ou une panne du service transforme le cas en REVIEW. Les langues comparées sont celles sélectionnées dans HolyArrs, sans langue française imposée. Les analyses validées sont mises en cache 30 jours avec une clé liée au titre, à l'édition, aux pistes, aux critères linguistiques et au modèle. HolyArrs conserve la maîtrise du rejet et de la recherche de remplacement.
