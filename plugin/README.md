# Forced Detect

Plugin HolyArrs qui vérifie exclusivement la présence et les caractéristiques des sous-titres forcés pendant le téléchargement d'une release.

Les pistes audio ne font pas partie du périmètre : elles ne sont ni évaluées par le moteur de décision ni transmises à Groq.

## Fonctionnement

1. HolyArrs transmet un événement `download.grab` contenant `payload.data.download_id`.
2. Forced Detect utilise cet identifiant natif pour interroger l'API HolyArrs : détails du téléchargement, liste des fichiers et ordre des pièces.
3. Le plugin sélectionne un fichier vidéo principal uniquement lorsqu'il est clairement identifiable. Les packs ambigus et les contenus sans vidéo exploitable passent en vérification.
4. Les fichiers sont lus uniquement dans les dossiers explicitement autorisés par le propriétaire dans `access.folders`. Les chemins sont confinés à ces volumes, y compris après résolution des liens symboliques.
5. Lorsque le téléchargeur le permet, le plugin demande à HolyArrs de privilégier les premières et dernières pièces avec `PUT /api/v1/downloads/{id}/piece-order`. L'état initial est sauvegardé puis restauré. Si le téléchargeur répond `409`, le plugin attend que le fichier soit complet.
6. Les métadonnées Matroska/EBML ou MP4 sont analysées dès que les octets nécessaires sont disponibles. Les données incomplètes sont réessayées ; elles ne sont jamais interprétées comme une absence certaine de sous-titres.
7. Le moteur compare les langues des sous-titres forcés aux langues sélectionnées dans HolyArrs. Brave Search et Groq peuvent ensuite déterminer si une absence est normale pour l'édition concernée.

## Prérequis HolyArrs

- HolyArrs **1.4.0 ou ultérieur**.
- Autoriser en lecture seule un ou plusieurs dossiers de téléchargement dans les permissions du plugin.
- Les dossiers autorisés doivent être montés dans l'environnement du plugin avec un chemin cohérent avec le `save_path` renvoyé par HolyArrs.
- Le jeton et l'adresse de l'API interne sont injectés par HolyArrs ; aucun identifiant de téléchargeur n'est demandé.

## Réglages

- **Langues de sous-titres forcés obligatoires** : codes séparés par des virgules (`fra`, `eng`, etc.). Seules les pistes explicitement marquées `Forced` satisfont le critère.
- **Intervalle de vérification** : fréquence de reprise des analyses en attente.
- **Clé API Groq**, **modèle Groq**, **clé API Brave Search**, **nombre de résultats** et **seuil de confiance** : paramètres facultatifs de l'analyse contextuelle.
- **Mode de fonctionnement** : `observe` par défaut, ou `enforce` pour autoriser les actions HolyArrs après décision.

Les langues comparées sont uniquement celles sélectionnées dans HolyArrs. Aucune langue n'est imposée par défaut.

## Décisions

| Situation | Décision |
| --- | --- |
| Toutes les langues de sous-titres forcés attendues sont présentes | `PASS` |
| Une piste forcée attendue est explicitement absente et l'édition confirme qu'elle devrait exister | `REJECT` |
| L'absence est normale pour cette édition | `PASS` |
| Langue ou indicateur `Forced` inconnu, métadonnées incomplètes ou sources contradictoires | `REVIEW` |
| Analyse IA indisponible ou confiance insuffisante | `REVIEW` |

Une absence technique ne suffit pas à elle seule à rejeter une release : l'analyse contextuelle vérifie si les sous-titres forcés sont réellement attendus pour cette édition. Une réponse incertaine ne déclenche jamais de rejet IA automatique.

En mode `enforce`, les actions passent par HolyArrs. Le plugin ne choisit pas de release, ne modifie pas le scoring et ne gère pas lui-même la recherche de remplacement.

## API HolyArrs utilisée

- `GET /api/v1/downloads/view` : vérifier l'identité et l'état du téléchargement.
- `GET /api/v1/downloads/view` : vérifier l’état et le titre associés au `download_id`.
- `GET /api/v1/downloads/{id}/detail` : récupérer le `save_path` et les détails du torrent.
- `GET /api/v1/downloads/{id}/files` : récupérer les noms, tailles et progressions des fichiers.
- `GET/PUT /api/v1/downloads/{id}/piece-order` : lire et demander l'ordre première/dernière pièce.
- Les actions de pause, reprise et refus restent confiées aux routes officielles HolyArrs.

Les permissions nécessaires sont déclarées dans `holyarrs-plugin.json`, notamment `downloads.read`, `downloads.change`, `downloads.control` et `downloads.delete`.

## Limites connues

- Le contrôle `piece-order` est optionnel dans HolyArrs et n'est actuellement pris en charge que par certains téléchargeurs (qBittorrent dans l'adaptateur décrit par HolyArrs 1.4.0). Le plugin ne se connecte jamais directement au client torrent.
- Si HolyArrs ne peut pas exposer la liste des fichiers ou leur chemin de manière sûre, le résultat est `REVIEW` ; le plugin ne tente pas de deviner un chemin.
- Sans cette capacité, l'analyse attend la fin du fichier afin de ne pas tirer de conclusion à partir d'octets non vérifiés.
- Les fichiers vidéo multiples et comparables restent ambigus : le plugin ne devine pas lequel est le film ou l'épisode principal.
- Les essais sur une instance réelle HolyArrs et les tests avec de vrais torrents restent nécessaires avant toute utilisation en production.
