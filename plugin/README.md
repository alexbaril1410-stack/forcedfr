# Forced Detect

Plugin HolyArrs destiné à contrôler les pistes audio et les sous-titres d'une release avant la fin de son téléchargement.

## État actuel

Le plugin dispose maintenant d'un client HTTP HolyArrs authentifié, lit la vue des téléchargements, corrèle un événement `download.grab` à une ligne active par identifiant de titre (et, pour les séries, par recoupement des identifiants d'épisodes), puis interroge qBittorrent par empreinte. La session qBittorrent utilise le cookie Web API. La réconciliation périodique interroge actuellement HolyArrs et compte les torrents actifs ; elle ne restaure pas encore à elle seule une analyse interrompue. **Le contrôle des chemins, la lecture des pièces, l'analyse média et les décisions ne sont pas encore implémentés.** Le plugin ne doit pas être utilisé en production.

## Configuration prévue

- Jusqu'à dix volumes de téléchargement qBittorrent, autorisés en lecture seule dans les permissions du plugin.
- Les hôtes qBittorrent doivent être explicitement autorisés dans les permissions réseau de HolyArrs ; aucun hôte n'est présumé.
- Adresse de l'interface Web qBittorrent.
- Identifiant et mot de passe qBittorrent, enregistrés dans les réglages sécurisés de HolyArrs.
- Hôte qBittorrent ajouté à la liste des hôtes autorisés par HolyArrs.

Le chemin choisi dans les permissions doit correspondre à un chemin réellement visible depuis l'environnement du plugin. Si les chemins qBittorrent et HolyArrs diffèrent, une correspondance sera nécessaire.

## Décisions d'architecture

- Les événements `download.*` sont reçus sur l'entrée standard du processus (et non par un serveur ou un long-poll du plugin). Le dernier identifiant traité est conservé dans le dossier de données.
- La vue `/api/v1/downloads/view` expose l'identifiant HolyArrs, l'identifiant du titre, l'identifiant du client torrent et l'empreinte. Une correspondance multiple est refusée plutôt que devinée.
- La connexion qBittorrent utilise `/api/v2/auth/login`, `/api/v2/app/version` et `/api/v2/torrents/info` ; les cookies de session ne sont jamais journalisés.

- Go pur, sans cgo ni exécutable externe.
- Événements HolyArrs complétés par une réconciliation périodique.
- Lecture seule des volumes médias.
- Les actions de pause, reprise et refus passent par les API prévues.
- Une analyse incomplète ou incertaine mène à REVIEW, jamais à un rejet automatique.
- Aucun connecteur propre à un tracker.

## Développement

Voir la feuille de route du projet dans le dépôt principal. Les commandes de validation seront ajoutées au fur et à mesure de l'implémentation.
