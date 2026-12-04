# Forced Detect

Plugin HolyArrs destiné à contrôler les pistes audio et les sous-titres d'une release avant la fin de son téléchargement.

## État actuel

Cette branche contient le socle initial du plugin Go et son manifeste. **La surveillance, le pilotage qBittorrent et l'analyse des fichiers partiels ne sont pas encore implémentés.** Le plugin ne doit pas être utilisé en production à ce stade.

## Configuration prévue

- Un ou plusieurs volumes de téléchargement qBittorrent, autorisés en lecture seule dans les permissions du plugin.
- Adresse de l'interface Web qBittorrent.
- Identifiant et mot de passe qBittorrent, enregistrés dans les réglages sécurisés de HolyArrs.
- Hôte qBittorrent ajouté à la liste des hôtes autorisés par HolyArrs.

Le chemin choisi dans les permissions doit correspondre à un chemin réellement visible depuis l'environnement du plugin. Si les chemins qBittorrent et HolyArrs diffèrent, une correspondance sera nécessaire.

## Décisions d'architecture

- Go pur, sans cgo ni exécutable externe.
- Événements HolyArrs complétés par une réconciliation périodique.
- Lecture seule des volumes médias.
- Les actions de pause, reprise et refus passent par les API prévues.
- Une analyse incomplète ou incertaine mène à REVIEW, jamais à un rejet automatique.
- Aucun connecteur propre à un tracker.

## Développement

Voir la feuille de route du projet dans le dépôt principal. Les commandes de validation seront ajoutées au fur et à mesure de l'implémentation.
