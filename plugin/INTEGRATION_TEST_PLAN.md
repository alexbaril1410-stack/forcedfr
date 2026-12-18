# Plan de validation d'intégration Forced Detect

## Environnement

- HolyArrs 1.4.0 ou ultérieur.
- Plugin installé en mode développeur, sans publication catalogue.
- Un dossier de téléchargement de test autorisé en lecture seule dans les permissions du plugin.
- Un film de test légal avec sous-titres forcés identifiés, un film sans sous-titres forcés et des fichiers MP4/Matroska synthétiques.
- Mode `observe` obligatoire pour les premiers essais.

## Contrôles préalables

1. Vérifier que l'événement `download.grab` contient `payload.data.download_id`.
2. Vérifier que `GET /api/v1/downloads/{id}/detail` renvoie `torrent.save_path`.
3. Vérifier que `GET /api/v1/downloads/{id}/files` renvoie `index`, `name`, `size`, `progress` et `priority`.
4. Vérifier `GET /api/v1/downloads/{id}/piece-order` puis `PUT` avec `first_last=true`.
5. Vérifier que le dossier autorisé est le seul emplacement lu et qu'un chemin hors volume est refusé.
6. Vérifier qu'aucune adresse, aucun identifiant et aucun mot de passe de client torrent n'est demandé ou utilisé.

## Scénarios

| Scénario | Résultat attendu |
| --- | --- |
| Piste de sous-titres forcés attendue présente | PASS |
| Sous-titres forcés absents, édition confirmée comme devant en contenir | REJECT en observation seulement ; aucune action distante |
| Absence normale pour cette édition, confirmée par des sources fiables | PASS après évaluation IA |
| Indicateur Forced inconnu ou langue inconnue | REVIEW |
| Métadonnées partielles/incomplètes | Le grab reste en attente et est réessayé |
| Plusieurs vidéos principales comparables | REVIEW, aucune sélection arbitraire |
| `piece-order` renvoie HTTP 409 | Aucun réglage modifié ; attendre `progress=1` |
| Arrêt brutal après activation première/dernière pièce | Restauration de l'état original au redémarrage |
| Erreur Groq/Brave ou confiance sous le seuil | REVIEW, jamais de rejet IA automatique |
| Rejeu d'un événement après redémarrage | Aucune double analyse ni double action |

## Essais en mode enforce

Uniquement dans une instance isolée et après validation des scénarios observe :

- REJECT : vérifier que l'action officielle HolyArrs refuse la release, supprime le téléchargement selon les paramètres et demande une recherche suivante.
- REVIEW : vérifier la mise en pause par HolyArrs et la reprise uniquement après validation humaine.
- PASS : vérifier que le téléchargement poursuit son cycle normal.
- Vérifier qu'un téléchargement déjà en pause n'est jamais revendiqué comme une pause créée par Forced Detect.

## Compte rendu

Pour chaque essai, conserver : version HolyArrs, version du plugin, type de téléchargeur, identifiant du téléchargement, résultat attendu, résultat obtenu, journaux expurgés de tout secret et éventuelles anomalies.

Ne pas activer `enforce` sur une bibliothèque de production avant la validation complète.
