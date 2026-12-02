# FuzzFleet

Détection automatique de bugs par **fuzzing distribué et parallèle**, en Python.
Projet de programmation concurrente : **sockets, threads et processus**.

## Le principe

Le _fuzzing_ consiste à fabriquer automatiquement des milliers d'entrées déformées et à noter celles qui font
planter un programme. C'est long, donc FuzzFleet répartit le travail :

1. **Fabriquer** : on part d'une entrée valide (une « graine ») et on la déforme (insérer, remplacer, supprimer,
   dupliquer, valeur spéciale).
2. **Répartir** : un **serveur** découpe la commande du client en lots de 2 000 cas et les distribue à des **nœuds**.
3. **Détecter** : chaque cas est exécuté ; un plantage est identifié par une signature `TypeErreur@fichier:ligne`.
   Les plantages identiques sont regroupés (une même erreur trouvée 500 fois = 1 ligne avec ×500).

Les 4 fonctions testées (`cibles.py`) contiennent des bugs **volontaires** : on sait ce que FuzzFleet doit retrouver.

## Architecture

```
CLIENT  ── sockets TCP ──►  SERVEUR  ◄── sockets TCP ──  NŒUD (4 processus de calcul)
(asyncio)                  (1 thread par connexion)       (1 thread de travail + 1 thread de battement)
```

| Notion        | Où                                                 | Rôle                                                                                  |
| ------------- | -------------------------------------------------- | ------------------------------------------------------------------------------------- |
| **Sockets**   | `commun.py`, `serveur.py`, `noeud.py`, `client.py` | Communication client / serveur / nœuds (en-tête de 4 octets + JSON)                   |
| **Threads**   | `serveur.py`, `noeud.py`                           | Attendre sans bloquer : une connexion = un thread, battement du nœud, écriture disque |
| **Processus** | `fuzzeur.py`, `noeud.py`                           | Calcul réellement parallèle (`ProcessPoolExecutor`, un GIL par processus)             |
| **asyncio**   | `client.py`, `interface.py`                        | Suivre plusieurs jobs avec un seul thread                                             |

Règle  **communiquer → socket · attendre → thread · calculer → processus**.

## Contenu du dépôt

| Fichier        | Rôle                                                                                           |
| -------------- | ---------------------------------------------------------------------------------------------- |
| `interface.py` | Fenêtre Tkinter : démarre serveur, nœuds et clients (démo)                                     |
| `serveur.py`   | Serveur : découpe en lots, distribue, fusionne, écrit le rapport                               |
| `noeud.py`     | Nœud de calcul : demande des lots et les exécute avec ses processus                            |
| `client.py`    | Client (asyncio) : soumet des jobs et affiche le rapport                                       |
| `fuzzeur.py`   | Moteur de fuzzing, répartition sur les processus, comparaison séquentiel / threads / processus |
| `cibles.py`    | Les 4 fonctions à tester (`config`, `moyenne`, `trame`, `motifs`) et leurs graines             |
| `commun.py`    | Protocole de messages et constantes                                                            |
| `tests/`       | Tests automatiques (pytest)                                                                    |

## Prérequis

- Python 3.9 ou plus (testé avec 3.11 et 3.12)
- Tkinter pour la fenêtre (inclus avec Python sous Windows et macOS ; sous Linux : `sudo apt install python3-tk`)
- Le programme n'utilise que la bibliothèque standard. `pytest` n'est nécessaire que pour les tests.

## Lancer le projet

### Option 1 : la fenêtre de démonstration (le plus simple)

```bash
python interface.py
```

Dans la fenêtre : démarrer le serveur, ajouter 2 nœuds, lancer 3 jobs en même temps, lire les bugs, puis
« Rejouer le bug sélectionné ». Le bouton « Comparer » mesure séquentiel / threads / processus.

### Option 2 : en ligne de commande (3 terminaux, dans cet ordre)

```bash
# Terminal 1 : le serveur (écoute sur 127.0.0.1:9000)
python serveur.py

# Terminal 2 : un nœud de calcul avec 4 processus
python noeud.py --processus 4

# Terminal 3 : un ou plusieurs jobs (cibles : config, moyenne, trame, motifs)
python client.py run motifs:30000
python client.py run config:20000 trame:20000
python client.py statut
python client.py rapport 1
```

### Comparer séquentiel, threads et processus

```bash
python fuzzeur.py --benchmark --cible motifs --nb-cas 4000 --processus 1 2 4
```

Le gain dépend du nombre de cœurs de la machine. Les trois modes trouvent les mêmes bugs.

## Résultats

Les rapports (`resultats/rapport_job_N.json`) et les entrées qui font planter (`resultats/crashs/job_N/*.bin`)
sont créés automatiquement à chaque exécution.

## Tests

```bash
pip install -r requirements.txt
python -m pytest
```

## Auteur

Rahma Achiki, 2 ING 2 : ISAMM, Université de la Manouba.
