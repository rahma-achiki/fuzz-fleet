import argparse
import asyncio
import json
import socket
import time

import pytest

from client import (
    Connexion,
    ErreurServeur,
    commande_rapport,
    commande_run,
    commande_statut,
    executer_job,
    executer_jobs,
    lire_job,
)
from commun import BATTEMENT, DEMANDER_LOT, HOTE, OK
from noeud import Noeud
from serveur import Serveur
import serveur as module_serveur


LOT_PETIT = 200


@pytest.fixture
def serveur(tmp_path, monkeypatch):
    monkeypatch.setattr(module_serveur, "TAILLE_LOT", LOT_PETIT)
    with Serveur(hote=HOTE, port=0, dossier_resultats=tmp_path) as instance:
        yield instance


@pytest.fixture
def noeud(serveur):
    instance = Noeud("n1", port=serveur.port, nb_processus=1, pause_sans_lot=0.05)
    instance.demarrer()
    assert instance.pret.wait(timeout=30)
    yield instance
    instance.arreter()


# --- Connexion ---

def test_requete_et_reponse(serveur):
    async def scenario():
        async with Connexion(HOTE, serveur.port) as connexion:
            return await connexion.requete({"type": BATTEMENT, "noeud": "x"})

    assert asyncio.run(scenario())["type"] == OK


def test_plusieurs_requetes_sur_la_meme_connexion(serveur):
    async def scenario():
        async with Connexion(HOTE, serveur.port) as connexion:
            return [(await connexion.requete({"type": BATTEMENT, "noeud": "x"}))["type"]
                    for _ in range(5)]

    assert asyncio.run(scenario()) == [OK] * 5


def test_requete_refusee_par_le_serveur(serveur):
    async def scenario():
        async with Connexion(HOTE, serveur.port) as connexion:
            await connexion.requete({"type": DEMANDER_LOT})      # il manque le nom du nœud

    with pytest.raises(ErreurServeur):
        asyncio.run(scenario())


def test_serveur_absent():
    with socket.socket() as sonde:
        sonde.bind((HOTE, 0))
        port_libre = sonde.getsockname()[1]

    async def scenario():
        async with Connexion(HOTE, port_libre):
            pass

    with pytest.raises(OSError):
        asyncio.run(scenario())


def test_delai_depasse_si_le_serveur_ne_repond_pas():
    with socket.socket() as muet:            # accepte les connexions (backlog) mais ne répond jamais
        muet.bind((HOTE, 0))
        muet.listen()

        async def scenario():
            async with Connexion(HOTE, muet.getsockname()[1], delai=0.3) as connexion:
                await connexion.requete({"type": BATTEMENT, "noeud": "x"})

        debut = time.monotonic()
        with pytest.raises(TimeoutError):
            asyncio.run(scenario())
        assert time.monotonic() - debut < 3


# --- Jobs ---

def test_un_job_de_bout_en_bout(serveur, noeud):
    evenements = []
    rapport = asyncio.run(executer_job("trame", 600, graine=3, rappel=evenements.append,
                                       port=serveur.port))
    assert rapport["cas_executes"] == 600
    assert rapport["noeuds"] == ["n1"]
    genres = [e["evenement"] for e in evenements]
    assert genres[0] == "cree" and genres[-1] == "termine"
    assert "progression" in genres


def test_trois_jobs_en_meme_temps(serveur, noeud):
    evenements = []
    jobs = [("trame", 400), ("config", 400), ("moyenne", 400)]
    resultats = asyncio.run(executer_jobs(jobs, rappel=evenements.append, port=serveur.port))
    assert [r["cible"] for r in resultats] == ["trame", "config", "moyenne"]
    assert all(r["cas_executes"] == 400 for r in resultats)
    genres = [e["evenement"] for e in evenements]
    dernier_cree = max(i for i, g in enumerate(genres) if g == "cree")
    premier_termine = min(i for i, g in enumerate(genres) if g == "termine")
    assert dernier_cree < premier_termine      # les 3 jobs étaient en cours EN MÊME TEMPS


def test_un_job_refuse_ne_bloque_pas_les_autres(serveur, noeud):
    jobs = [("trame", 400), ("trame", 10**9), ("config", 400)]    # le 2e dépasse la limite
    resultats = asyncio.run(executer_jobs(jobs, port=serveur.port))
    assert isinstance(resultats[1], ErreurServeur)
    assert resultats[0]["cas_executes"] == 400 and resultats[2]["cas_executes"] == 400


def test_annuler_un_job_ferme_sa_connexion(serveur):
    """Sans nœud, le job ne finit jamais : on l'annule, la connexion doit disparaître."""
    async def scenario():
        tache = asyncio.create_task(executer_job("trame", 200, port=serveur.port))
        await asyncio.sleep(0.4)
        tache.cancel()
        with pytest.raises(asyncio.CancelledError):
            await tache

    asyncio.run(scenario())
    time.sleep(0.5)
    with serveur.verrou_connexions:
        assert len(serveur.connexions) == 0


# --- Ligne de commande ---

def test_lire_job_valide():
    assert lire_job("motifs:30000") == ("motifs", 30000)


@pytest.mark.parametrize("texte", ["motifs", "motifs:", ":100", "inconnue:100", "motifs:abc",
                                   "motifs:0", "motifs:-5", "motifs:99999999999", "motifs:²"])
def test_lire_job_invalide(texte):
    with pytest.raises(argparse.ArgumentTypeError):
        lire_job(texte)


@pytest.fixture
def chaine(tmp_path, monkeypatch):
    monkeypatch.setattr(module_serveur, "TAILLE_LOT", LOT_PETIT)
    with Serveur(hote=HOTE, port=0, dossier_resultats=tmp_path) as serveur:
        noeuds = [Noeud(nom, port=serveur.port, nb_processus=1, pause_sans_lot=0.05)
                  for nom in ("n1", "n2")]
        for noeud in noeuds:
            noeud.demarrer()
        for noeud in noeuds:
            assert noeud.pret.wait(timeout=30)
        yield serveur, tmp_path
        for noeud in noeuds:
            noeud.arreter()


def arguments(serveur, **supplement):
    return argparse.Namespace(hote=HOTE, port=serveur.port, **supplement)


def test_chaine_complete_et_commandes_du_client(chaine, capsys):
    serveur, dossier = chaine
    jobs = [("trame", 2000), ("config", 2000), ("motifs", 2000)]

    code = asyncio.run(commande_run(arguments(serveur, jobs=jobs)))
    sortie = capsys.readouterr().out
    assert code == 0
    assert sortie.count("=== Job") == 3 and "100 %" in sortie

    # chaque job a laissé un rapport JSON complet (l'ordre des numéros dépend de l'arrivée)
    rapports = [json.loads((dossier / f"rapport_job_{numero}.json").read_text(encoding="utf-8"))
                for numero in (1, 2, 3)]
    assert {(r["cible"], r["cas_executes"]) for r in rapports} == set(jobs)

    # 30 lots répartis : les deux nœuds ont travaillé
    assert {nom for r in rapports for nom in r["noeuds"]} == {"n1", "n2"}

    assert asyncio.run(commande_statut(arguments(serveur))) == 0
    sortie = capsys.readouterr().out
    assert "n1" in sortie and sortie.count(" termine ") == 3

    assert asyncio.run(commande_rapport(arguments(serveur, job_id=2))) == 0
    assert "=== Job 2 :" in capsys.readouterr().out


def test_run_sans_serveur_retourne_une_erreur(tmp_path, capsys):
    import socket
    with socket.socket() as sonde:
        sonde.bind((HOTE, 0))
        port_libre = sonde.getsockname()[1]
    args = argparse.Namespace(hote=HOTE, port=port_libre, jobs=[("trame", 100)])
    assert asyncio.run(commande_run(args)) == 1
    assert "Serveur injoignable" in capsys.readouterr().out
