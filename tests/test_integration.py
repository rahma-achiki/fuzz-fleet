import argparse
import asyncio
import json

import pytest

import serveur as module_serveur
from client import commande_rapport, commande_run, commande_statut
from commun import HOTE
from noeud import Noeud
from serveur import Serveur

LOT_PETIT = 200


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
