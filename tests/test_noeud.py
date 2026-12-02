import socket
import time
from concurrent.futures.process import BrokenProcessPool

import pytest

import noeud as module_noeud
import serveur as module_serveur
from commun import HOTE
from fuzzeur import fusionner_resultats
from noeud import Noeud, extraire_lot
from fuzzeur import executer_lot_sequentiel
from commun import SOUMETTRE_JOB, ErreurProtocole, envoyer_message, recevoir_message
from serveur import NB_LOTS_MAX_PAR_JOB, Serveur

SEUIL_ELEVE = 10.0
LOT_PETIT = 200      # lots de 200 cas : les tests restent rapides

# Outils

@pytest.fixture
def serveur(tmp_path, monkeypatch):
    monkeypatch.setattr(module_serveur, "TAILLE_LOT", LOT_PETIT)
    with Serveur(hote=HOTE, port=0, dossier_resultats=tmp_path) as instance:
        yield instance


@pytest.fixture
def creer_noeud(serveur):
    """Fabrique des nœuds reliés au serveur de test et les arrête tous à la fin."""
    noeuds = []

    def creer(nom, nb_processus=1, **options):
        noeud = Noeud(nom, port=serveur.port, nb_processus=nb_processus, **options)
        noeuds.append(noeud)
        noeud.demarrer()
        assert noeud.pret.wait(timeout=30), "les processus du nœud n'ont pas démarré"
        return noeud

    yield creer
    for noeud in noeuds:
        noeud.arreter()


def soumettre(serveur, cible, nb_cas, graine=1):
    with socket.create_connection((HOTE, serveur.port), timeout=5) as connexion:
        envoyer_message(connexion, {"type": SOUMETTRE_JOB, "cible": cible,
                                    "nb_cas": nb_cas, "graine": graine})
        return recevoir_message(connexion)["job_id"]


def attendre_rapport(serveur, job_id, delai=60.0):
    fin = time.monotonic() + delai
    while time.monotonic() < fin:
        if serveur.etat.statut(job_id)["job"]["etat"] == "termine":
            return serveur.etat.rapport(job_id)
        time.sleep(0.05)
    pytest.fail("le job n'est pas terminé à temps")


def plantages(bugs):
    return {s: b["occurrences"] for s, b in bugs.items() if b["genre"] == "plantage"}


# Résultat identique au calcul séquentiel

def test_job_distribue_donne_le_meme_resultat_que_le_sequentiel(serveur, creer_noeud):
    """Toute la chaîne (serveur, socket, nœud, processus) ne change pas le résultat."""
    noeud = creer_noeud("a", nb_processus=2)
    job_id = soumettre(serveur, "trame", nb_cas=1000, graine=4)    # lots de 200, 200, 200, 200, 200
    rapport = attendre_rapport(serveur, job_id)

    morceaux = []
    for lot_id in range(5):
        graine_du_lot = 4 * NB_LOTS_MAX_PAR_JOB + lot_id
        morceaux.append(executer_lot_sequentiel("trame", LOT_PETIT, graine_du_lot,
                                                seuil_lent=SEUIL_ELEVE))
    attendu = fusionner_resultats(morceaux)

    assert rapport["cas_executes"] == 1000
    assert plantages(rapport["bugs"]) == plantages(attendu["bugs"])
    assert rapport["noeuds"] == ["a"]
    statistiques = noeud.statistiques()
    assert statistiques["lots_traites"] == 5
    assert statistiques["cas_executes"] == 1000


# Plusieurs nœuds

def test_deux_noeuds_se_partagent_le_travail(serveur, creer_noeud):
    a = creer_noeud("a")
    b = creer_noeud("b")
    job_id = soumettre(serveur, "motifs", nb_cas=15 * LOT_PETIT)    # 15 lots un peu lourds
    rapport = attendre_rapport(serveur, job_id)
    assert rapport["noeuds"] == ["a", "b"]
    assert a.lots_traites >= 1 and b.lots_traites >= 1
    assert a.lots_traites + b.lots_traites == 15


# Threads : le battement

def test_le_battement_previent_le_serveur_sans_aucun_travail(serveur, creer_noeud):
    # pause_sans_lot très longue : après le premier échange, SEUL le thread de battement parle.
    creer_noeud("silencieux", delai_battement=0.1, pause_sans_lot=30.0)
    debut = time.monotonic()
    while "silencieux" not in serveur.etat.noeuds:
        assert time.monotonic() - debut < 10, "le nœud ne s'est jamais manifesté"
        time.sleep(0.02)
    time.sleep(0.2)
    avant = serveur.etat.noeuds["silencieux"]
    time.sleep(0.5)
    assert serveur.etat.noeuds["silencieux"] > avant

# Pannes

def test_le_noeud_attend_le_serveur_puis_se_connecte(tmp_path, monkeypatch):
    monkeypatch.setattr(module_serveur, "TAILLE_LOT", LOT_PETIT)
    with socket.socket() as sonde:                  # on cherche un port libre
        sonde.bind((HOTE, 0))
        port = sonde.getsockname()[1]

    noeud = Noeud("patient", port=port, nb_processus=1, delai_reconnexion=0.1)
    noeud.demarrer()
    try:
        assert noeud.pret.wait(timeout=30)
        limite = time.time() + 15                     # sous Windows, un refus de connexion peut durer ~2 s
        while noeud.etat != "reconnexion" and time.time() < limite:
            time.sleep(0.1)
        assert noeud.etat == "reconnexion"           # personne n'écoute encore

        with Serveur(hote=HOTE, port=port, dossier_resultats=tmp_path) as serveur_tardif:
            job_id = soumettre(serveur_tardif, "trame", nb_cas=LOT_PETIT)
            rapport = attendre_rapport(serveur_tardif, job_id)
            assert rapport["noeuds"] == ["patient"]
    finally:
        noeud.arreter()


def test_un_pool_casse_est_recree_et_le_lot_perdu_est_refait(tmp_path, monkeypatch):
    monkeypatch.setattr(module_serveur, "TAILLE_LOT", LOT_PETIT)
    original = module_noeud.executer_lot_parallele
    appels = []

    def instable(*arguments, **options):
        appels.append(1)
        if len(appels) == 1:
            raise BrokenProcessPool("panne simulée")
        return original(*arguments, **options)

    monkeypatch.setattr(module_noeud, "executer_lot_parallele", instable)
    # Le serveur redonne un lot non rendu au bout de 0,5 s (au lieu de 60 s)
    with Serveur(hote=HOTE, port=0, dossier_resultats=tmp_path, delai_lot_expire=0.5) as serveur_court:
        noeud = Noeud("fragile", port=serveur_court.port, nb_processus=1, pause_sans_lot=0.1)
        noeud.demarrer()
        try:
            job_id = soumettre(serveur_court, "trame", nb_cas=LOT_PETIT)
            rapport = attendre_rapport(serveur_court, job_id)
        finally:
            noeud.arreter()
    assert rapport["cas_executes"] == LOT_PETIT
    assert len(appels) >= 2


def test_arret_propre(creer_noeud):
    noeud = creer_noeud("temporaire")
    debut = time.monotonic()
    noeud.arreter()
    assert time.monotonic() - debut < 10
    assert not noeud.fil_principal.is_alive()
    assert not noeud.fil_battement.is_alive()
    assert noeud.etat == "arrete"


def test_un_noeud_ne_demarre_pas_deux_fois(creer_noeud):
    noeud = creer_noeud("unique")
    with pytest.raises(RuntimeError):
        noeud.demarrer()

# Validation

@pytest.mark.parametrize("nom, nb_processus", [("", 1), ("x" * 65, 1), (None, 1), ("ok", 0), ("ok", 500)])
def test_parametres_invalides_refuses(nom, nb_processus):
    with pytest.raises(ValueError):
        Noeud(nom, nb_processus=nb_processus)


LOT_VALIDE = {"job_id": 1, "lot_id": 0, "cible": "config", "nb_cas": 100, "graine": 5}


def test_lot_valide_accepte():
    assert extraire_lot(LOT_VALIDE) == (1, 0, "config", 100, 5)


@pytest.mark.parametrize("modification", [
    {"cible": "inconnue"}, {"cible": ["config"]}, {"cible": None},
    {"nb_cas": 0}, {"nb_cas": 10**9}, {"nb_cas": "100"}, {"nb_cas": True}, {"nb_cas": 1.5},
    {"graine": -1}, {"graine": None}, {"job_id": 0}, {"lot_id": -1},
])
def test_lot_invalide_refuse(modification):
    with pytest.raises(ErreurProtocole):
        extraire_lot({**LOT_VALIDE, **modification})


def test_lot_incomplet_refuse():
    with pytest.raises(ErreurProtocole):
        extraire_lot({"cible": "config"})
