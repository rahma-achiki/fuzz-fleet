import concurrent.futures
import os
import time

import pytest

from fuzzeur import executer_lot
from fuzzeur import (creer_executeur_processus, decouper_lot, executer_lot_parallele,
                       executer_lot_sequentiel)

SEUIL_ELEVE = 10.0   # désactive la détection "lent" : résultats déterministes


def occurrences(resultat):
    return {signature: bug["occurrences"] for signature, bug in resultat["bugs"].items()}


# --- decouper_lot ---

def test_decouper_lot_conserve_le_total():
    morceaux = decouper_lot(2000, graine_aleatoire=3, nb_parts=16)
    assert len(morceaux) == 16
    assert sum(nb for nb, _ in morceaux) == 2000


def test_decouper_lot_repartition_equitable():
    morceaux = decouper_lot(10, graine_aleatoire=1, nb_parts=4)
    assert [nb for nb, _ in morceaux] == [3, 3, 2, 2]


def test_decouper_lot_graines_toutes_differentes():
    graines = [graine for _, graine in decouper_lot(100, graine_aleatoire=5, nb_parts=16)]
    assert len(set(graines)) == len(graines)


def test_decouper_lot_moins_de_cas_que_de_parts():
    assert [nb for nb, _ in decouper_lot(3, graine_aleatoire=1, nb_parts=16)] == [1, 1, 1]


@pytest.mark.parametrize("nb_cas, nb_parts", [(-1, 4), (10, 0), (10, 5000)])
def test_decouper_lot_refuse_parametres_invalides(nb_cas, nb_parts):
    with pytest.raises(ValueError):
        decouper_lot(nb_cas, graine_aleatoire=1, nb_parts=nb_parts)


# --- séquentiel vs threads ---

def test_sequentiel_est_deterministe():
    a = executer_lot_sequentiel("config", 400, 1, seuil_lent=SEUIL_ELEVE)
    b = executer_lot_sequentiel("config", 400, 1, seuil_lent=SEUIL_ELEVE)
    assert occurrences(a) == occurrences(b)
    assert a["cas_executes"] == 400


def test_threads_donnent_les_memes_resultats_que_le_sequentiel():
    reference = executer_lot_sequentiel("config", 400, 1, seuil_lent=SEUIL_ELEVE)
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as threads:
        resultat = executer_lot_parallele(threads, "config", 400, 1, seuil_lent=SEUIL_ELEVE)
    assert resultat["cas_executes"] == 400
    assert occurrences(resultat) == occurrences(reference)


# --- séquentiel vs processus ---

def test_processus_donnent_les_memes_resultats_que_le_sequentiel():
    reference = executer_lot_sequentiel("trame", 600, 2, seuil_lent=SEUIL_ELEVE)
    with creer_executeur_processus(2) as processus:
        resultat = executer_lot_parallele(processus, "trame", 600, 2, seuil_lent=SEUIL_ELEVE)
    assert resultat["cas_executes"] == 600
    assert occurrences(resultat) == occurrences(reference)


def test_un_pool_de_processus_sert_a_plusieurs_lots():
    with creer_executeur_processus(2) as processus:
        premier = executer_lot_parallele(processus, "moyenne", 300, 4, seuil_lent=SEUIL_ELEVE)
        second = executer_lot_parallele(processus, "moyenne", 300, 4, seuil_lent=SEUIL_ELEVE)
        autre = executer_lot_parallele(processus, "config", 300, 4, seuil_lent=SEUIL_ELEVE)
    assert occurrences(premier) == occurrences(second)
    assert autre["nom_cible"] == "config"


# --- erreurs ---

def test_cible_inconnue_refusee_avant_le_calcul():
    with creer_executeur_processus(2) as processus:
        with pytest.raises(ValueError):
            executer_lot_parallele(processus, "inexistante", 100, 1)
    with pytest.raises(ValueError):
        executer_lot_sequentiel("inexistante", 100, 1)


def test_erreur_dans_un_processus_remonte_au_parent():
    """Une exception levée dans un processus fils est relevée par .result()."""
    with creer_executeur_processus(2) as processus:
        futur = processus.submit(executer_lot, "inexistante", 10, 1)
        with pytest.raises(ValueError):
            futur.result()


def test_nombre_de_processus_invalide():
    with pytest.raises(ValueError):
        creer_executeur_processus(0)


# --- gain de vitesse ---

@pytest.mark.skipif((os.cpu_count() or 1) < 4, reason="il faut au moins 4 cœurs")
def test_les_processus_vont_plus_vite():
    """Sur du calcul pur, 4 processus doivent battre nettement le séquentiel.

    On échauffe le pool d'abord : le démarrage des processus (lent sous Windows)
    n'est pas ce qu'on mesure ici.
    """
    nb_cas = 1600
    debut = time.perf_counter()
    reference = executer_lot_sequentiel("motifs", nb_cas, 7, seuil_lent=SEUIL_ELEVE)
    duree_sequentielle = time.perf_counter() - debut

    with creer_executeur_processus(4) as processus:
        executer_lot_parallele(processus, "motifs", 64, 99, seuil_lent=SEUIL_ELEVE)  # échauffement
        debut = time.perf_counter()
        resultat = executer_lot_parallele(processus, "motifs", nb_cas, 7, seuil_lent=SEUIL_ELEVE)
        duree_parallele = time.perf_counter() - debut

    print(f"\nséquentiel : {duree_sequentielle:.2f} s, 4 processus : {duree_parallele:.2f} s")
    assert occurrences(resultat) == occurrences(reference)
    assert duree_parallele < duree_sequentielle * 0.75
