import concurrent.futures
import os
import random
import time

import pytest

from cibles import (
    CIBLES,
    GRAINES,
    analyser_config,
    analyser_motifs,
    calculer_moyenne,
    verifier_trame,
)
from commun import TAILLE_MAX_ENTREE
from fuzzeur import (
    creer_executeur_processus,
    decouper_lot,
    executer_cas,
    executer_lot,
    executer_lot_parallele,
    executer_lot_sequentiel,
    fusionner_resultats,
    muter,
    rejouer_bug,
)


# --- Mutations ---

def test_mutation_deterministe():
    """Même graine aléatoire = même résultat"""
    graine = GRAINES["config"][0]
    a = muter(graine, random.Random(7))
    b = muter(graine, random.Random(7))
    assert a == b


def test_mutation_respecte_taille_max():
    hasard = random.Random(1)
    for _ in range(300):
        assert len(muter(GRAINES["motifs"][0], hasard)) <= TAILLE_MAX_ENTREE


def test_mutation_depuis_entree_vide():
    assert isinstance(muter(b"", random.Random(3)), bytes)


# --- Cibles : les bugs volontaires existent bien ---

def test_cibles_fonctionnent_sur_graines_valides():
    for nom, graines in GRAINES.items():
        for graine in graines:
            CIBLES[nom](graine)   # ne doit lever aucune exception


@pytest.mark.parametrize("fonction, donnees, erreur", [
    (analyser_config, b"\xff\xfe", UnicodeDecodeError),
    (analyser_config, b"sans egal", ValueError),
    (analyser_config, b"a=b=c", ValueError),
    (analyser_config, b"port=abc", ValueError),
    (calculer_moyenne, b"", ZeroDivisionError),
    (calculer_moyenne, b"1,x", ValueError),
    (verifier_trame, b"", IndexError),
    (verifier_trame, b"\x05ab", IndexError),
    (verifier_trame, b"\xff", RuntimeError),
])
def test_bugs_connus(fonction, donnees, erreur):
    with pytest.raises(erreur):
        fonction(donnees)


# --- executer_cas ---

def test_executer_cas_signale_plantage():
    probleme = executer_cas(calculer_moyenne, b"", seuil_lent=10)
    assert probleme["genre"] == "plantage"
    assert probleme["type"] == "ZeroDivisionError"
    assert probleme["signature"].startswith("ZeroDivisionError@cibles.py:")


def test_executer_cas_ok():
    assert executer_cas(calculer_moyenne, b"1,2,3", seuil_lent=10) is None


def test_executer_cas_signale_lenteur():
    donnees = b"~" + b"A" * 400   # commence par "~" : le bug de performance
    probleme = executer_cas(analyser_motifs, donnees, seuil_lent=0.001)
    assert probleme is not None
    assert probleme["genre"] == "lent"


# --- executer_lot ---

def test_lot_trouve_des_bugs():
    resultat = executer_lot("config", nb_cas=500, graine_aleatoire=1, seuil_lent=10)
    assert resultat["cas_executes"] == 500
    assert len(resultat["bugs"]) >= 1


def test_lot_deterministe():
    a = executer_lot("trame", nb_cas=300, graine_aleatoire=5, seuil_lent=10)
    b = executer_lot("trame", nb_cas=300, graine_aleatoire=5, seuil_lent=10)
    assert a["bugs"] == b["bugs"]


def test_lot_dedoublonne_les_bugs():
    """Beaucoup de plantages, mais peu de signatures différentes."""
    resultat = executer_lot("moyenne", nb_cas=1000, graine_aleatoire=2, seuil_lent=10)
    total = sum(bug["occurrences"] for bug in resultat["bugs"].values())
    assert total > len(resultat["bugs"])


def test_lot_cible_inconnue():
    with pytest.raises(ValueError):
        executer_lot("inexistante", nb_cas=10, graine_aleatoire=1)


# --- fusion et rejeu ---

def test_fusionner_resultats():
    a = executer_lot("config", nb_cas=200, graine_aleatoire=1, seuil_lent=10)
    b = executer_lot("config", nb_cas=300, graine_aleatoire=2, seuil_lent=10)
    fusion = fusionner_resultats([a, b])
    assert fusion["cas_executes"] == 500
    assert fusion["nom_cible"] == "config"
    for signature in fusion["bugs"]:
        attendu = (a["bugs"].get(signature, {}).get("occurrences", 0)
                   + b["bugs"].get(signature, {}).get("occurrences", 0))
        assert fusion["bugs"][signature]["occurrences"] == attendu


def test_fusion_ne_modifie_pas_les_originaux():
    a = executer_lot("config", nb_cas=200, graine_aleatoire=1, seuil_lent=10)
    avant = {s: b["occurrences"] for s, b in a["bugs"].items()}
    fusionner_resultats([a, a])
    assert {s: b["occurrences"] for s, b in a["bugs"].items()} == avant


def test_rejouer_un_bug_reproduit_le_plantage():
    resultat = executer_lot("config", nb_cas=500, graine_aleatoire=1, seuil_lent=10)
    for signature, bug in resultat["bugs"].items():
        if bug["genre"] == "plantage":
            probleme = rejouer_bug("config", bug["exemple_hex"], seuil_lent=10)
            assert probleme is not None
            assert probleme["signature"] == signature


SEUIL_ELEVE = 10.0   # désactive la détection "lent" : résultats déterministes


def occurrences(resultat):
    return {signature: bug["occurrences"] for signature, bug in resultat["bugs"].items()}


# --- decouper_lot ---

def test_decouper_lot_conserve_le_total_et_repartit_equitablement():
    morceaux = decouper_lot(2000, graine_aleatoire=3, nb_parts=16)
    assert len(morceaux) == 16 and sum(nb for nb, _ in morceaux) == 2000
    assert [nb for nb, _ in decouper_lot(10, graine_aleatoire=1, nb_parts=4)] == [3, 3, 2, 2]
    assert [nb for nb, _ in decouper_lot(3, graine_aleatoire=1, nb_parts=16)] == [1, 1, 1]


def test_decouper_lot_graines_toutes_differentes():
    graines = [graine for _, graine in decouper_lot(100, graine_aleatoire=5, nb_parts=16)]
    assert len(set(graines)) == len(graines)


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
