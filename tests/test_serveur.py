import socket
import threading
import time

import pytest

from commun import (
    AUCUN_LOT,
    BATTEMENT,
    ConnexionFermee,
    DEMANDER_LOT,
    DEMANDER_RAPPORT,
    DEMANDER_STATUT,
    ENVOYER_RESULTAT,
    ERREUR,
    HOTE,
    LOT,
    OK,
    RAPPORT,
    SOUMETTRE_JOB,
    STATUT,
    TAILLE_LOT,
    envoyer_message,
    recevoir_message,
)
from fuzzeur import executer_lot
import serveur as module_serveur
from serveur import EtatServeur, Serveur, charger_rapport, traiter_message


# Outils
# ===========================================================================
@pytest.fixture
def etat(tmp_path):
    return EtatServeur(tmp_path)


def requete(etat, **champs):
    return traiter_message(etat, champs)


def soumettre(etat, nb_cas=2 * TAILLE_LOT, cible="config", graine=1):
    reponse = requete(etat, type=SOUMETTRE_JOB, cible=cible, nb_cas=nb_cas, graine=graine)
    assert reponse["type"] == OK, reponse
    return reponse


def prendre_lot(etat, noeud="n1"):
    return requete(etat, type=DEMANDER_LOT, noeud=noeud)


def rendre(etat, lot, resultat, noeud="n1"):
    return requete(etat, type=ENVOYER_RESULTAT, noeud=noeud, job_id=lot["job_id"],
                   lot_id=lot["lot_id"], resultat=resultat)


def calculer(lot):
    """Ce que ferait un nœud : exécuter le lot."""
    return executer_lot(lot["cible"], lot["nb_cas"], lot["graine"])

# Partie 1 : état et requêtes (sans socket)

def test_job_decoupe_en_lots(etat):
    reponse = soumettre(etat, nb_cas=2 * TAILLE_LOT + 500)
    assert reponse["nb_lots"] == 3
    tailles = [prendre_lot(etat)["nb_cas"] for _ in range(3)]
    assert tailles == [TAILLE_LOT, TAILLE_LOT, 500]


def test_graine_aleatoire_si_absente(etat):
    reponse = requete(etat, type=SOUMETTRE_JOB, cible="config", nb_cas=10)
    assert reponse["type"] == OK
    assert isinstance(reponse["graine"], int)


@pytest.mark.parametrize("champs", [
    dict(cible="inconnue", nb_cas=10),
    dict(cible="config", nb_cas=0),
    dict(cible="config", nb_cas=-5),
    dict(cible="config", nb_cas=10**9),
    dict(cible="config", nb_cas="10"),
    dict(cible="config", nb_cas=True),
    dict(cible="config", nb_cas=10.5),
    dict(cible=123, nb_cas=10),
    dict(nb_cas=10),
    dict(cible="config", nb_cas=10, graine=-1),
    dict(cible="x" * 1000, nb_cas=10),
])
def test_jobs_invalides_refuses(etat, champs):
    assert requete(etat, type=SOUMETTRE_JOB, **champs)["type"] == ERREUR


def test_chaque_lot_n_est_donne_qu_une_fois(etat):
    soumettre(etat, nb_cas=3 * TAILLE_LOT)
    lots = [prendre_lot(etat) for _ in range(3)]
    assert all(lot["type"] == LOT for lot in lots)
    assert len({lot["lot_id"] for lot in lots}) == 3
    assert prendre_lot(etat)["type"] == AUCUN_LOT


def test_les_lots_ont_des_graines_differentes(etat):
    soumettre(etat, nb_cas=5 * TAILLE_LOT)
    graines = [prendre_lot(etat)["graine"] for _ in range(5)]
    assert len(set(graines)) == 5


def test_cycle_complet_produit_un_rapport(etat, tmp_path):
    soumettre(etat, nb_cas=2 * TAILLE_LOT)
    premier, second = prendre_lot(etat), prendre_lot(etat)

    reponse = rendre(etat, premier, calculer(premier))
    assert reponse["type"] == OK and reponse["job_termine"] is False
    statut = requete(etat, type=DEMANDER_STATUT, job_id=1)
    assert statut["job"]["etat"] == "en_cours" and statut["job"]["lots_termines"] == 1

    reponse = rendre(etat, second, calculer(second))
    assert reponse["job_termine"] is True
    statut = requete(etat, type=DEMANDER_STATUT, job_id=1)
    assert statut["job"]["etat"] == "termine"

    rapport = requete(etat, type=DEMANDER_RAPPORT, job_id=1)["rapport"]
    assert rapport["cas_executes"] == 2 * TAILLE_LOT
    assert rapport["nb_bugs"] >= 1
    assert rapport["noeuds"] == ["n1"]
    assert charger_rapport(tmp_path / "rapport_job_1.json") == rapport
    assert list((tmp_path / "crashs" / "job_1").glob("*.bin"))


def test_rapport_avant_la_fin_refuse(etat):
    soumettre(etat)
    assert requete(etat, type=DEMANDER_RAPPORT, job_id=1)["type"] == ERREUR


def test_bugs_dedoublonnes_entre_les_lots(etat):
    """Deux lots trouvent le même bug : un seul bug dans le rapport, occurrences additionnées."""
    soumettre(etat, nb_cas=2 * TAILLE_LOT)
    premier, second = prendre_lot(etat), prendre_lot(etat)

    def faux_resultat(lot, occurrences):
        return {"nom_cible": "config", "cas_executes": lot["nb_cas"], "duree_calcul": 0.5,
                "bugs": {"ValueError@cibles.py:24": {
                    "genre": "plantage", "type": "ValueError", "message": "m",
                    "exemple_hex": "3d", "occurrences": occurrences}}}

    rendre(etat, premier, faux_resultat(premier, 3), noeud="n1")
    rendre(etat, second, faux_resultat(second, 4), noeud="n2")
    rapport = requete(etat, type=DEMANDER_RAPPORT, job_id=1)["rapport"]
    assert rapport["nb_bugs"] == 1
    assert rapport["bugs"]["ValueError@cibles.py:24"]["occurrences"] == 7
    assert rapport["noeuds"] == ["n1", "n2"]
    assert rapport["duree_calcul_cumulee"] == 1.0


FALSIFICATIONS = {
    "mauvais nombre de cas": lambda r: {**r, "cas_executes": r["cas_executes"] + 1},
    "mauvaise cible": lambda r: {**r, "nom_cible": "trame"},
    "résultat absent": lambda r: None,
    "résultat texte": lambda r: "bonjour",
    "bugs pas un dict": lambda r: {**r, "bugs": [1, 2]},
    "durée négative": lambda r: {**r, "duree_calcul": -1},
    "durée infinie": lambda r: {**r, "duree_calcul": float("inf")},
    "hexa invalide": lambda r: {**r, "bugs": {s: {**b, "exemple_hex": "zz"} for s, b in r["bugs"].items()}},
    "hexa majuscules": lambda r: {**r, "bugs": {s: {**b, "exemple_hex": "AB"} for s, b in r["bugs"].items()}},
    "occurrences nulles": lambda r: {**r, "bugs": {s: {**b, "occurrences": 0} for s, b in r["bugs"].items()}},
    "occurrences énormes": lambda r: {**r, "bugs": {s: {**b, "occurrences": 10**9} for s, b in r["bugs"].items()}},
    "genre inconnu": lambda r: {**r, "bugs": {s: {**b, "genre": "pirate"} for s, b in r["bugs"].items()}},
    "champ manquant": lambda r: {**r, "bugs": {s: {k: v for k, v in b.items() if k != "type"}
                                               for s, b in r["bugs"].items()}},
}


@pytest.mark.parametrize("falsification", FALSIFICATIONS.values(), ids=FALSIFICATIONS.keys())
def test_resultat_falsifie_refuse(etat, falsification):
    soumettre(etat)
    lot = prendre_lot(etat)
    resultat = calculer(lot)
    assert resultat["bugs"], "le test suppose au moins un bug dans ce lot"
    reponse = rendre(etat, lot, falsification(resultat))
    assert reponse["type"] == ERREUR
    statut = requete(etat, type=DEMANDER_STATUT, job_id=1)
    assert statut["job"]["lots_termines"] == 0     # le lot n'est pas considéré comme fait


def test_champs_inattendus_sont_ignores(etat, tmp_path):
    soumettre(etat, nb_cas=TAILLE_LOT)
    lot = prendre_lot(etat)
    resultat = calculer(lot)
    resultat["espion"] = "x" * 1000
    for bug in resultat["bugs"].values():
        bug["extra"] = "y"
    assert rendre(etat, lot, resultat)["job_termine"] is True
    rapport = charger_rapport(tmp_path / "rapport_job_1.json")
    assert "espion" not in rapport
    assert all("extra" not in bug for bug in rapport["bugs"].values())


def test_resultat_en_double_ignore(etat):
    soumettre(etat, nb_cas=2 * TAILLE_LOT)
    lot = prendre_lot(etat)
    resultat = calculer(lot)
    assert rendre(etat, lot, resultat)["ignore"] is False
    assert rendre(etat, lot, resultat)["ignore"] is True
    assert requete(etat, type=DEMANDER_STATUT, job_id=1)["job"]["lots_termines"] == 1


def test_lot_expire_redistribue(tmp_path):
    etat = EtatServeur(tmp_path, delai_lot_expire=0.05)
    soumettre(etat, nb_cas=TAILLE_LOT)
    lot_a = prendre_lot(etat, noeud="a")
    assert prendre_lot(etat, noeud="b")["type"] == AUCUN_LOT      # pas encore expiré
    time.sleep(0.1)
    lot_b = prendre_lot(etat, noeud="b")                          # le nœud "a" est trop lent
    assert (lot_b["job_id"], lot_b["lot_id"]) == (lot_a["job_id"], lot_a["lot_id"])
    resultat = calculer(lot_a)
    assert rendre(etat, lot_a, resultat, noeud="a")["ignore"] is False   # le 1er arrivé gagne
    assert rendre(etat, lot_b, resultat, noeud="b")["ignore"] is True


@pytest.mark.parametrize("champs", [
    dict(type="N_IMPORTE_QUOI"),
    dict(type=ENVOYER_RESULTAT),
    dict(type=ENVOYER_RESULTAT, noeud="n", job_id=99, lot_id=0, resultat={}),
    dict(type=DEMANDER_LOT),
    dict(type=DEMANDER_LOT, noeud=""),
    dict(type=DEMANDER_STATUT, job_id=99),
    dict(type=DEMANDER_STATUT, job_id="un"),
    dict(type=DEMANDER_RAPPORT),
    dict(type=DEMANDER_RAPPORT, job_id=99),
    dict(type=BATTEMENT),
])
def test_requetes_invalides_donnent_une_erreur(etat, champs):
    assert traiter_message(etat, champs)["type"] == ERREUR


def test_statut_global_et_noeuds_actifs(etat):
    soumettre(etat, nb_cas=TAILLE_LOT)
    soumettre(etat, nb_cas=TAILLE_LOT)
    prendre_lot(etat, noeud="portable")
    assert requete(etat, type=BATTEMENT, noeud="autre")["type"] == OK
    statut = requete(etat, type=DEMANDER_STATUT)
    assert statut["type"] == STATUT
    assert [job["job_id"] for job in statut["jobs"]] == [1, 2]
    assert statut["noeuds_actifs"] == ["autre", "portable"]


def test_limite_de_jobs_actifs(etat, monkeypatch):
    import serveur
    monkeypatch.setattr(serveur, "NB_JOBS_ACTIFS_MAX", 2)
    soumettre(etat)
    soumettre(etat)
    assert requete(etat, type=SOUMETTRE_JOB, cible="config", nb_cas=10)["type"] == ERREUR


# ===========================================================================
# Partie 2 : vrai serveur, vrais sockets
# ===========================================================================
@pytest.fixture
def serveur(tmp_path):
    with Serveur(hote=HOTE, port=0, dossier_resultats=tmp_path) as instance:
        yield instance


def ouvrir(serveur):
    return socket.create_connection((HOTE, serveur.port), timeout=5)


def demander(connexion, **champs):
    envoyer_message(connexion, champs)
    return recevoir_message(connexion)


def lancer_en_parallele(fonction, nombre):
    """Lance fonction(i) dans `nombre` threads et retourne les résultats (échoue si erreur)."""
    resultats, erreurs = [], []

    def travail(numero):
        try:
            resultats.append(fonction(numero))
        except Exception as erreur:      # noqa : on veut voir toutes les erreurs
            erreurs.append(erreur)

    fils = [threading.Thread(target=travail, args=(i,)) for i in range(nombre)]
    for fil in fils:
        fil.start()
    for fil in fils:
        fil.join(timeout=15)
    assert not erreurs, erreurs
    return resultats


def test_requete_reponse_sur_un_vrai_socket(serveur):
    with ouvrir(serveur) as connexion:
        reponse = demander(connexion, type=SOUMETTRE_JOB, cible="config", nb_cas=100, graine=5)
        assert reponse == {"type": OK, "job_id": 1, "nb_lots": 1, "graine": 5}


def test_flux_complet_client_et_noeud(serveur, tmp_path):
    with ouvrir(serveur) as client, ouvrir(serveur) as noeud:
        job = demander(client, type=SOUMETTRE_JOB, cible="trame", nb_cas=TAILLE_LOT, graine=3)
        lot = demander(noeud, type=DEMANDER_LOT, noeud="noeud-test")
        assert lot["type"] == LOT and lot["job_id"] == job["job_id"]
        resultat = executer_lot(lot["cible"], lot["nb_cas"], lot["graine"])
        reponse = demander(noeud, type=ENVOYER_RESULTAT, noeud="noeud-test",
                           job_id=lot["job_id"], lot_id=lot["lot_id"], resultat=resultat)
        assert reponse["job_termine"] is True
        rapport = demander(client, type=DEMANDER_RAPPORT, job_id=job["job_id"])
        assert rapport["type"] == RAPPORT
        assert rapport["rapport"]["cas_executes"] == TAILLE_LOT
        assert rapport["rapport"]["noeuds"] == ["noeud-test"]
        assert demander(noeud, type=DEMANDER_LOT, noeud="noeud-test")["type"] == AUCUN_LOT
    assert (tmp_path / "rapport_job_1.json").exists()


def test_message_invalide_ferme_la_connexion(serveur):
    with ouvrir(serveur) as connexion:
        corps = b"ceci n'est pas du json"
        connexion.sendall(len(corps).to_bytes(4, "big") + corps)
        assert recevoir_message(connexion)["type"] == ERREUR
        with pytest.raises(ConnexionFermee):
            recevoir_message(connexion)


def test_requete_incorrecte_garde_la_connexion_ouverte(serveur):
    """Une requête invalide mais bien formée reçoit ERREUR ; la connexion continue."""
    with ouvrir(serveur) as connexion:
        assert demander(connexion, type=DEMANDER_LOT)["type"] == ERREUR
        assert demander(connexion, type=BATTEMENT, noeud="n")["type"] == OK


def test_deconnexion_brutale_ne_plante_pas_le_serveur(serveur):
    brutal = ouvrir(serveur)
    brutal.sendall(b"\x00\x00")        # la moitié d'un en-tête, puis on raccroche
    brutal.close()
    time.sleep(0.2)
    with ouvrir(serveur) as connexion:
        assert demander(connexion, type=BATTEMENT, noeud="n")["type"] == OK


def test_un_client_silencieux_ne_bloque_pas_les_autres(serveur):
    silencieux = ouvrir(serveur)       # connecté, mais n'envoie jamais rien
    try:
        debut = time.perf_counter()
        with ouvrir(serveur) as connexion:
            assert demander(connexion, type=BATTEMENT, noeud="n")["type"] == OK
        assert time.perf_counter() - debut < 1.0
    finally:
        silencieux.close()


def test_plusieurs_clients_simultanes_obtiennent_des_jobs_uniques(serveur):
    barriere = threading.Barrier(10)

    def client(_):
        with ouvrir(serveur) as connexion:
            barriere.wait(timeout=10)      # tous les clients envoient en même temps
            return demander(connexion, type=SOUMETTRE_JOB, cible="config", nb_cas=10)["job_id"]

    identifiants = lancer_en_parallele(client, 10)
    assert sorted(identifiants) == list(range(1, 11))


def test_un_lot_n_est_jamais_donne_deux_fois(serveur):
    """8 nœuds se disputent 40 lots : chaque lot doit être donné exactement une fois."""
    with ouvrir(serveur) as client:
        demander(client, type=SOUMETTRE_JOB, cible="config", nb_cas=40 * TAILLE_LOT, graine=1)

    def noeud(numero):
        obtenus = []
        with ouvrir(serveur) as connexion:
            while True:
                lot = demander(connexion, type=DEMANDER_LOT, noeud=f"n{numero}")
                if lot["type"] == AUCUN_LOT:
                    return obtenus
                obtenus.append(lot["lot_id"])

    tous = [lot_id for liste in lancer_en_parallele(noeud, 8) for lot_id in liste]
    assert sorted(tous) == list(range(40))


def test_serveur_plein_refuse_les_connexions_en_trop(tmp_path):
    with Serveur(port=0, dossier_resultats=tmp_path, nb_clients_max=2) as petit:
        a, b = ouvrir(petit), ouvrir(petit)
        try:
            assert demander(a, type=BATTEMENT, noeud="a")["type"] == OK
            assert demander(b, type=BATTEMENT, noeud="b")["type"] == OK
            with ouvrir(petit) as trop:
                assert recevoir_message(trop)["type"] == ERREUR
                with pytest.raises(ConnexionFermee):
                    recevoir_message(trop)
        finally:
            a.close()
            b.close()


def test_connexion_inactive_fermee_par_le_serveur(tmp_path):
    with Serveur(port=0, dossier_resultats=tmp_path, delai_inactivite=0.3) as impatient:
        with ouvrir(impatient) as connexion:
            time.sleep(0.8)
            with pytest.raises(ConnexionFermee):
                recevoir_message(connexion)


def test_arret_propre_du_serveur(tmp_path):
    serveur = Serveur(port=0, dossier_resultats=tmp_path)
    serveur.demarrer()
    port = serveur.port
    connexion = socket.create_connection((HOTE, port), timeout=5)
    assert demander(connexion, type=BATTEMENT, noeud="n")["type"] == OK
    serveur.arreter()
    with pytest.raises(ConnexionFermee):           # le serveur a fermé notre connexion
        recevoir_message(connexion)
    connexion.close()
    with pytest.raises(OSError):                   # et le port n'écoute plus
        socket.create_connection((HOTE, port), timeout=2)


def test_port_deja_utilise_leve_une_erreur(serveur, tmp_path):
    autre = Serveur(port=serveur.port, dossier_resultats=tmp_path)
    with pytest.raises(OSError):
        autre.demarrer()


def bug(hexa="6162", occurrences=3):
    return {"genre": "plantage", "type": "ValueError", "message": "x",
            "exemple_hex": hexa, "occurrences": occurrences}


def rapport_exemple(job_id=7, bugs=None):
    return {"job_id": job_id, "cible": "config", "cas_executes": 100, "nb_bugs": 1,
            "bugs": bugs if bugs is not None else {"ValueError@cibles.py:24": bug()}}


def test_rapport_json_relisible(tmp_path):
    rapport = rapport_exemple()
    chemin = module_serveur.sauvegarder_rapport(rapport, tmp_path)
    assert chemin.name == "rapport_job_7.json"
    assert module_serveur.charger_rapport(chemin) == rapport


def test_aucun_fichier_temporaire_ne_reste(tmp_path):
    module_serveur.sauvegarder_rapport(rapport_exemple(), tmp_path)
    assert list(tmp_path.glob("*.tmp")) == []


def test_fichier_de_crash_contient_les_octets_exacts(tmp_path):
    rapport = rapport_exemple(bugs={"A@x.py:1": bug(hexa="00ff7e")})
    module_serveur.sauvegarder_rapport(rapport, tmp_path)
    fichiers = list((tmp_path / "crashs" / "job_7").glob("*.bin"))
    assert len(fichiers) == 1
    assert fichiers[0].read_bytes() == bytes([0x00, 0xFF, 0x7E])


def test_un_rapport_sans_bug_est_accepte(tmp_path):
    chemin = module_serveur.sauvegarder_rapport(rapport_exemple(bugs={}), tmp_path)
    assert chemin.exists()


def test_signature_dangereuse_ne_sort_pas_du_dossier(tmp_path):
    bugs = {"../../evil": bug(), "C:\\Windows\\x": bug(), "CON": bug()}
    module_serveur.sauvegarder_rapport(rapport_exemple(bugs=bugs), tmp_path)
    dossier = (tmp_path / "crashs" / "job_7").resolve()
    fichiers = list(dossier.iterdir())
    assert len(fichiers) == 3
    assert all(f.resolve().parent == dossier for f in fichiers)
    assert not (tmp_path.parent / "evil").exists()


def test_nom_fichier_sur():
    nom = module_serveur.nom_fichier_sur("ValueError@cibles.py:24")
    assert nom == "ValueError_cibles.py_24"
    assert "/" not in module_serveur.nom_fichier_sur("a/b\\c")
    assert len(module_serveur.nom_fichier_sur("x" * 500)) <= 80


def test_ecriture_avec_threads_plus_rapide_que_sequentielle(tmp_path, monkeypatch):
    """Écritures LENTES simulées (0,1 s chacune) : c'est le cas I/O-bound.

    Pendant qu'un thread attend, les autres avancent : 8 écritures de 0,1 s
    prennent ~0,8 s avec 1 thread et ~0,2 s avec 4 threads.
    """
    original = module_serveur._ecrire_un_crash

    def ecriture_lente(tache):
        time.sleep(0.1)        # comme un disque lent : le thread attend sans calculer
        original(tache)

    monkeypatch.setattr(module_serveur, "_ecrire_un_crash", ecriture_lente)
    bugs = {f"Bug@f.py:{i}": bug() for i in range(8)}

    debut = time.perf_counter()
    module_serveur.sauvegarder_crashs(rapport_exemple(job_id=1, bugs=bugs), tmp_path, nb_threads=1)
    duree_1_thread = time.perf_counter() - debut

    debut = time.perf_counter()
    module_serveur.sauvegarder_crashs(rapport_exemple(job_id=2, bugs=bugs), tmp_path, nb_threads=4)
    duree_4_threads = time.perf_counter() - debut

    print(f"\n1 thread : {duree_1_thread:.2f} s, 4 threads : {duree_4_threads:.2f} s")
    assert len(list((tmp_path / "crashs" / "job_2").glob("*.bin"))) == 8
    assert duree_4_threads < duree_1_thread * 0.5


def test_erreur_d_ecriture_remonte(tmp_path, monkeypatch):
    def echec(tache):
        raise OSError("disque plein")

    monkeypatch.setattr(module_serveur, "_ecrire_un_crash", echec)
    with pytest.raises(OSError):
        module_serveur.sauvegarder_crashs(rapport_exemple(), tmp_path)
