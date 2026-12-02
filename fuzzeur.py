import argparse
import concurrent.futures
import multiprocessing
import random
import time
import traceback
from pathlib import Path

from cibles import CIBLES, GRAINES
from commun import NB_PARTS_PAR_LOT, NB_PROCESSUS, SEUIL_LENT_SECONDES, TAILLE_MAX_ENTREE

# PARTIE 1 - LE FUZZING PAR MUTATION
OPERATIONS = ["inserer", "remplacer", "supprimer", "dupliquer", "valeur_speciale"]

# Octets "intéressants" : ils déclenchent souvent des bugs de parsing
OCTETS_SPECIAUX = [0, 1, 127, 128, 255, ord("="), ord(","), ord("~"), ord("\n")]


def muter(graine: bytes, hasard: random.Random) -> bytes:
    """Modifie légèrement une entrée (1 à 4 opérations aléatoires)."""
    donnees = bytearray(graine)  # bytearray = octets modifiables
    for _ in range(hasard.randint(1, 4)):
        operation = hasard.choice(OPERATIONS)
        if operation == "inserer" or len(donnees) == 0:
            position = hasard.randint(0, len(donnees))
            donnees.insert(position, hasard.randrange(256))
        elif operation == "remplacer":
            donnees[hasard.randrange(len(donnees))] = hasard.randrange(256)
        elif operation == "supprimer":
            del donnees[hasard.randrange(len(donnees))]
        elif operation == "dupliquer":
            debut = hasard.randrange(len(donnees))
            fin = hasard.randint(debut + 1, len(donnees))
            position = hasard.randint(0, len(donnees))
            donnees[position:position] = donnees[debut:fin]
        else:  # valeur_speciale
            donnees[hasard.randrange(len(donnees))] = hasard.choice(OCTETS_SPECIAUX)
    return bytes(donnees[:TAILLE_MAX_ENTREE])


def generer_entree(nom_cible: str, hasard: random.Random) -> bytes:
    """Fabrique une entrée : 10 % d'octets purement aléatoires, 90 % de mutations."""
    if hasard.random() < 0.10:
        return hasard.randbytes(hasard.randint(0, TAILLE_MAX_ENTREE))
    graine = hasard.choice(GRAINES[nom_cible])
    return muter(graine, hasard)


def executer_cas(fonction, donnees: bytes, seuil_lent: float):
    debut = time.perf_counter()
    try:
        fonction(donnees)
    except Exception as erreur:
        # On repère l'endroit exact du plantage : la dernière ligne de la trace
        derniere = traceback.extract_tb(erreur.__traceback__)[-1]
        nom_type = type(erreur).__name__
        return {
            "genre": "plantage",
            "signature": f"{nom_type}@{Path(derniere.filename).name}:{derniere.lineno}",
            "type": nom_type,
            "message": str(erreur)[:200],
        }
    duree = time.perf_counter() - debut
    if duree > seuil_lent:
        return {
            "genre": "lent",
            "signature": f"LENT@{fonction.__name__}",
            "type": "Lenteur",
            "message": f"cas exécuté en {duree:.3f} s (seuil {seuil_lent} s)",
        }
    return None


def executer_lot(nom_cible: str, nb_cas: int, graine_aleatoire: int,
                 seuil_lent: float = SEUIL_LENT_SECONDES) -> dict:
    if nom_cible not in CIBLES:
        raise ValueError(f"Cible inconnue : {nom_cible}")
    fonction = CIBLES[nom_cible]
    hasard = random.Random(graine_aleatoire)
    bugs = {}

    debut = time.perf_counter()
    for _ in range(nb_cas):
        donnees = generer_entree(nom_cible, hasard)
        probleme = executer_cas(fonction, donnees, seuil_lent)
        if probleme is None:
            continue
        signature = probleme["signature"]
        if signature in bugs:
            bugs[signature]["occurrences"] += 1
        else:
            bugs[signature] = {
                "genre": probleme["genre"],
                "type": probleme["type"],
                "message": probleme["message"],
                "exemple_hex": donnees.hex(),   # hex = texte
                "occurrences": 1,
            }
    return {
        "nom_cible": nom_cible,
        "cas_executes": nb_cas,
        "duree_calcul": time.perf_counter() - debut,
        "bugs": bugs,
    }


def fusionner_resultats(resultats: list) -> dict:
    fusion = {"nom_cible": None, "cas_executes": 0, "duree_calcul": 0.0, "bugs": {}}
    for resultat in resultats:
        fusion["nom_cible"] = resultat["nom_cible"]
        fusion["cas_executes"] += resultat["cas_executes"]
        fusion["duree_calcul"] += resultat["duree_calcul"]
        for signature, bug in resultat["bugs"].items():
            if signature in fusion["bugs"]:
                fusion["bugs"][signature]["occurrences"] += bug["occurrences"]
            else:
                fusion["bugs"][signature] = dict(bug)
    return fusion


def rejouer_bug(nom_cible: str, exemple_hex: str, seuil_lent: float = SEUIL_LENT_SECONDES):
    """Rejoue une entrée sauvegardée : permet de REPRODUIRE un bug trouvé."""
    donnees = bytes.fromhex(exemple_hex)
    return executer_cas(CIBLES[nom_cible], donnees, seuil_lent)

# PARTIE 2 - LES PROCESSUS (MULTIPROCESSING)

NB_PARTS_MAX = 1000   # limite liée au calcul des graines


def decouper_lot(nb_cas: int, graine_aleatoire: int, nb_parts: int = NB_PARTS_PAR_LOT) -> list:
    if nb_cas < 0:
        raise ValueError("nb_cas doit être positif")
    if not 1 <= nb_parts <= NB_PARTS_MAX:
        raise ValueError(f"nb_parts doit être entre 1 et {NB_PARTS_MAX}")
    base, reste = divmod(nb_cas, nb_parts)
    morceaux = []
    for i in range(nb_parts):
        taille = base + (1 if i < reste else 0)
        if taille > 0:
            morceaux.append((taille, graine_aleatoire * NB_PARTS_MAX + i))
    return morceaux


def _verifier_cible(nom_cible: str) -> None:
    """Refuse une cible inconnue AVANT d'envoyer du travail aux processus."""
    if nom_cible not in CIBLES:
        raise ValueError(f"Cible inconnue : {nom_cible}")


def creer_executeur_processus(nb_processus: int = NB_PROCESSUS):
    if nb_processus < 1:
        raise ValueError("nb_processus doit être >= 1")
    contexte = multiprocessing.get_context("spawn")
    return concurrent.futures.ProcessPoolExecutor(max_workers=nb_processus, mp_context=contexte)


def echauffer_processus(executeur, nb_processus: int) -> None:
    futurs = [executeur.submit(executer_lot, "trame", 1, 0) for _ in range(nb_processus)]
    for futur in futurs:
        futur.result()


def executer_lot_sequentiel(nom_cible: str, nb_cas: int, graine_aleatoire: int,
                            nb_parts: int = NB_PARTS_PAR_LOT,
                            seuil_lent: float = SEUIL_LENT_SECONDES) -> dict:
    """Exécute le lot dans le processus courant, morceau après morceau (référence)."""
    _verifier_cible(nom_cible)
    resultats = [executer_lot(nom_cible, nb, graine, seuil_lent)
                 for nb, graine in decouper_lot(nb_cas, graine_aleatoire, nb_parts)]
    fusion = fusionner_resultats(resultats)
    fusion["nom_cible"] = nom_cible
    return fusion


def executer_lot_parallele(executeur, nom_cible: str, nb_cas: int, graine_aleatoire: int,
                           nb_parts: int = NB_PARTS_PAR_LOT,
                           seuil_lent: float = SEUIL_LENT_SECONDES) -> dict:
    """Exécute le lot avec un pool EXISTANT (processus ou threads).

    'executeur' est un ProcessPoolExecutor ou un ThreadPoolExecutor : l'interface
    est la même, ce qui permet de comparer les deux dans la partie 3.
    """
    _verifier_cible(nom_cible)
    futurs = [executeur.submit(executer_lot, nom_cible, nb, graine, seuil_lent)
              for nb, graine in decouper_lot(nb_cas, graine_aleatoire, nb_parts)]
    try:
        resultats = [futur.result() for futur in futurs]   # attend chaque morceau
    except Exception:
        for futur in futurs:
            futur.cancel()    # n'annule que les morceaux pas encore démarrés
        raise
    fusion = fusionner_resultats(resultats)
    fusion["nom_cible"] = nom_cible
    return fusion


# PARTIE 3 - LES MESURES (séquentiel / threads / processus)

SEUIL_ELEVE = 10.0


def chronometrer(fonction):
    """Exécute fonction() et retourne (résultat, durée réelle en secondes)."""
    debut = time.perf_counter()
    resultat = fonction()
    return resultat, time.perf_counter() - debut


def mesurer_modes(cible: str, nb_cas: int, nb_processus: int, graine: int = 1) -> list:
    """Même travail en séquentiel, avec des threads, puis avec des processus.

    Retourne [(mode, secondes, gain)] : le gain est le temps séquentiel divisé par le temps du mode.
    """
    _, sequentiel = chronometrer(lambda: executer_lot_sequentiel(
        cible, nb_cas, graine, seuil_lent=SEUIL_ELEVE))
    with concurrent.futures.ThreadPoolExecutor(max_workers=nb_processus) as threads:
        _, avec_threads = chronometrer(lambda: executer_lot_parallele(
            threads, cible, nb_cas, graine, seuil_lent=SEUIL_ELEVE))
    with creer_executeur_processus(nb_processus) as processus:
        echauffer_processus(processus, nb_processus)    # le démarrage lent n'est pas chronométré
        _, avec_processus = chronometrer(lambda: executer_lot_parallele(
            processus, cible, nb_cas, graine, seuil_lent=SEUIL_ELEVE))
    return [("Séquentiel (1 processus)", sequentiel, 1.0),
            (f"Threads x{nb_processus}", avec_threads, sequentiel / max(avec_threads, 1e-9)),
            (f"Processus x{nb_processus}", avec_processus, sequentiel / max(avec_processus, 1e-9))]


def occurrences_plantages(resultat: dict) -> dict:
    """{signature: occurrences} pour les plantages (sert à comparer deux résultats)."""
    return {signature: bug["occurrences"]
            for signature, bug in resultat["bugs"].items() if bug["genre"] == "plantage"}


def afficher_ligne(nom: str, duree: float, resultat: dict, duree_reference: float) -> None:
    cas_par_seconde = resultat["cas_executes"] / duree
    acceleration = duree_reference / duree
    print(f"{nom:<38}{duree:>8.2f} s{cas_par_seconde:>10.0f}{acceleration:>10.2f}x"
          f"{len(resultat['bugs']):>7}")


def nombre_positif(texte: str) -> int:
    valeur = int(texte)
    if valeur < 1:
        raise argparse.ArgumentTypeError("doit être >= 1")
    return valeur


def lire_arguments():
    analyseur = argparse.ArgumentParser(
        description="FuzzFleet : démonstration du fuzzeur, ou benchmark avec --benchmark")
    analyseur.add_argument("--benchmark", action="store_true",
                           help="compare séquentiel, threads et processus")
    analyseur.add_argument("--cible", choices=list(CIBLES), default="motifs")
    analyseur.add_argument("--nb-cas", type=nombre_positif, default=4000)
    analyseur.add_argument("--processus", type=nombre_positif, nargs="+", default=[NB_PROCESSUS],
                           help="nombres de processus à tester, ex. : --processus 1 2 4 8")
    analyseur.add_argument("--graine", type=int, default=1)
    return analyseur.parse_args()


def lancer_benchmark(args) -> None:
    cas = args.nb_cas
    print(f"Cible '{args.cible}', {cas} cas, {NB_PARTS_PAR_LOT} morceaux par lot\n")
    print(f"{'Mode':<38}{'Temps':>10}{'cas/s':>10}{'Gain':>11}{'Bugs':>7}")
    print("-" * 76)

    # 1. Référence : tout dans le processus courant
    reference, duree_reference = chronometrer(
        lambda: executer_lot_sequentiel(args.cible, cas, args.graine, seuil_lent=SEUIL_ELEVE))
    afficher_ligne("Séquentiel (1 processus)", duree_reference, reference, duree_reference)

    resultats_a_comparer = [("Séquentiel", reference)]

    # 2. Threads : même travail, mais les threads se partagent le GIL
    with concurrent.futures.ThreadPoolExecutor(max_workers=NB_PROCESSUS) as threads:
        res_threads, duree = chronometrer(lambda: executer_lot_parallele(
            threads, args.cible, cas, args.graine, seuil_lent=SEUIL_ELEVE))
    afficher_ligne(f"Threads x{NB_PROCESSUS}", duree, res_threads, duree_reference)
    resultats_a_comparer.append(("Threads", res_threads))

    # 3. Processus : un pool par valeur testée. 'with' referme proprement les processus.
    for nb in args.processus:
        with creer_executeur_processus(nb) as processus:
            res_froid, duree = chronometrer(lambda: executer_lot_parallele(
                processus, args.cible, cas, args.graine, seuil_lent=SEUIL_ELEVE))
            afficher_ligne(f"Processus x{nb} (1er lot, avec démarrage)", duree, res_froid,
                           duree_reference)
            res_chaud, duree = chronometrer(lambda: executer_lot_parallele(
                processus, args.cible, cas, args.graine, seuil_lent=SEUIL_ELEVE))
            afficher_ligne(f"Processus x{nb} (pool déjà démarré)", duree, res_chaud,
                           duree_reference)
        resultats_a_comparer.append((f"Processus x{nb}", res_chaud))

    # 4. Les résultats doivent être identiques quel que soit le mode
    attendu = occurrences_plantages(reference)
    identiques = all(occurrences_plantages(res) == attendu for _, res in resultats_a_comparer)
    print("-" * 76)
    print(f"Mêmes bugs trouvés dans tous les modes : {'oui' if identiques else 'NON'}")
    print("(Gain = temps séquentiel / temps du mode. Plus c'est grand, mieux c'est.)")


def lancer_demonstration() -> None:
    """Lance 1000 cas sur chaque cible et affiche les bugs trouvés."""
    for nom in CIBLES:
        resultat = executer_lot(nom, nb_cas=1000, graine_aleatoire=42)
        print(f"\n=== Cible '{nom}' : {resultat['cas_executes']} cas "
              f"en {resultat['duree_calcul']:.2f} s, {len(resultat['bugs'])} bug(s) ===")
        for signature, bug in resultat["bugs"].items():
            print(f"  - {signature}  x{bug['occurrences']}  ({bug['message']})")


if __name__ == "__main__":
    arguments = lire_arguments()
    if arguments.benchmark:
        lancer_benchmark(arguments)
    else:
        lancer_demonstration()
