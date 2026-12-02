
import argparse
import collections
import json
import logging
import math
import random
import re
import socket
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path

from cibles import CIBLES
from commun import (AUCUN_LOT, BATTEMENT, DELAI_BATTEMENT, DELAI_INACTIVITE_CLIENT,
                    DELAI_LOT_EXPIRE, DEMANDER_LOT, DEMANDER_RAPPORT, DEMANDER_STATUT,
                    DOSSIER_RESULTATS, ENVOYER_RESULTAT, ERREUR, HOTE, LOT, NB_CAS_MAX_JOB,
                    NB_CLIENTS_MAX, NB_JOBS_ACTIFS_MAX, NB_THREADS_STOCKAGE, OK, PORT, RAPPORT,
                    SOUMETTRE_JOB, STATUT, TAILLE_LOT, TAILLE_MAX_ENTREE, ConnexionFermee,
                    ErreurProtocole, envoyer_message, recevoir_message)
from fuzzeur import fusionner_resultats

journal = logging.getLogger("fuzzfleet.serveur")

GRAINE_MAX = 999_999
NB_LOTS_MAX_PAR_JOB = 100_000
GENRES_VALIDES = ("plantage", "lent")

def nom_fichier_sur(signature: str) -> str:
    """Transforme une signature en nom de fichier valide sous Windows et Linux.

    On ne garde que lettres, chiffres, '_', '.', '-'. Ainsi "../../x" ou
    "C:\\Windows" ne peuvent pas sortir du dossier prévu (sécurité).
    """
    return re.sub(r"[^A-Za-z0-9_.-]", "_", signature)[:80]


def _ecrire_un_crash(tache) -> None:
    """Écrit UN fichier de crash. tache = (chemin, octets)."""
    chemin, octets = tache
    chemin.write_bytes(octets)


def sauvegarder_crashs(rapport: dict, dossier=DOSSIER_RESULTATS,
                       nb_threads: int = NB_THREADS_STOCKAGE) -> list:
    """Écrit un fichier .bin par bug, en parallèle avec des threads."""
    dossier_crashs = Path(dossier) / "crashs" / f"job_{rapport['job_id']}"
    dossier_crashs.mkdir(parents=True, exist_ok=True)

    taches = []
    for numero, (signature, bug) in enumerate(rapport["bugs"].items()):
        # Le numéro évite les collisions et les noms réservés de Windows (CON, NUL...)
        chemin = dossier_crashs / f"{numero:02d}_{nom_fichier_sur(signature)}.bin"
        taches.append((chemin, bytes.fromhex(bug["exemple_hex"])))

    with ThreadPoolExecutor(max_workers=nb_threads) as executeur:
        # list() oblige à lire tous les résultats : une erreur d'écriture remonte ici
        list(executeur.map(_ecrire_un_crash, taches))
    return [chemin for chemin, _ in taches]


def sauvegarder_rapport(rapport: dict, dossier=DOSSIER_RESULTATS) -> Path:
    """Écrit le rapport JSON puis les fichiers de crash. Retourne le chemin du JSON."""
    dossier = Path(dossier)
    dossier.mkdir(parents=True, exist_ok=True)
    chemin = dossier / f"rapport_job_{rapport['job_id']}.json"

    # On écrit d'abord dans un fichier temporaire, puis on le renomme : on ne
    # voit jamais un rapport à moitié écrit, même si le programme s'arrête.
    temporaire = chemin.with_name(chemin.name + ".tmp")
    temporaire.write_text(json.dumps(rapport, indent=2, ensure_ascii=False), encoding="utf-8")
    temporaire.replace(chemin)

    sauvegarder_crashs(rapport, dossier)
    return chemin


def charger_rapport(chemin) -> dict:
    """Relit un rapport JSON sauvegardé."""
    return json.loads(Path(chemin).read_text(encoding="utf-8"))

# Validation des données reçues du réseau
def lire_entier(message: dict, cle: str, minimum: int, maximum: int) -> int:
    valeur = message.get(cle)
    if isinstance(valeur, bool) or not isinstance(valeur, int):   # bool est un int en Python !
        raise ValueError(f"'{cle}' doit être un entier")
    if not minimum <= valeur <= maximum:
        raise ValueError(f"'{cle}' doit être entre {minimum} et {maximum}")
    return valeur


def lire_texte(message: dict, cle: str, longueur_max: int = 64) -> str:
    valeur = message.get(cle)
    if not isinstance(valeur, str) or not 1 <= len(valeur) <= longueur_max:
        raise ValueError(f"'{cle}' doit être un texte de 1 à {longueur_max} caractères")
    return valeur


def _nombre_positif(valeur) -> bool:
    return (isinstance(valeur, (int, float)) and not isinstance(valeur, bool)
            and math.isfinite(valeur) and valeur >= 0)


def _texte_borne(valeur, minimum: int, maximum: int) -> bool:
    return isinstance(valeur, str) and minimum <= len(valeur) <= maximum


def nettoyer_resultat(resultat, cible: str, nb_cas_attendu: int) -> dict:
    if not isinstance(resultat, dict):
        raise ValueError("'resultat' doit être un objet")
    if resultat.get("nom_cible") != cible:
        raise ValueError("la cible du résultat ne correspond pas au job")
    cas = resultat.get("cas_executes")
    if type(cas) is not int or cas != nb_cas_attendu:
        raise ValueError("nombre de cas exécutés incorrect")
    if not _nombre_positif(resultat.get("duree_calcul")):
        raise ValueError("durée de calcul invalide")
    bugs = resultat.get("bugs")
    if not isinstance(bugs, dict) or len(bugs) > 1000:
        raise ValueError("liste de bugs invalide")

    propres = {}
    for signature, bug in bugs.items():
        if not _texte_borne(signature, 1, 200) or not isinstance(bug, dict):
            raise ValueError("bug invalide")
        hexa = bug.get("exemple_hex")
        if not _texte_borne(hexa, 0, 2 * TAILLE_MAX_ENTREE):
            raise ValueError("exemple_hex invalide")
        try:
            hexa_canonique = bytes.fromhex(hexa).hex() == hexa
        except ValueError:
            hexa_canonique = False
        occurrences = bug.get("occurrences")
        if (bug.get("genre") not in GENRES_VALIDES
                or not _texte_borne(bug.get("type"), 1, 100)
                or not _texte_borne(bug.get("message"), 0, 500)
                or not hexa_canonique
                or type(occurrences) is not int
                or not 1 <= occurrences <= nb_cas_attendu):
            raise ValueError(f"bug mal formé : {signature[:50]}")
        propres[signature] = {"genre": bug["genre"], "type": bug["type"],
                              "message": bug["message"], "exemple_hex": hexa,
                              "occurrences": occurrences}
    return {"nom_cible": cible, "cas_executes": nb_cas_attendu,
            "duree_calcul": float(resultat["duree_calcul"]), "bugs": propres}

# État partagé du serveur
class EtatServeur:

    def __init__(self, dossier_resultats=DOSSIER_RESULTATS, delai_lot_expire=DELAI_LOT_EXPIRE):
        self.dossier_resultats = Path(dossier_resultats)
        self.delai_lot_expire = delai_lot_expire
        self.verrou = threading.Lock()
        self.jobs = {}                        # job_id -> dictionnaire du job
        self.file_lots = collections.deque()  # (job_id, lot_id) en attente
        self.noeuds = {}                      # nom du nœud -> dernier signe de vie
        self.prochain_job_id = 1

    # --- jobs ---
    def soumettre_job(self, cible: str, nb_cas: int, graine: int):
        """Crée un job et met ses lots dans la file. Retourne (job_id, nb_lots)."""
        if cible not in CIBLES:
            raise ValueError(f"cible inconnue : {cible}")
        nb_lots = -(-nb_cas // TAILLE_LOT)    # division arrondie vers le haut
        if nb_lots >= NB_LOTS_MAX_PAR_JOB:
            raise ValueError("trop de lots pour un seul job")
        lots = {}
        restant = nb_cas
        for lot_id in range(nb_lots):
            taille = min(TAILLE_LOT, restant)
            restant -= taille
            lots[lot_id] = {"nb_cas": taille, "graine": graine * NB_LOTS_MAX_PAR_JOB + lot_id,
                            "etat": "attente", "noeud": None, "debut": None}
        with self.verrou:
            actifs = sum(1 for job in self.jobs.values() if job["etat"] == "en_cours")
            if actifs >= NB_JOBS_ACTIFS_MAX:
                raise ValueError("trop de jobs en cours, réessaie plus tard")
            job_id = self.prochain_job_id
            self.prochain_job_id += 1
            self.jobs[job_id] = {
                "id": job_id, "cible": cible, "nb_cas": nb_cas, "graine": graine,
                "etat": "en_cours", "lots": lots, "lots_termines": 0,
                "resultat": {"nom_cible": cible, "cas_executes": 0, "duree_calcul": 0.0, "bugs": {}},
                "debut": time.monotonic(), "fin": None, "rapport": None}
            for lot_id in lots:
                self.file_lots.append((job_id, lot_id))
        return job_id, nb_lots

    def donner_lot(self, nom_noeud: str):
        """Donne le prochain lot à un nœud (ou None s'il n'y en a plus)."""
        with self.verrou:
            self._noter_noeud(nom_noeud)
            self._remettre_lots_expires()
            while self.file_lots:
                job_id, lot_id = self.file_lots.popleft()
                lot = self.jobs[job_id]["lots"][lot_id]
                if lot["etat"] != "attente":
                    continue
                lot["etat"] = "en_cours"
                lot["noeud"] = nom_noeud
                lot["debut"] = time.monotonic()
                return {"job_id": job_id, "lot_id": lot_id, "cible": self.jobs[job_id]["cible"],
                        "nb_cas": lot["nb_cas"], "graine": lot["graine"]}
            return None

    def enregistrer_resultat(self, nom_noeud: str, job_id: int, lot_id: int, resultat):
        """Enregistre le résultat d'un lot. Retourne (accepte, rapport_si_job_termine)."""
        with self.verrou:
            self._noter_noeud(nom_noeud)
            job = self.jobs.get(job_id)
            if job is None or lot_id not in job["lots"]:
                raise ValueError("job ou lot inconnu")
            lot = job["lots"][lot_id]
            if lot["etat"] == "termine":
                return False, None                # doublon : on ignore sans erreur
            propre = nettoyer_resultat(resultat, job["cible"], lot["nb_cas"])
            # Dédoublonnage global : les bugs de même signature sont additionnés
            job["resultat"] = fusionner_resultats([job["resultat"], propre])
            lot["etat"] = "termine"
            lot["noeud"] = nom_noeud
            job["lots_termines"] += 1
            if job["lots_termines"] < len(job["lots"]):
                return True, None
            job["etat"] = "termine"
            job["fin"] = time.monotonic()
            job["rapport"] = self._construire_rapport(job)
            return True, job["rapport"]

    # --- nœuds ---
    def noter_noeud(self, nom_noeud: str) -> None:
        with self.verrou:
            self._noter_noeud(nom_noeud)

    # --- consultation ---
    def statut(self, job_id=None) -> dict:
        with self.verrou:
            actifs = self._noeuds_actifs()
            if job_id is None:
                return {"jobs": [self._resume(job) for job in self.jobs.values()],
                        "noeuds_actifs": actifs}
            job = self.jobs.get(job_id)
            if job is None:
                raise ValueError("job inconnu")
            return {"job": self._resume(job), "noeuds_actifs": actifs}

    def rapport(self, job_id: int) -> dict:
        with self.verrou:
            job = self.jobs.get(job_id)
            if job is None:
                raise ValueError("job inconnu")
            if job["rapport"] is None:
                raise ValueError("job pas encore terminé")
            return job["rapport"]

    # --- méthodes internes : le verrou est DÉJÀ pris par l'appelant ---
    def _noter_noeud(self, nom_noeud: str) -> None:
        self.noeuds[nom_noeud] = time.monotonic()

    def _noeuds_actifs(self) -> list:
        limite = 3 * DELAI_BATTEMENT
        maintenant = time.monotonic()
        return sorted(nom for nom, vu in self.noeuds.items() if maintenant - vu < limite)

    def _remettre_lots_expires(self) -> None:
        """Un nœud a peut-être planté : ses lots trop anciens retournent dans la file."""
        maintenant = time.monotonic()
        for job in self.jobs.values():
            if job["etat"] != "en_cours":
                continue
            for lot_id, lot in job["lots"].items():
                if lot["etat"] == "en_cours" and maintenant - lot["debut"] > self.delai_lot_expire:
                    lot["etat"] = "attente"
                    self.file_lots.appendleft((job["id"], lot_id))
                    journal.warning("lot %s du job %s redistribué (nœud %s trop lent ou arrêté)",
                                    lot_id, job["id"], lot["noeud"])

    @staticmethod
    def _resume(job: dict) -> dict:
        return {"job_id": job["id"], "cible": job["cible"], "etat": job["etat"],
                "nb_lots": len(job["lots"]), "lots_termines": job["lots_termines"],
                "lots_en_cours": sum(1 for lot in job["lots"].values() if lot["etat"] == "en_cours"),
                "nb_cas": job["nb_cas"], "cas_executes": job["resultat"]["cas_executes"],
                "nb_bugs": len(job["resultat"]["bugs"])}

    @staticmethod
    def _construire_rapport(job: dict) -> dict:
        resultat = job["resultat"]
        duree_reelle = job["fin"] - job["debut"]
        cumulee = resultat["duree_calcul"]
        return {
            "job_id": job["id"], "cible": job["cible"], "graine": job["graine"],
            "date": datetime.now().isoformat(timespec="seconds"),
            "nb_lots": len(job["lots"]), "cas_executes": resultat["cas_executes"],
            "duree_reelle": round(duree_reelle, 3),
            "duree_calcul_cumulee": round(cumulee, 3),
            # temps de calcul cumulé / temps réel : ~ nombre de cœurs réellement occupés
            "parallelisme_effectif": round(cumulee / duree_reelle, 2) if duree_reelle > 0 else None,
            "cas_par_seconde": round(resultat["cas_executes"] / duree_reelle) if duree_reelle > 0 else None,
            "noeuds": sorted({lot["noeud"] for lot in job["lots"].values() if lot["noeud"]}),
            "nb_bugs": len(resultat["bugs"]), "bugs": resultat["bugs"]}


# Traitement d'une requête
def traiter_message(etat: EtatServeur, message: dict) -> dict:
    """Transforme une requête en réponse. Ne lève jamais d'exception."""
    try:
        return _traiter(etat, message)
    except ValueError as erreur:                 # entrée invalide : message clair pour l'appelant
        return {"type": ERREUR, "message": str(erreur)}
    except Exception:                            # vrai bug du serveur : on le journalise
        journal.exception("erreur interne")
        return {"type": ERREUR, "message": "erreur interne du serveur"}


def _traiter(etat: EtatServeur, message: dict) -> dict:
    type_message = message["type"]

    if type_message == SOUMETTRE_JOB:
        cible = lire_texte(message, "cible")
        nb_cas = lire_entier(message, "nb_cas", 1, NB_CAS_MAX_JOB)
        if "graine" in message:
            graine = lire_entier(message, "graine", 0, GRAINE_MAX)
        else:
            graine = random.randrange(1, GRAINE_MAX)
        job_id, nb_lots = etat.soumettre_job(cible, nb_cas, graine)
        journal.info("job %s créé : cible=%s, %s cas, %s lots", job_id, cible, nb_cas, nb_lots)
        return {"type": OK, "job_id": job_id, "nb_lots": nb_lots, "graine": graine}

    if type_message == DEMANDER_LOT:
        lot = etat.donner_lot(lire_texte(message, "noeud"))
        if lot is None:
            return {"type": AUCUN_LOT}
        journal.info("lot %s du job %s donné à %s", lot["lot_id"], lot["job_id"], message["noeud"])
        return {"type": LOT, **lot}

    if type_message == ENVOYER_RESULTAT:
        nom = lire_texte(message, "noeud")
        job_id = lire_entier(message, "job_id", 1, 10**9)
        lot_id = lire_entier(message, "lot_id", 0, NB_LOTS_MAX_PAR_JOB)
        accepte, rapport = etat.enregistrer_resultat(nom, job_id, lot_id, message.get("resultat"))
        if rapport is not None:
            journal.info("job %s terminé : %s cas, %s bug(s)", job_id,
                         rapport["cas_executes"], rapport["nb_bugs"])
            try:                                  # écriture disque, HORS du verrou
                sauvegarder_rapport(rapport, etat.dossier_resultats)
            except OSError as erreur:
                journal.error("sauvegarde du rapport impossible : %s", erreur)
        return {"type": OK, "job_id": job_id, "job_termine": rapport is not None,
                "ignore": not accepte}

    if type_message == BATTEMENT:
        etat.noter_noeud(lire_texte(message, "noeud"))
        return {"type": OK}

    if type_message == DEMANDER_STATUT:
        job_id = lire_entier(message, "job_id", 1, 10**9) if "job_id" in message else None
        return {"type": STATUT, **etat.statut(job_id)}

    if type_message == DEMANDER_RAPPORT:
        job_id = lire_entier(message, "job_id", 1, 10**9)
        return {"type": RAPPORT, "rapport": etat.rapport(job_id)}

    raise ValueError(f"type de message inconnu : {str(type_message)[:30]}")

# Le serveur réseau
class Serveur:
    def __init__(self, hote=HOTE, port=PORT, dossier_resultats=DOSSIER_RESULTATS,
                 nb_clients_max=NB_CLIENTS_MAX, delai_inactivite=DELAI_INACTIVITE_CLIENT,
                 delai_lot_expire=DELAI_LOT_EXPIRE):
        self.hote = hote
        self.port = port
        self.etat = EtatServeur(dossier_resultats, delai_lot_expire)
        self.delai_inactivite = delai_inactivite
        self.places_clients = threading.BoundedSemaphore(nb_clients_max)
        self.arret = threading.Event()
        self.socket_ecoute = None
        self.fil_acceptation = None
        self.connexions = set()
        self.verrou_connexions = threading.Lock()

    def demarrer(self) -> None:
        self.socket_ecoute = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            if sys.platform != "win32":
                self.socket_ecoute.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            self.socket_ecoute.bind((self.hote, self.port))
            self.socket_ecoute.listen()
        except OSError:
            self.socket_ecoute.close()
            raise
        # Délai de 0,5 s sur accept() : la boucle peut ainsi vérifier régulièrement
        # si on demande l'arrêt (sous Windows, Ctrl+C n'interrompt pas un accept bloquant).
        self.socket_ecoute.settimeout(0.5)
        self.port = self.socket_ecoute.getsockname()[1]
        self.arret.clear()
        self.fil_acceptation = threading.Thread(target=self._boucle_acceptation,
                                                name="acceptation", daemon=True)
        self.fil_acceptation.start()

    def arreter(self) -> None:
        self.arret.set()
        if self.fil_acceptation is not None:
            self.fil_acceptation.join(timeout=2)
            self.fil_acceptation = None
        if self.socket_ecoute is not None:
            self.socket_ecoute.close()
            self.socket_ecoute = None
        with self.verrou_connexions:
            connexions = list(self.connexions)
        for connexion in connexions:
            try:
                connexion.shutdown(socket.SHUT_RDWR)   # réveille le thread qui attend un message
            except OSError:
                pass
            connexion.close()

    def __enter__(self):
        self.demarrer()
        return self

    def __exit__(self, *arguments):
        self.arreter()

    def _boucle_acceptation(self) -> None:
        while not self.arret.is_set():
            try:
                connexion, adresse = self.socket_ecoute.accept()
            except TimeoutError:
                continue                       # rien reçu depuis 0,5 s : on revérifie l'arrêt
            except OSError as erreur:
                if self.arret.is_set() or self.socket_ecoute.fileno() == -1:
                    break
                journal.warning("accept a échoué : %s", erreur)
                time.sleep(0.05)
                continue
            if not self.places_clients.acquire(blocking=False):
                self._refuser(connexion)
                continue
            with self.verrou_connexions:
                self.connexions.add(connexion)
            threading.Thread(target=self._gerer_client, args=(connexion, adresse),
                             name=f"client-{adresse[0]}:{adresse[1]}", daemon=True).start()

    @staticmethod
    def _refuser(connexion: socket.socket) -> None:
        try:
            connexion.settimeout(1.0)
            envoyer_message(connexion, {"type": ERREUR, "message": "serveur plein"})
        except OSError:
            pass
        finally:
            connexion.close()

    def _gerer_client(self, connexion: socket.socket, adresse) -> None:
        """Boucle d'un thread : lit une requête, répond, recommence."""
        journal.info("connexion de %s:%s", adresse[0], adresse[1])
        try:
            connexion.settimeout(self.delai_inactivite)
            while not self.arret.is_set():
                try:
                    message = recevoir_message(connexion)
                except ConnexionFermee:        # (avant ErreurProtocole : c'est une sous-classe)
                    journal.info("déconnexion normale")
                    break
                except ErreurProtocole as erreur:
                    # Après un message invalide le flux est désynchronisé : on coupe.
                    journal.warning("message invalide : %s", erreur)
                    self._envoyer_erreur(connexion, str(erreur))
                    break
                except TimeoutError:
                    journal.info("connexion inactive depuis trop longtemps, fermeture")
                    break
                reponse = traiter_message(self.etat, message)
                try:
                    envoyer_message(connexion, reponse)
                except ErreurProtocole:        # réponse plus grosse que la taille maximale
                    self._envoyer_erreur(connexion, "réponse trop volumineuse")
        except OSError as erreur:              # connexion coupée brutalement, etc.
            journal.info("erreur réseau : %s", erreur)
        finally:
            with self.verrou_connexions:
                self.connexions.discard(connexion)
            connexion.close()
            self.places_clients.release()

    @staticmethod
    def _envoyer_erreur(connexion: socket.socket, texte: str) -> None:
        try:
            envoyer_message(connexion, {"type": ERREUR, "message": texte[:200]})
        except OSError:
            pass


def lire_arguments():
    analyseur = argparse.ArgumentParser(description="Serveur FuzzFleet")
    analyseur.add_argument("--hote", default=HOTE,
                           help="adresse d'écoute (garde 127.0.0.1 : accessible seulement depuis ce PC)")
    analyseur.add_argument("--port", type=int, default=PORT)
    args = analyseur.parse_args()
    if not 1 <= args.port <= 65535:
        analyseur.error("le port doit être entre 1 et 65535")
    return args


def main() -> None:
    args = lire_arguments()
    logging.basicConfig(level=logging.INFO, datefmt="%H:%M:%S",
                        format="%(asctime)s [%(threadName)s] %(message)s")
    try:
        with Serveur(args.hote, args.port) as serveur:
            journal.info("Serveur FuzzFleet prêt sur %s:%s (Ctrl+C pour arrêter)",
                         serveur.hote, serveur.port)
            while True:
                time.sleep(0.5)
    except KeyboardInterrupt:
        journal.info("Arrêt demandé, serveur fermé proprement")
    except OSError as erreur:
        journal.error("Impossible de démarrer le serveur : %s", erreur)
        sys.exit(1)


if __name__ == "__main__":
    main()
