import argparse
import logging
import os
import socket
import threading
import time
from concurrent.futures.process import BrokenProcessPool

from cibles import CIBLES
from commun import (AUCUN_LOT, BATTEMENT, DELAI_BATTEMENT, DELAI_RECONNEXION, DELAI_SOCKET,
                    DEMANDER_LOT, ENVOYER_RESULTAT, HOTE, LOT, NB_PROCESSUS, OK, PAUSE_SANS_LOT,
                    PORT, TAILLE_LOT, ErreurProtocole, envoyer_message, recevoir_message)
from fuzzeur import creer_executeur_processus, echauffer_processus, executer_lot_parallele

journal = logging.getLogger("fuzzfleet.noeud")

NB_PROCESSUS_MAX = 64


def extraire_lot(lot: dict) -> tuple:
    cible = lot.get("cible")
    nombres = [lot.get(cle) for cle in ("job_id", "lot_id", "nb_cas", "graine")]
    if (not isinstance(cible, str) or cible not in CIBLES
            or any(type(valeur) is not int for valeur in nombres)):
        raise ErreurProtocole("lot invalide reçu du serveur")
    job_id, lot_id, nb_cas, graine = nombres
    if not 1 <= nb_cas <= TAILLE_LOT or graine < 0 or lot_id < 0 or job_id < 1:
        raise ErreurProtocole("lot invalide reçu du serveur")
    return job_id, lot_id, cible, nb_cas, graine


class Noeud:

    def __init__(self, nom: str, hote: str = HOTE, port: int = PORT,
                 nb_processus: int = NB_PROCESSUS, delai_battement: float = DELAI_BATTEMENT,
                 pause_sans_lot: float = PAUSE_SANS_LOT,
                 delai_reconnexion: float = DELAI_RECONNEXION):
        if not isinstance(nom, str) or not 1 <= len(nom) <= 64:
            raise ValueError("le nom du nœud doit faire de 1 à 64 caractères")
        if not 1 <= nb_processus <= NB_PROCESSUS_MAX:
            raise ValueError(f"nb_processus doit être entre 1 et {NB_PROCESSUS_MAX}")
        self.nom = nom
        self.hote = hote
        self.port = port
        self.nb_processus = nb_processus
        self.delai_battement = delai_battement
        self.pause_sans_lot = pause_sans_lot
        self.delai_reconnexion = delai_reconnexion

        self.arret = threading.Event()     # levé quand on demande l'arrêt
        self.pret = threading.Event()      # levé quand les processus sont démarrés
        self.fil_principal = None
        self.fil_battement = None

        self.etat = "arrete"               # arrete, demarrage, attente, calcul, reconnexion
        self.lots_traites = 0
        self.cas_executes = 0
        self.duree_calcul = 0.0            # temps de calcul cumulé de tous les processus

    def demarrer(self) -> None:
        if self.fil_principal is not None and self.fil_principal.is_alive():
            raise RuntimeError("ce nœud est déjà démarré")
        self.arret.clear()
        self.pret.clear()
        self.etat = "demarrage"
        self.fil_principal = threading.Thread(target=self._boucle, name=f"noeud-{self.nom}",
                                              daemon=True)
        self.fil_battement = threading.Thread(target=self._boucle_battement,
                                              name=f"battement-{self.nom}", daemon=True)
        self.fil_principal.start()
        self.fil_battement.start()

    def arreter(self, delai: float = 30.0) -> None:
        """Demande l'arrêt et attend. Le lot en cours est terminé et envoyé avant de quitter."""
        self.arret.set()
        for fil in (self.fil_principal, self.fil_battement):
            if fil is not None:
                fil.join(timeout=delai)

    def attendre(self) -> None:
        """Bloque tant que le nœud tourne (par petits pas : Ctrl+C reste possible sous Windows)."""
        while self.fil_principal is not None and self.fil_principal.is_alive():
            self.fil_principal.join(timeout=0.5)

    def statistiques(self) -> dict:
        return {"nom": self.nom, "etat": self.etat, "nb_processus": self.nb_processus,
                "lots_traites": self.lots_traites, "cas_executes": self.cas_executes,
                "duree_calcul": round(self.duree_calcul, 3)}

    # Thread principal : calcul
    
    def _boucle(self) -> None:
        try:
            while not self.arret.is_set():
                try:
                    with creer_executeur_processus(self.nb_processus) as pool:
                        self.etat = "demarrage"
                        echauffer_processus(pool, self.nb_processus)
                        self.pret.set()
                        self._travailler_avec_reconnexion(pool)
                except BrokenProcessPool:
                    # Un processus de calcul est mort (tué, mémoire...) : le pool entier
                    # est inutilisable. On en recrée un ; le lot perdu sera redonné par le serveur.
                    journal.error("un processus de calcul est mort : le pool est recréé")
                    self.arret.wait(1.0)
        except Exception:                      # une erreur inattendue ne doit pas passer sous silence
            journal.exception("erreur inattendue : le nœud %s s'arrête", self.nom)
        finally:
            self.etat = "arrete"

    def _travailler_avec_reconnexion(self, pool) -> None:
        while not self.arret.is_set():
            try:
                self._travailler(pool)
            except (OSError, ErreurProtocole) as erreur:     # réseau coupé, serveur absent...
                if self.etat != "reconnexion":               # on ne répète pas le message
                    journal.warning("serveur injoignable ou réponse invalide (%s) : "
                                    "nouvel essai toutes les %.1f s", erreur, self.delai_reconnexion)
                self.etat = "reconnexion"
                self.arret.wait(self.delai_reconnexion)

    def _travailler(self, pool) -> None:
        """Une connexion : demande un lot, le calcule, rend le résultat, recommence."""
        with self._connecter() as connexion:
            journal.info("connecté au serveur %s:%s", self.hote, self.port)
            self.etat = "attente"
            while not self.arret.is_set():
                reponse = self._echanger(connexion, {"type": DEMANDER_LOT, "noeud": self.nom})
                if reponse["type"] == AUCUN_LOT:
                    self.etat = "attente"
                    self.arret.wait(self.pause_sans_lot)
                elif reponse["type"] == LOT:
                    self._traiter_lot(connexion, pool, reponse)
                else:
                    raise ErreurProtocole(
                        f"réponse inattendue du serveur : {reponse.get('message', reponse['type'])}")

    def _traiter_lot(self, connexion, pool, lot: dict) -> None:
        job_id, lot_id, cible, nb_cas, graine = extraire_lot(lot)
        self.etat = "calcul"
        debut = time.perf_counter()
        # Le calcul est réparti entre les processus ; le thread principal attend ici.
        # Pendant ce temps, le thread de battement continue de prévenir le serveur.
        resultat = executer_lot_parallele(pool, cible, nb_cas, graine)
        duree = time.perf_counter() - debut

        reponse = self._echanger(connexion, {
            "type": ENVOYER_RESULTAT, "noeud": self.nom,
            "job_id": job_id, "lot_id": lot_id, "resultat": resultat})
        if reponse["type"] != OK:
            journal.error("résultat du lot %s (job %s) refusé : %s", lot_id, job_id,
                          reponse.get("message"))
            return
        if not reponse.get("ignore"):          # "ignore" : un autre nœud avait déjà rendu ce lot
            self.lots_traites += 1
            self.cas_executes += nb_cas
            self.duree_calcul += resultat["duree_calcul"]
        journal.info("lot %s du job %s : %s cas en %.2f s, %s bug(s) distinct(s)", lot_id, job_id,
                     nb_cas, duree, len(resultat["bugs"]))

    # Thread de battement
   
    def _boucle_battement(self) -> None:
        """Toutes les delai_battement secondes : BATTEMENT -> OK, sur SA connexion."""
        connexion = None
        while not self.arret.wait(self.delai_battement):    # wait() rend True quand l'arrêt est demandé
            try:
                if connexion is None:
                    connexion = self._connecter()
                self._echanger(connexion, {"type": BATTEMENT, "noeud": self.nom})
            except (OSError, ErreurProtocole):
                if connexion is not None:
                    connexion.close()
                connexion = None
        if connexion is not None:
            connexion.close()

    # Réseau
    def _connecter(self) -> socket.socket:
        # Le délai s'applique aussi à tous les envois et réceptions qui suivent.
        return socket.create_connection((self.hote, self.port), timeout=DELAI_SOCKET)

    @staticmethod
    def _echanger(connexion: socket.socket, message: dict) -> dict:
        """Une requête, une réponse."""
        envoyer_message(connexion, message)
        return recevoir_message(connexion)


# Ligne de commande
def lire_arguments():
    analyseur = argparse.ArgumentParser(description="Nœud de calcul FuzzFleet")
    analyseur.add_argument("--nom", default=f"noeud-{os.getpid()}",
                           help="nom du nœud, affiché dans les rapports (défaut : noeud-<pid>)")
    analyseur.add_argument("--processus", type=int, default=NB_PROCESSUS,
                           help="nombre de processus de calcul")
    analyseur.add_argument("--hote", default=HOTE)
    analyseur.add_argument("--port", type=int, default=PORT)
    args = analyseur.parse_args()
    if not 1 <= args.port <= 65535:
        analyseur.error("le port doit être entre 1 et 65535")
    if not 1 <= args.processus <= NB_PROCESSUS_MAX:
        analyseur.error(f"--processus doit être entre 1 et {NB_PROCESSUS_MAX}")
    if not 1 <= len(args.nom) <= 64:
        analyseur.error("--nom doit faire de 1 à 64 caractères")
    return args


def main() -> None:
    args = lire_arguments()
    logging.basicConfig(level=logging.INFO, datefmt="%H:%M:%S",
                        format="%(asctime)s [%(threadName)s] %(message)s")
    noeud = Noeud(args.nom, args.hote, args.port, args.processus)
    noeud.demarrer()
    journal.info("Nœud '%s' démarré : %s processus, serveur %s:%s (Ctrl+C pour arrêter)",
                 noeud.nom, noeud.nb_processus, noeud.hote, noeud.port)
    try:
        noeud.attendre()
    except KeyboardInterrupt:
        journal.info("Arrêt demandé : le lot en cours est terminé avant de quitter")
    finally:
        noeud.arreter()
        bilan = noeud.statistiques()
        journal.info("Bilan : %s lot(s), %s cas exécutés", bilan["lots_traites"],
                     bilan["cas_executes"])

if __name__ == "__main__":
    main()
