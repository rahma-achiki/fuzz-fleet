import argparse
import asyncio
import socket
import sys

from cibles import CIBLES
from commun import (DELAI_SOCKET, DEMANDER_RAPPORT, DEMANDER_STATUT, ERREUR, HOTE,
                    NB_CAS_MAX_JOB, PORT, SOUMETTRE_JOB, TAILLE_ENTETE, TAILLE_MORCEAU,
                    ConnexionFermee, ErreurProtocole, decoder_corps, encoder_message, lire_taille)

PAS_SUIVI = 0.3
DELAI_MAX_JOB = 600.0


class ErreurServeur(Exception):
    """Le serveur a refusé la requête (réponse de type ERREUR)."""


class Connexion:

    def __init__(self, hote: str = HOTE, port: int = PORT, delai: float = DELAI_SOCKET):
        self.hote = hote
        self.port = port
        self.delai = delai
        self.sock = None
        self.boucle = None

    async def __aenter__(self):
        self.boucle = asyncio.get_running_loop()
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.setblocking(False)
        try:
            await asyncio.wait_for(
                self.boucle.sock_connect(self.sock, (self.hote, self.port)), self.delai)
        except BaseException:
            self.sock.close()
            raise
        return self

    async def __aexit__(self, *arguments):
        self.sock.close()

    async def requete(self, message: dict) -> dict:
        """Envoie un message et attend la réponse (délai maximum : self.delai)."""
        reponse = await asyncio.wait_for(self._echange(message), self.delai)
        if reponse["type"] == ERREUR:
            raise ErreurServeur(reponse.get("message", "erreur inconnue"))
        return reponse

    async def _echange(self, message: dict) -> dict:
        await self.boucle.sock_sendall(self.sock, encoder_message(message))
        entete = await self._recevoir(TAILLE_ENTETE)
        corps = await self._recevoir(lire_taille(entete))
        return decoder_corps(corps)

    async def _recevoir(self, nb_octets: int) -> bytes:
        """Lit EXACTEMENT nb_octets (même principe que commun.py, mais avec await)."""
        morceaux = []
        restant = nb_octets
        while restant > 0:
            morceau = await self.boucle.sock_recv(self.sock, min(restant, TAILLE_MORCEAU))
            if not morceau:
                raise ConnexionFermee("Connexion fermée par le serveur")
            morceaux.append(morceau)
            restant -= len(morceau)
        return b"".join(morceaux)


def _signaler(rappel, evenement: dict) -> None:
    if rappel is not None:
        rappel(evenement)


async def executer_job(cible: str, nb_cas: int, graine=None, rappel=None,
                       hote: str = HOTE, port: int = PORT) -> dict:
    async def suivre() -> dict:
        async with Connexion(hote, port) as connexion:
            message = {"type": SOUMETTRE_JOB, "cible": cible, "nb_cas": nb_cas}
            if graine is not None:
                message["graine"] = graine
            cree = await connexion.requete(message)
            job_id = cree["job_id"]
            _signaler(rappel, {"evenement": "cree", "job_id": job_id, "cible": cible,
                               "nb_cas": nb_cas, "nb_lots": cree["nb_lots"],
                               "graine": cree["graine"]})
            while True:
                statut = await connexion.requete({"type": DEMANDER_STATUT, "job_id": job_id})
                _signaler(rappel, {"evenement": "progression", "job": statut["job"],
                                   "noeuds_actifs": statut["noeuds_actifs"]})
                if statut["job"]["etat"] == "termine":
                    break
                await asyncio.sleep(PAS_SUIVI)     # pendant cette pause, les AUTRES jobs avancent
            reponse = await connexion.requete({"type": DEMANDER_RAPPORT, "job_id": job_id})
            _signaler(rappel, {"evenement": "termine", "rapport": reponse["rapport"]})
            return reponse["rapport"]

    return await asyncio.wait_for(suivre(), DELAI_MAX_JOB)


async def executer_jobs(jobs, rappel=None, hote: str = HOTE, port: int = PORT) -> list:

    taches = [executer_job(cible, nb_cas, rappel=rappel, hote=hote, port=port)
              for cible, nb_cas in jobs]
    return await asyncio.gather(*taches, return_exceptions=True)


# Ligne de commande

def lire_job(texte: str) -> tuple:
    """'motifs:30000' -> ('motifs', 30000). Utilisé par argparse."""
    cible, deux_points, nombre = texte.partition(":")
    if (not deux_points or cible not in CIBLES or not nombre.isdecimal()
            or not 1 <= int(nombre) <= NB_CAS_MAX_JOB):
        raise argparse.ArgumentTypeError(
            f"'{texte}' : attendu CIBLE:NB_CAS (cibles : {', '.join(CIBLES)} ; "
            f"nb_cas entre 1 et {NB_CAS_MAX_JOB})")
    return cible, int(nombre)


def afficher_rapport(rapport: dict) -> None:
    print(f"\n=== Job {rapport['job_id']} : {rapport['cible']}, {rapport['cas_executes']} cas ===")
    print(f"  durée réelle          : {rapport['duree_reelle']} s")
    print(f"  débit                 : {rapport['cas_par_seconde']} cas/s")
    print(f"  parallélisme effectif : x{rapport['parallelisme_effectif']} "
          "(temps de calcul cumulé / temps réel)")
    print(f"  nœuds                 : {', '.join(rapport['noeuds'])}")
    print(f"  bugs distincts        : {rapport['nb_bugs']}")
    for signature, bug in rapport["bugs"].items():
        print(f"    - {signature}  x{bug['occurrences']}  ({bug['message']})")


async def commande_run(args) -> int:
    paliers = {}      # job_id -> dernier palier de 10 % affiché

    def rappel(evenement: dict) -> None:
        if evenement["evenement"] == "cree":
            print(f"[job {evenement['job_id']}] créé : {evenement['nb_cas']} cas sur "
                  f"'{evenement['cible']}' ({evenement['nb_lots']} lots)")
        elif evenement["evenement"] == "progression":
            job = evenement["job"]
            palier = (100 * job["lots_termines"] // job["nb_lots"]) // 10 * 10
            if palier > paliers.get(job["job_id"], 0):
                paliers[job["job_id"]] = palier
                print(f"[job {job['job_id']}] {palier} %  ({job['nb_bugs']} bug(s) distinct(s))")

    resultats = await executer_jobs(args.jobs, rappel, args.hote, args.port)
    echecs = 0
    for (cible, _), resultat in zip(args.jobs, resultats):
        if isinstance(resultat, BaseException):
            echecs += 1
            print(f"\nJob '{cible}' abandonné : {type(resultat).__name__} : {resultat}")
        else:
            afficher_rapport(resultat)
    if any(isinstance(resultat, OSError) for resultat in resultats):
        print(f"\nServeur injoignable sur {args.hote}:{args.port} : est-il lancé ? "
              "(python serveur.py)")
    return 1 if echecs else 0


async def commande_statut(args) -> int:
    async with Connexion(args.hote, args.port) as connexion:
        reponse = await connexion.requete({"type": DEMANDER_STATUT})
    print(f"Nœuds actifs : {', '.join(reponse['noeuds_actifs']) or 'aucun'}")
    if not reponse["jobs"]:
        print("Aucun job.")
    for job in reponse["jobs"]:
        print(f"job {job['job_id']:>3}  {job['cible']:<8} {job['etat']:<9} "
              f"lots {job['lots_termines']}/{job['nb_lots']}  "
              f"cas {job['cas_executes']}/{job['nb_cas']}  bugs {job['nb_bugs']}")
    return 0


async def commande_rapport(args) -> int:
    async with Connexion(args.hote, args.port) as connexion:
        reponse = await connexion.requete({"type": DEMANDER_RAPPORT, "job_id": args.job_id})
    afficher_rapport(reponse["rapport"])
    return 0


def main() -> None:
    analyseur = argparse.ArgumentParser(description="Client FuzzFleet (asyncio)")
    analyseur.add_argument("--hote", default=HOTE)
    analyseur.add_argument("--port", type=int, default=PORT)
    commandes = analyseur.add_subparsers(dest="commande", required=True)
    run = commandes.add_parser("run", help="lancer un ou plusieurs jobs en même temps")
    run.add_argument("jobs", nargs="+", type=lire_job, metavar="CIBLE:NB_CAS",
                     help=f"ex. : motifs:30000 config:20000 (cibles : {', '.join(CIBLES)})")
    commandes.add_parser("statut", help="état de tous les jobs")
    rapport = commandes.add_parser("rapport", help="rapport d'un job terminé")
    rapport.add_argument("job_id", type=int)
    args = analyseur.parse_args()
    if not 1 <= args.port <= 65535:
        analyseur.error("le port doit être entre 1 et 65535")

    fonctions = {"run": commande_run, "statut": commande_statut, "rapport": commande_rapport}
    try:
        code = asyncio.run(fonctions[args.commande](args))
    except KeyboardInterrupt:
        print("\nInterrompu (les jobs déjà lancés continuent sur le serveur).")
        code = 130
    except OSError as erreur:
        print(f"Serveur injoignable sur {args.hote}:{args.port} ({erreur}). "
              "Est-il lancé ? (python serveur.py)")
        code = 1
    except (ErreurServeur, ErreurProtocole) as erreur:
        print(f"Erreur : {erreur}")
        code = 1
    sys.exit(code)


if __name__ == "__main__":
    main()
