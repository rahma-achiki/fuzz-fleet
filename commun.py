import json
import socket
import struct
from pathlib import Path

# PARTIE 1 - RÉGLAGES
RACINE = Path(__file__).resolve().parent

# --- Réseau (sockets) ---
HOTE = "127.0.0.1"
PORT = 9000
DELAI_SOCKET = 10.0
TAILLE_MAX_MESSAGE = 5 * 1024 * 1024

# --- Multiprocessing  ---
NB_PROCESSUS = 4
NB_PARTS_PAR_LOT = 16

# --- Fuzzing ---
TAILLE_LOT = 2000
TAILLE_MAX_ENTREE = 512
SEUIL_LENT_SECONDES = 0.03

# --- Serveur
NB_CAS_MAX_JOB = 1_000_000
NB_JOBS_ACTIFS_MAX = 20
NB_CLIENTS_MAX = 50
DELAI_INACTIVITE_CLIENT = 60.0
DELAI_LOT_EXPIRE = 60.0

# --- Nœuds ---
DELAI_BATTEMENT = 2.0
PAUSE_SANS_LOT = 0.5
DELAI_RECONNEXION = 1.0

DOSSIER_RESULTATS = RACINE / "resultats"
NB_THREADS_STOCKAGE = 4


# PARTIE 2 - PROTOCOLE DES SOCKETS
# Client -> serveur
SOUMETTRE_JOB = "SOUMETTRE_JOB"
DEMANDER_STATUT = "DEMANDER_STATUT"
DEMANDER_RAPPORT = "DEMANDER_RAPPORT"
# Nœud -> serveur
DEMANDER_LOT = "DEMANDER_LOT"
ENVOYER_RESULTAT = "ENVOYER_RESULTAT"
BATTEMENT = "BATTEMENT"
# Serveur -> client ou nœud
OK = "OK"
LOT = "LOT"
AUCUN_LOT = "AUCUN_LOT"
STATUT = "STATUT"
RAPPORT = "RAPPORT"
ERREUR = "ERREUR"

TAILLE_ENTETE = 4
TAILLE_MORCEAU = 65536


class ErreurProtocole(Exception):
    """Message invalide (JSON cassé, trop gros, champ 'type' absent...)."""


class ConnexionFermee(ErreurProtocole):
    """L'autre côté a fermé la connexion (proprement ou en plein message)."""


def encoder_message(message: dict) -> bytes:
    """Transforme un dictionnaire en octets prêts à être envoyés."""
    corps = json.dumps(message).encode("utf-8")
    if len(corps) > TAILLE_MAX_MESSAGE:
        raise ErreurProtocole(f"Message trop gros : {len(corps)} octets")
    # ">I" = entier non signé de 4 octets, "big-endian"
    return struct.pack(">I", len(corps)) + corps


def lire_taille(entete: bytes) -> int:
    """Lit la taille du corps dans l'en-tête et vérifie qu'elle est raisonnable."""
    (taille,) = struct.unpack(">I", entete)
    if taille > TAILLE_MAX_MESSAGE:
        raise ErreurProtocole(f"Taille annoncée trop grande : {taille} octets")
    return taille


def decoder_corps(corps: bytes) -> dict:
    """Transforme le corps reçu en dictionnaire et vérifie sa forme."""
    try:
        message = json.loads(corps.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as erreur:
        raise ErreurProtocole(f"Corps invalide : {erreur}") from erreur
    if not isinstance(message, dict) or "type" not in message:
        raise ErreurProtocole("Le message doit être un objet JSON avec un champ 'type'")
    return message


def envoyer_message(sock: socket.socket, message: dict) -> None:
    """Envoie un message complet. sendall() boucle jusqu'à tout envoyer."""
    sock.sendall(encoder_message(message))


def _recevoir_exactement(sock: socket.socket, nb_octets: int) -> bytes:
    """Lit EXACTEMENT nb_octets (recv peut en rendre moins : on boucle)."""
    morceaux = []
    restant = nb_octets
    while restant > 0:
        morceau = sock.recv(min(restant, TAILLE_MORCEAU))
        if not morceau:  # recv renvoie b"" quand l'autre côté a fermé
            raise ConnexionFermee("Connexion fermée par l'autre côté")
        morceaux.append(morceau)
        restant -= len(morceau)
    return b"".join(morceaux)


def recevoir_message(sock: socket.socket) -> dict:
    entete = _recevoir_exactement(sock, TAILLE_ENTETE)
    taille = lire_taille(entete)
    corps = _recevoir_exactement(sock, taille)
    return decoder_corps(corps)
