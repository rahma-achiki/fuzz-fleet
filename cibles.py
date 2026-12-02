# Cible 1 : lecteur de fichier de configuration  (lignes "cle=valeur")
def analyser_config(donnees: bytes) -> dict:
    texte = donnees.decode("utf-8")                 # BUG : octets non UTF-8
    config = {}
    for ligne in texte.splitlines():
        if ligne.strip() == "" or ligne.startswith("#"):
            continue
        cle, valeur = ligne.split("=")              # BUG : 0 ou 2+ signes "="
        config[cle.strip()] = valeur.strip()
    config["port"] = int(config.get("port", "80"))  # BUG : port non numérique
    return config


# Cible 2 : calcul de moyenne d'une liste "1,2,3"
# Bugs : UnicodeDecodeError, ValueError (texte non numérique), ZeroDivisionError (liste vide)

def calculer_moyenne(donnees: bytes) -> float:
    texte = donnees.decode("ascii")                 # BUG : octets > 127
    nombres = [int(morceau) for morceau in texte.split(",") if morceau.strip() != ""]
    return sum(nombres) / len(nombres)              # BUG : division par zéro si vide


# Cible 3 : vérification d'une trame binaire

def verifier_trame(donnees: bytes) -> bool:
    longueur = donnees[0]                           # BUG : IndexError si vide
    if longueur == 255:
        raise RuntimeError("longueur maximale non prévue")   # BUG caché
    corps = donnees[1:1 + longueur]
    attendu = donnees[1 + longueur]                 # BUG : IndexError si tronquée
    return sum(corps) % 256 == attendu

# Cible 4 : recherche de doublons dans des données

def analyser_motifs(donnees: bytes) -> int:
    nb_repetitions = 1
    if len(donnees) > 0 and donnees[0] == ord("~"):
        nb_repetitions = 40                         # BUG de performance
    total = 0
    for _ in range(nb_repetitions):
        for i in range(len(donnees)):
            for j in range(i + 1, len(donnees)):
                if donnees[i] == donnees[j]:
                    total += 1
    return total

# Registre des cibles : nom -> fonction

CIBLES = {
    "config": analyser_config,
    "moyenne": calculer_moyenne,
    "trame": verifier_trame,
    "motifs": analyser_motifs,
}


def _trame_valide(corps: bytes) -> bytes:
    """Construit une trame correcte : longueur + corps + somme de contrôle."""
    return bytes([len(corps)]) + corps + bytes([sum(corps) % 256])


# Entrées de départ valides : le fuzzeur les MUTE pour fabriquer ses cas de test.
GRAINES = {
    "config": [
        b"port=8080\nhote=localhost\n",
        b"# commentaire\nmode=debug\nport=443\n",
    ],
    "moyenne": [
        b"1,2,3,4",
        b"10,20,30",
    ],
    "trame": [
        _trame_valide(b"abc"),
        _trame_valide(b"FuzzFleet"),
    ],
    "motifs": [
        b"ABCD" * 50,
        b"abcdefghij" * 20,
    ],
}