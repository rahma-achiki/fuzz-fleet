import socket
import struct
import threading
import time

import pytest

import commun as protocole
from commun import TAILLE_MAX_MESSAGE


@pytest.fixture
def paire():
    """Fournit deux sockets connectés et les ferme à la fin du test."""
    a, b = socket.socketpair()
    a.settimeout(3)
    b.settimeout(3)
    yield a, b
    a.close()
    b.close()


def test_aller_retour(paire):
    a, b = paire
    message = {"type": protocole.SOUMETTRE_JOB, "cible": "config", "nb_cas": 100}
    protocole.envoyer_message(a, message)
    assert protocole.recevoir_message(b) == message


def test_caracteres_accentues(paire):
    a, b = paire
    message = {"type": protocole.ERREUR, "texte": "éàü ✓"}
    protocole.envoyer_message(a, message)
    assert protocole.recevoir_message(b) == message


def test_plusieurs_messages_a_la_suite(paire):
    a, b = paire
    for numero in range(5):
        protocole.envoyer_message(a, {"type": protocole.BATTEMENT, "n": numero})
    for numero in range(5):
        assert protocole.recevoir_message(b)["n"] == numero


def test_message_envoye_octet_par_octet(paire):
    """TCP peut découper un message n'importe comment : on simule le pire cas."""
    a, b = paire
    message = {"type": protocole.OK, "valeur": 123}
    octets = protocole.encoder_message(message)

    def envoyer_lentement():
        for i in range(len(octets)):
            a.sendall(octets[i:i + 1])
            time.sleep(0.001)

    fil = threading.Thread(target=envoyer_lentement)
    fil.start()
    assert protocole.recevoir_message(b) == message
    fil.join()


def test_connexion_fermee_proprement(paire):
    a, b = paire
    a.close()
    with pytest.raises(protocole.ConnexionFermee):
        protocole.recevoir_message(b)


def test_message_tronque(paire):
    """L'émetteur annonce 100 octets, en envoie 5, puis ferme."""
    a, b = paire
    a.sendall(struct.pack(">I", 100) + b"abcde")
    a.close()
    with pytest.raises(protocole.ConnexionFermee):
        protocole.recevoir_message(b)


def test_json_invalide(paire):
    a, b = paire
    corps = b"ceci n'est pas du json"
    a.sendall(struct.pack(">I", len(corps)) + corps)
    with pytest.raises(protocole.ErreurProtocole):
        protocole.recevoir_message(b)


def test_message_sans_champ_type(paire):
    a, b = paire
    corps = b'{"valeur": 1}'
    a.sendall(struct.pack(">I", len(corps)) + corps)
    with pytest.raises(protocole.ErreurProtocole):
        protocole.recevoir_message(b)


def test_taille_annoncee_trop_grande(paire):
    a, b = paire
    a.sendall(struct.pack(">I", TAILLE_MAX_MESSAGE + 1))
    with pytest.raises(protocole.ErreurProtocole):
        protocole.recevoir_message(b)


def test_encoder_refuse_message_trop_gros():
    gros = {"type": protocole.OK, "texte": "x" * (TAILLE_MAX_MESSAGE + 10)}
    with pytest.raises(protocole.ErreurProtocole):
        protocole.encoder_message(gros)


def test_delai_depasse(paire):
    """Personne n'envoie rien : recv doit lever TimeoutError au bout du délai."""
    a, b = paire
    b.settimeout(0.2)
    with pytest.raises(TimeoutError):
        protocole.recevoir_message(b)
