import time

import pytest

import serveur as stockage


def bug(hexa="6162", occurrences=3):
    return {"genre": "plantage", "type": "ValueError", "message": "x",
            "exemple_hex": hexa, "occurrences": occurrences}


def rapport_exemple(job_id=7, bugs=None):
    return {"job_id": job_id, "cible": "config", "cas_executes": 100, "nb_bugs": 1,
            "bugs": bugs if bugs is not None else {"ValueError@cibles.py:24": bug()}}


def test_rapport_json_relisible(tmp_path):
    rapport = rapport_exemple()
    chemin = stockage.sauvegarder_rapport(rapport, tmp_path)
    assert chemin.name == "rapport_job_7.json"
    assert stockage.charger_rapport(chemin) == rapport


def test_aucun_fichier_temporaire_ne_reste(tmp_path):
    stockage.sauvegarder_rapport(rapport_exemple(), tmp_path)
    assert list(tmp_path.glob("*.tmp")) == []


def test_fichier_de_crash_contient_les_octets_exacts(tmp_path):
    rapport = rapport_exemple(bugs={"A@x.py:1": bug(hexa="00ff7e")})
    stockage.sauvegarder_rapport(rapport, tmp_path)
    fichiers = list((tmp_path / "crashs" / "job_7").glob("*.bin"))
    assert len(fichiers) == 1
    assert fichiers[0].read_bytes() == bytes([0x00, 0xFF, 0x7E])


def test_un_rapport_sans_bug_est_accepte(tmp_path):
    chemin = stockage.sauvegarder_rapport(rapport_exemple(bugs={}), tmp_path)
    assert chemin.exists()


def test_signature_dangereuse_ne_sort_pas_du_dossier(tmp_path):
    bugs = {"../../evil": bug(), "C:\\Windows\\x": bug(), "CON": bug()}
    stockage.sauvegarder_rapport(rapport_exemple(bugs=bugs), tmp_path)
    dossier = (tmp_path / "crashs" / "job_7").resolve()
    fichiers = list(dossier.iterdir())
    assert len(fichiers) == 3
    assert all(f.resolve().parent == dossier for f in fichiers)
    assert not (tmp_path.parent / "evil").exists()


def test_nom_fichier_sur():
    nom = stockage.nom_fichier_sur("ValueError@cibles.py:24")
    assert nom == "ValueError_cibles.py_24"
    assert "/" not in stockage.nom_fichier_sur("a/b\\c")
    assert len(stockage.nom_fichier_sur("x" * 500)) <= 80


def test_ecriture_avec_threads_plus_rapide_que_sequentielle(tmp_path, monkeypatch):
    original = stockage._ecrire_un_crash

    def ecriture_lente(tache):
        time.sleep(0.1)
        original(tache)

    monkeypatch.setattr(stockage, "_ecrire_un_crash", ecriture_lente)
    bugs = {f"Bug@f.py:{i}": bug() for i in range(8)}

    debut = time.perf_counter()
    stockage.sauvegarder_crashs(rapport_exemple(job_id=1, bugs=bugs), tmp_path, nb_threads=1)
    duree_1_thread = time.perf_counter() - debut

    debut = time.perf_counter()
    stockage.sauvegarder_crashs(rapport_exemple(job_id=2, bugs=bugs), tmp_path, nb_threads=4)
    duree_4_threads = time.perf_counter() - debut

    print(f"\n1 thread : {duree_1_thread:.2f} s, 4 threads : {duree_4_threads:.2f} s")
    assert len(list((tmp_path / "crashs" / "job_2").glob("*.bin"))) == 8
    assert duree_4_threads < duree_1_thread * 0.5


def test_erreur_d_ecriture_remonte(tmp_path, monkeypatch):
    def echec(tache):
        raise OSError("disque plein")

    monkeypatch.setattr(stockage, "_ecrire_un_crash", echec)
    with pytest.raises(OSError):
        stockage.sauvegarder_crashs(rapport_exemple(), tmp_path)
