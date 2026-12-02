import time

import pytest

tk = pytest.importorskip("tkinter")

import interface


@pytest.fixture
def app(tmp_path):
    try:
        racine = tk.Tk()
    except tk.TclError:
        pytest.skip("aucun affichage disponible pour tkinter")
    racine.withdraw()                    # la fenêtre de test ne s'affiche pas
    application = interface.Application(racine, port=0, dossier_resultats=tmp_path)
    yield application
    if not application.ferme:
        application.fermer()


def attendre(app, condition, delai=60.0):
    """Fait vivre la fenêtre (comme mainloop) jusqu'à ce que la condition soit vraie."""
    fin = time.monotonic() + delai
    while time.monotonic() < fin:
        app.racine.update()
        if condition():
            return
        time.sleep(0.02)
    pytest.fail("condition non atteinte à temps")


def texte_du_journal(app):
    return app.zone_journal.get("1.0", "end")


def test_mesurer_modes_sans_fenetre():
    lignes = interface.mesurer_modes("trame", 400, nb_processus=2)
    assert [mode for mode, _, _ in lignes] == [
        "Séquentiel (1 processus)", "Threads x2", "Processus x2"]
    assert all(secondes > 0 for _, secondes, _ in lignes)
    assert lignes[0][2] == 1.0


def test_demonstration_complete(app):
    app.demarrer_serveur()
    assert app.serveur is not None and app.port > 0
    app.ajouter_noeud(1)
    app.lancer_jobs([("trame", 2000), ("config", 2000)])      # 2 jobs EN MÊME TEMPS
    attendre(app, lambda: len(app.rapports) == 2 and app.jobs_suivis == 0)

    assert set(app.tableau_jobs.get_children()) == {"1", "2"}
    assert app.tableau_jobs.item("1", "values")[2] == "terminé"
    assert app.tableau_noeuds.get_children() == ("noeud-1",)
    assert app.tableau_noeuds.item("noeud-1", "values")[3] == "2"        # 2 lots traités
    assert app.barre["value"] == 100
    assert "Nœuds actifs vus par le serveur : noeud-1" in app.label_noeuds_serveur["text"]
    assert "Job 1 TERMINÉ" in texte_du_journal(app)
    assert (app.dossier_resultats / "rapport_job_1.json").exists()

    # un job est sélectionné automatiquement : ses bugs sont affichés et rejouables
    assert app.tableau_bugs.get_children()
    app.tableau_bugs.selection_set(app.tableau_bugs.get_children()[0])
    app.rejouer_bug_selectionne()
    assert "REPRODUIT" in texte_du_journal(app)


def test_l_affichage_de_la_concurrence(app):
    app.demarrer_serveur()
    app.ajouter_noeud(2)
    # l'affichage se rafraîchit toutes les 200 ms : on attend qu'il reflète le nœud démarré
    attendre(app, lambda: "Processus : 2 processus de calcul" in app.label_concurrence["text"])
    texte = app.label_concurrence["text"]
    assert "Sockets" in texte and "Threads" in texte and "Asyncio" in texte


def test_job_sans_serveur_est_signale_sans_planter(app):
    app.lancer_jobs([("trame", 100)])        # personne n'écoute : le job doit échouer proprement
    attendre(app, lambda: app.jobs_suivis == 0)
    assert "Job abandonné" in texte_du_journal(app)


def test_retirer_un_noeud(app):
    app.demarrer_serveur()
    noeud = app.ajouter_noeud(1)
    attendre(app, lambda: noeud.pret.is_set())
    app.retirer_noeud()
    assert app.noeuds == []
    attendre(app, lambda: noeud.etat == "arrete")


def test_redemarrer_le_serveur_vide_les_tableaux(app):
    app.demarrer_serveur()
    app.ajouter_noeud(1)
    app.lancer_jobs([("trame", 200)])
    attendre(app, lambda: len(app.rapports) == 1)
    app.arreter_serveur()
    assert app.serveur is None
    app.demarrer_serveur()
    assert app.tableau_jobs.get_children() == ()
    assert app.rapports == {}


def test_comparaison_depuis_la_fenetre(app):
    app.var_nb_comparaison.set("300")
    app.var_processus.set("2")
    app.comparer()
    attendre(app, lambda: not app.mesure_en_cours)
    assert len(app.tableau_comparaison.get_children()) == 3
    assert "Comparaison :" in texte_du_journal(app)
