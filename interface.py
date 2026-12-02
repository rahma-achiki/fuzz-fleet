import asyncio
import logging
import queue
import sys
import threading
import time

try:
    import tkinter as tk
    from tkinter import messagebox, ttk
except ImportError:
    sys.exit("tkinter n'est pas disponible avec ce Python.\n"
             "Utilise les terminaux : python serveur.py, python noeud.py, python client.py run ...")

import client
from cibles import CIBLES
from commun import DOSSIER_RESULTATS, HOTE, NB_CAS_MAX_JOB, NB_PROCESSUS, PORT
from fuzzeur import mesurer_modes, rejouer_bug
from noeud import Noeud
from serveur import Serveur

RAFRAICHISSEMENT_MS = 200
LIGNES_JOURNAL_MAX = 400
NB_PROCESSUS_MAX = 32
LIBELLES_ETAT_NOEUD = {"arrete": "arrêté", "demarrage": "démarrage...", "attente": "en attente",
                       "calcul": "calcul...", "reconnexion": "reconnexion..."}
LIBELLES_ETAT_JOB = {"en_cours": "en cours", "termine": "terminé"}


def milliers(nombre: int) -> str:
    return f"{nombre:,}".replace(",", " ")


class BoucleAsyncio:
    """Un thread qui fait tourner une boucle asyncio. La fenêtre y envoie ses coroutines."""

    def __init__(self):
        self.boucle = asyncio.new_event_loop()
        self.fil = threading.Thread(target=self._tourner, name="asyncio", daemon=True)
        self.fil.start()

    def _tourner(self):
        asyncio.set_event_loop(self.boucle)
        self.boucle.run_forever()

    def lancer(self, coroutine):
        """Planifie une coroutine dans le thread asyncio. Retourne un concurrent.futures.Future."""
        return asyncio.run_coroutine_threadsafe(coroutine, self.boucle)

    def arreter(self):
        """Annule les tâches en cours (leurs sockets se ferment), puis arrête la boucle."""
        async def tout_annuler():
            taches = [t for t in asyncio.all_tasks() if t is not asyncio.current_task()]
            for tache in taches:
                tache.cancel()
            await asyncio.gather(*taches, return_exceptions=True)

        try:
            asyncio.run_coroutine_threadsafe(tout_annuler(), self.boucle).result(timeout=5)
        except Exception:          # délai dépassé... on arrête quand même
            pass
        self.boucle.call_soon_threadsafe(self.boucle.stop)
        self.fil.join(timeout=5)
        if not self.boucle.is_running():
            self.boucle.close()


class GestionnaireJournal(logging.Handler):
    """Envoie les messages du serveur et des nœuds (module logging) vers la fenêtre."""

    def __init__(self, file: queue.Queue):
        super().__init__(level=logging.INFO)
        self.file = file

    def emit(self, record):
        self.file.put(("journal", f"[{record.threadName}] {record.getMessage()}"))


def creer_tableau(parent, colonnes, hauteur):
    """Tableau (ttk.Treeview). colonnes = [(identifiant, titre, largeur), ...]"""
    tableau = ttk.Treeview(parent, columns=[c[0] for c in colonnes], show="headings",
                           height=hauteur, selectmode="browse")
    for identifiant, titre, largeur in colonnes:
        tableau.heading(identifiant, text=titre)
        tableau.column(identifiant, width=largeur, anchor="w")
    return tableau


class Application:
    """La fenêtre. Les méthodes sans 'depuis_fenetre' sont utilisables sans clic (tests)."""

    def __init__(self, racine: tk.Tk, port: int = PORT, dossier_resultats=DOSSIER_RESULTATS):
        self.racine = racine
        self.port = port
        self.dossier_resultats = dossier_resultats
        self.serveur = None
        self.noeuds = []
        self.compteur_noeuds = 0
        self.file = queue.Queue()
        self.boucle_asyncio = BoucleAsyncio()
        self.jobs_suivis = 0
        self.statuts = {}
        self.rapports = {}
        self.bugs_affiches = {}
        self.mesure_en_cours = False
        self.ferme = False

        self.var_processus = tk.StringVar(value=str(NB_PROCESSUS))
        self.var_cible = tk.StringVar(value="motifs")
        self.var_nb_cas = tk.StringVar(value="30000")
        self.var_nb_comparaison = tk.StringVar(value="4000")

        self.gestionnaire_journal = GestionnaireJournal(self.file)
        logger = logging.getLogger("fuzzfleet")
        logger.addHandler(self.gestionnaire_journal)
        logger.setLevel(logging.INFO)

        self._construire_fenetre()
        racine.protocol("WM_DELETE_WINDOW", self.fermer)
        self._rafraichir()

    # Construction de la fenêtre
    def _construire_fenetre(self):
        racine = self.racine
        racine.title("FuzzFleet - détecteur de bugs distribué et parallèle")
        racine.minsize(980, 560)
        racine.columnconfigure(0, weight=1)
        racine.columnconfigure(1, weight=1)
        gauche = ttk.Frame(racine, padding=6)
        gauche.grid(row=0, column=0, sticky="nsew")
        droite = ttk.Frame(racine, padding=6)
        droite.grid(row=0, column=1, sticky="nsew")

        # 1. Serveur
        cadre = ttk.LabelFrame(gauche, text="1. Serveur  (sockets, un thread par connexion)",
                               padding=6)
        cadre.pack(fill="x", pady=3)
        self.bouton_serveur = ttk.Button(cadre, text="Démarrer le serveur",
                                         command=self.basculer_serveur)
        self.bouton_serveur.pack(side="left")
        self.etat_serveur = ttk.Label(cadre, text="arrêté")
        self.etat_serveur.pack(side="left", padx=10)

        # 2. Nœuds
        cadre = ttk.LabelFrame(gauche, text="2. Nœuds de calcul  (pool de processus)", padding=6)
        cadre.pack(fill="x", pady=3)
        ligne = ttk.Frame(cadre)
        ligne.pack(fill="x")
        ttk.Label(ligne, text="Processus par nœud :").pack(side="left")
        ttk.Spinbox(ligne, from_=1, to=NB_PROCESSUS_MAX, width=4,
                    textvariable=self.var_processus).pack(side="left", padx=4)
        ttk.Button(ligne, text="Ajouter un nœud",
                   command=self.ajouter_noeud_depuis_fenetre).pack(side="left", padx=4)
        ttk.Button(ligne, text="Retirer le dernier", command=self.retirer_noeud).pack(side="left")
        self.tableau_noeuds = creer_tableau(cadre, [
            ("nom", "Nœud", 90), ("etat", "État", 110), ("processus", "Processus", 70),
            ("lots", "Lots", 50), ("cas", "Cas exécutés", 90)], 3)
        self.tableau_noeuds.pack(fill="x", pady=(4, 0))

        # 3. Jobs
        cadre = ttk.LabelFrame(gauche, text="3. Jobs  (client asyncio : plusieurs en même temps)",
                               padding=6)
        cadre.pack(fill="x", pady=3)
        ligne = ttk.Frame(cadre)
        ligne.pack(fill="x")
        ttk.Label(ligne, text="Cible :").pack(side="left")
        ttk.Combobox(ligne, textvariable=self.var_cible, values=list(CIBLES), state="readonly",
                     width=9).pack(side="left", padx=4)
        ttk.Label(ligne, text="Cas :").pack(side="left")
        ttk.Entry(ligne, textvariable=self.var_nb_cas, width=9).pack(side="left", padx=4)
        ttk.Button(ligne, text="Lancer le job",
                   command=self.lancer_job_depuis_fenetre).pack(side="left", padx=4)
        ttk.Button(ligne, text="3 jobs en même temps",
                   command=self.lancer_trois_jobs_depuis_fenetre).pack(side="left")
        self.barre = ttk.Progressbar(cadre, maximum=100)
        self.barre.pack(fill="x", pady=4)
        self.tableau_jobs = creer_tableau(cadre, [
            ("job", "Job", 40), ("cible", "Cible", 70), ("etat", "État", 70),
            ("avancement", "Avancement", 80), ("cas", "Cas", 130), ("bugs", "Bugs", 45)], 4)
        self.tableau_jobs.pack(fill="x")
        self.tableau_jobs.bind("<<TreeviewSelect>>", self._selection_job)
        self.label_noeuds_serveur = ttk.Label(
            cadre, text="Nœuds actifs vus par le serveur : aucun")
        self.label_noeuds_serveur.pack(anchor="w", pady=(4, 0))

        # 4. Bugs trouvés
        cadre = ttk.LabelFrame(droite, text="4. Bugs trouvés  (job sélectionné, sans doublons)",
                               padding=6)
        cadre.pack(fill="x", pady=3)
        self.tableau_bugs = creer_tableau(cadre, [
            ("signature", "Signature du bug", 190), ("genre", "Genre", 60),
            ("occurrences", "Fois", 50), ("message", "Message", 170)], 5)
        self.tableau_bugs.pack(fill="x")
        ttk.Button(cadre, text="Rejouer le bug sélectionné",
                   command=self.rejouer_bug_selectionne).pack(anchor="w", pady=(4, 0))

        # 5. Concurrence en direct
        cadre = ttk.LabelFrame(droite, text="5. Concurrence en direct", padding=6)
        cadre.pack(fill="x", pady=3)
        self.label_concurrence = ttk.Label(cadre, text="", font="TkFixedFont", justify="left")
        self.label_concurrence.pack(anchor="w")

        # 6. Séquentiel contre parallèle
        cadre = ttk.LabelFrame(droite, text="6. Séquentiel contre threads contre processus",
                               padding=6)
        cadre.pack(fill="x", pady=3)
        ligne = ttk.Frame(cadre)
        ligne.pack(fill="x")
        ttk.Label(ligne, text="Cible 'motifs', cas :").pack(side="left")
        ttk.Entry(ligne, textvariable=self.var_nb_comparaison, width=8).pack(side="left", padx=4)
        ttk.Label(ligne, text="(processus : voir étape 2)").pack(side="left", padx=4)
        self.bouton_comparer = ttk.Button(ligne, text="Comparer", command=self.comparer)
        self.bouton_comparer.pack(side="left", padx=4)
        self.tableau_comparaison = creer_tableau(cadre, [
            ("mode", "Mode", 190), ("temps", "Temps", 80), ("gain", "Gain", 70)], 3)
        self.tableau_comparaison.pack(fill="x", pady=(4, 0))

        # Journal
        cadre = ttk.LabelFrame(racine, text="Journal (serveur, nœuds, client)", padding=6)
        cadre.grid(row=1, column=0, columnspan=2, sticky="nsew", padx=6, pady=(0, 6))
        racine.rowconfigure(1, weight=1)
        self.zone_journal = tk.Text(cadre, height=8, state="disabled", wrap="none")
        defilement = ttk.Scrollbar(cadre, command=self.zone_journal.yview)
        self.zone_journal.config(yscrollcommand=defilement.set)
        defilement.pack(side="right", fill="y")
        self.zone_journal.pack(fill="both", expand=True)

    # 1. Serveur
    def basculer_serveur(self):
        if self.serveur is None:
            self.demarrer_serveur()
        else:
            self.arreter_serveur()

    def demarrer_serveur(self) -> bool:
        serveur = Serveur(hote=HOTE, port=self.port, dossier_resultats=self.dossier_resultats)
        try:
            serveur.demarrer()
        except OSError as erreur:
            messagebox.showerror(
                "Serveur", f"Impossible de démarrer le serveur sur le port {self.port} :\n"
                           f"{erreur}\n\nUn autre serveur tourne peut-être déjà (terminal ?).")
            return False
        self.serveur = serveur
        self.port = serveur.port
        self._effacer_jobs()
        self.bouton_serveur.config(text="Arrêter le serveur")
        self.etat_serveur.config(text=f"en écoute sur {HOTE}:{self.port}")
        return True

    def arreter_serveur(self):
        self.serveur.arreter()
        self.serveur = None
        self.bouton_serveur.config(text="Démarrer le serveur")
        self.etat_serveur.config(text="arrêté")

    # 2. Nœuds
    def ajouter_noeud_depuis_fenetre(self):
        if self.serveur is None:
            messagebox.showinfo("Nœud", "Démarre d'abord le serveur (étape 1).")
            return
        nb_processus = self._lire_entier(self.var_processus, "Le nombre de processus",
                                         NB_PROCESSUS_MAX)
        if nb_processus is not None:
            self.ajouter_noeud(nb_processus)

    def ajouter_noeud(self, nb_processus: int) -> Noeud:
        self.compteur_noeuds += 1
        noeud = Noeud(f"noeud-{self.compteur_noeuds}", port=self.port, nb_processus=nb_processus)
        noeud.demarrer()
        self.noeuds.append(noeud)
        return noeud

    def retirer_noeud(self):
        if not self.noeuds:
            return
        noeud = self.noeuds.pop()
        if self.tableau_noeuds.exists(noeud.nom):
            self.tableau_noeuds.delete(noeud.nom)
        noeud.arret.set()
        # arrêt en arrière-plan : le nœud finit son lot en cours, la fenêtre ne gèle pas
        threading.Thread(target=noeud.arreter, daemon=True).start()
        self._journaliser(f"Nœud {noeud.nom} retiré (il termine son lot en cours)")

    # 3. Jobs
    def lancer_job_depuis_fenetre(self):
        nb_cas = self._lire_entier(self.var_nb_cas, "Le nombre de cas", NB_CAS_MAX_JOB)
        if nb_cas is not None and self._serveur_pret():
            self.lancer_jobs([(self.var_cible.get(), nb_cas)])

    def lancer_trois_jobs_depuis_fenetre(self):
        nb_cas = self._lire_entier(self.var_nb_cas, "Le nombre de cas", NB_CAS_MAX_JOB)
        if nb_cas is not None and self._serveur_pret():
            self.lancer_jobs([("config", nb_cas), ("trame", nb_cas), ("motifs", nb_cas)])

    def _serveur_pret(self) -> bool:
        if self.serveur is None:
            messagebox.showinfo("Job", "Démarre d'abord le serveur (étape 1).")
            return False
        if not self.noeuds:
            self._journaliser("Aucun nœud local : le job attend qu'un nœud se connecte (étape 2).")
        return True

    def lancer_jobs(self, jobs):
        """jobs = [(cible, nb_cas), ...]. Chaque job est suivi par SA coroutine ; toutes
        tournent dans le MÊME thread asyncio."""
        for cible, nb_cas in jobs:
            self.jobs_suivis += 1
            futur = self.boucle_asyncio.lancer(client.executer_job(
                cible, nb_cas, rappel=self._deposer_evenement, hote=HOTE, port=self.port))
            futur.add_done_callback(self._deposer_fin)

    def _deposer_evenement(self, evenement: dict):
        self.file.put(("evenement", evenement))

    def _deposer_fin(self, futur):
        erreur = None
        if futur.cancelled():
            erreur = "annulé"
        elif futur.exception() is not None:
            erreur = f"{type(futur.exception()).__name__} : {futur.exception()}"
        self.file.put(("fin_job", erreur))

    # 4. Bugs
    def _selection_job(self, _evenement=None):
        selection = self.tableau_jobs.selection()
        if selection:
            self._afficher_bugs(int(selection[0]))

    def _afficher_bugs(self, job_id: int):
        self.tableau_bugs.delete(*self.tableau_bugs.get_children())
        self.bugs_affiches = {}
        rapport = self.rapports.get(job_id)
        if rapport is None:
            return                                  # job pas encore terminé
        triés = sorted(rapport["bugs"].items(), key=lambda element: -element[1]["occurrences"])
        for numero, (signature, bug) in enumerate(triés):
            ligne = str(numero)
            self.tableau_bugs.insert("", "end", iid=ligne, values=(
                signature, bug["genre"], bug["occurrences"], bug["message"]))
            self.bugs_affiches[ligne] = (rapport["cible"], signature, bug["exemple_hex"])

    def rejouer_bug_selectionne(self):
        selection = self.tableau_bugs.selection()
        if not selection:
            messagebox.showinfo("Rejouer", "Sélectionne d'abord un bug dans le tableau.")
            return
        cible, signature, exemple_hex = self.bugs_affiches[selection[0]]
        entree = bytes.fromhex(exemple_hex)
        probleme = rejouer_bug(cible, exemple_hex)
        if probleme is not None and probleme["signature"] == signature:
            self._journaliser(f"Rejeu de {signature} : bug REPRODUIT avec l'entrée "
                              f"{entree[:30]!r} ({probleme['message'][:60]})")
        else:
            self._journaliser(f"Rejeu de {signature} : non reproduit cette fois "
                              "(un bug « lent » dépend de la vitesse de la machine)")

    # 6. Comparaison
    def comparer(self):
        if self.mesure_en_cours:
            return
        if self.jobs_suivis > 0 or any(n.etat == "calcul" for n in self.noeuds):
            messagebox.showinfo("Comparaison", "Attends la fin des jobs en cours : la mesure "
                                               "doit avoir tous les cœurs pour elle.")
            return
        nb_cas = self._lire_entier(self.var_nb_comparaison, "Le nombre de cas", NB_CAS_MAX_JOB)
        nb_processus = self._lire_entier(self.var_processus, "Le nombre de processus",
                                         NB_PROCESSUS_MAX)
        if nb_cas is None or nb_processus is None:
            return
        self.mesure_en_cours = True
        self.bouton_comparer.config(state="disabled")
        self._journaliser(f"Comparaison lancée : {milliers(nb_cas)} cas sur 'motifs', "
                          f"{nb_processus} processus/threads...")
        threading.Thread(target=self._mesurer, args=(nb_cas, nb_processus),
                         name="comparaison", daemon=True).start()

    def _mesurer(self, nb_cas: int, nb_processus: int):
        try:
            self.file.put(("comparaison", mesurer_modes("motifs", nb_cas, nb_processus)))
        except Exception as erreur:
            self.file.put(("comparaison", erreur))

    # Mise à jour de l'affichage (thread principal uniquement)
    def _rafraichir(self):
        if self.ferme:
            return
        try:
            while True:
                try:
                    genre, contenu = self.file.get_nowait()
                except queue.Empty:
                    break
                try:
                    self._traiter(genre, contenu)
                except Exception as erreur:         # un bug d'affichage ne doit pas figer la fenêtre
                    self._journaliser(f"ERREUR d'affichage : {type(erreur).__name__} : {erreur}")
            self._maj_noeuds()
            self._maj_concurrence()
        finally:
            self.minuteur = self.racine.after(RAFRAICHISSEMENT_MS, self._rafraichir)

    def _traiter(self, genre: str, contenu):
        if genre == "journal":
            self._journaliser(contenu)
        elif genre == "evenement":
            self._traiter_evenement(contenu)
        elif genre == "fin_job":
            self.jobs_suivis -= 1
            if contenu:
                self._journaliser(f"Job abandonné : {contenu}")
        elif genre == "comparaison":
            self._afficher_comparaison(contenu)

    def _traiter_evenement(self, evenement: dict):
        genre = evenement["evenement"]
        if genre == "cree":
            job_id = evenement["job_id"]
            self.tableau_jobs.insert("", "end", iid=str(job_id), values=(
                job_id, evenement["cible"], "en cours", "0 %",
                f"0 / {milliers(evenement['nb_cas'])}", 0))
            self._journaliser(f"Job {job_id} créé : {milliers(evenement['nb_cas'])} cas sur "
                              f"'{evenement['cible']}' ({evenement['nb_lots']} lot(s))")
        elif genre == "progression":
            job = evenement["job"]
            self.statuts[job["job_id"]] = job
            self.label_noeuds_serveur.config(
                text="Nœuds actifs vus par le serveur : "
                     + (", ".join(evenement["noeuds_actifs"]) or "aucun"))
            self._afficher_job(job)
            self._maj_barre()
        elif genre == "termine":
            rapport = evenement["rapport"]
            job_id = rapport["job_id"]
            self.rapports[job_id] = rapport
            self._journaliser(
                f"Job {job_id} TERMINÉ : {milliers(rapport['cas_executes'])} cas en "
                f"{rapport['duree_reelle']} s ({milliers(rapport['cas_par_seconde'] or 0)} cas/s, "
                f"parallélisme x{rapport['parallelisme_effectif']}), "
                f"{rapport['nb_bugs']} bug(s) distinct(s), nœuds : {', '.join(rapport['noeuds'])}")
            if not self.tableau_jobs.selection():
                self.tableau_jobs.selection_set(str(job_id))
            if self.tableau_jobs.selection() == (str(job_id),):
                self._afficher_bugs(job_id)

    def _afficher_job(self, job: dict):
        ligne = str(job["job_id"])
        if not self.tableau_jobs.exists(ligne):
            return
        pourcentage = 100 * job["lots_termines"] // job["nb_lots"]
        self.tableau_jobs.item(ligne, values=(
            job["job_id"], job["cible"], LIBELLES_ETAT_JOB.get(job["etat"], job["etat"]),
            f"{pourcentage} %", f"{milliers(job['cas_executes'])} / {milliers(job['nb_cas'])}",
            job["nb_bugs"]))

    def _maj_barre(self):
        total = sum(job["nb_lots"] for job in self.statuts.values())
        fait = sum(job["lots_termines"] for job in self.statuts.values())
        self.barre["value"] = 100 * fait / total if total else 0

    def _maj_noeuds(self):
        for noeud in self.noeuds:
            stats = noeud.statistiques()
            valeurs = (stats["nom"], LIBELLES_ETAT_NOEUD.get(stats["etat"], stats["etat"]),
                       stats["nb_processus"], stats["lots_traites"], milliers(stats["cas_executes"]))
            if self.tableau_noeuds.exists(stats["nom"]):
                self.tableau_noeuds.item(stats["nom"], values=valeurs)
            else:
                self.tableau_noeuds.insert("", "end", iid=stats["nom"], values=valeurs)

    def _maj_concurrence(self):
        connexions = 0
        if self.serveur is not None:
            with self.serveur.verrou_connexions:
                connexions = len(self.serveur.connexions)
        actifs = [n for n in self.noeuds if n.etat in ("attente", "calcul")]
        en_calcul = sum(1 for n in self.noeuds if n.etat == "calcul")
        self.label_concurrence.config(text=(
            f"Sockets   : {connexions} connexion(s) ouverte(s) sur le serveur\n"
            f"Threads   : {threading.active_count()} threads dans l'application\n"
            f"            (serveur : 1 par connexion ; nœud : 2 ; asyncio : 1)\n"
            f"Processus : {sum(n.nb_processus for n in actifs)} processus de calcul "
            f"({en_calcul} nœud(s) en calcul)\n"
            f"Asyncio   : {self.jobs_suivis} job(s) suivi(s) en même temps, dans 1 seul thread"))

    def _afficher_comparaison(self, resultat):
        self.mesure_en_cours = False
        self.bouton_comparer.config(state="normal")
        if isinstance(resultat, Exception):
            self._journaliser(f"ERREUR pendant la comparaison : {resultat}")
            return
        self.tableau_comparaison.delete(*self.tableau_comparaison.get_children())
        for mode, secondes, gain in resultat:
            self.tableau_comparaison.insert("", "end", values=(
                mode, f"{secondes:.2f} s", f"x{gain:.2f}"))
        mode, secondes, gain = resultat[-1]
        self._journaliser(f"Comparaison : {resultat[0][1]:.2f} s en séquentiel, "
                          f"{secondes:.2f} s avec {mode}, gain x{gain:.2f}")

    def _effacer_jobs(self):
        """Nouveau serveur : les numéros de jobs repartent de 1, on repart d'un tableau vide."""
        self.tableau_jobs.delete(*self.tableau_jobs.get_children())
        self.tableau_bugs.delete(*self.tableau_bugs.get_children())
        self.statuts.clear()
        self.rapports.clear()
        self.bugs_affiches = {}
        self.barre["value"] = 0

    def _journaliser(self, texte: str):
        zone = self.zone_journal
        zone.config(state="normal")
        zone.insert("end", f"{time.strftime('%H:%M:%S')}  {texte}\n")
        if int(zone.index("end-1c").split(".")[0]) > LIGNES_JOURNAL_MAX:
            zone.delete("1.0", "51.0")              # on garde les lignes les plus récentes
        zone.see("end")
        zone.config(state="disabled")

    def _lire_entier(self, variable, nom: str, maximum: int):
        """Lit un entier saisi par l'utilisateur ; affiche un avertissement s'il est invalide."""
        try:
            valeur = int(variable.get())
        except ValueError:
            valeur = 0
        if not 1 <= valeur <= maximum:
            messagebox.showwarning("Valeur invalide",
                                   f"{nom} doit être un entier entre 1 et {milliers(maximum)}.")
            return None
        return valeur

    # ------------------------------------------------------------------
    # Fermeture
    # ------------------------------------------------------------------
    def fermer(self):
        """Arrête proprement : jobs (asyncio), nœuds, serveur. Rien ne reste en arrière-plan."""
        self.ferme = True
        self.racine.title("FuzzFleet - fermeture en cours...")
        self.racine.update_idletasks()
        self.boucle_asyncio.arreter()
        for noeud in self.noeuds:
            noeud.arret.set()
        for noeud in self.noeuds:
            noeud.arreter(delai=10)
        if self.serveur is not None:
            self.serveur.arreter()
        logging.getLogger("fuzzfleet").removeHandler(self.gestionnaire_journal)
        self.racine.destroy()


def main() -> None:
    racine = tk.Tk()
    Application(racine)
    racine.mainloop()

if __name__ == "__main__":
    main()
