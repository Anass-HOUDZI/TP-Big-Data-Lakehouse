# Où trouver un premier emploi à temps plein ? — Lakehouse LinkedIn

**Koné Barakissa et Houdzi Anass · M2 IPSSI · TP Big Data Lakehouse**

**Problématique** — Dans quels États américains et secteurs d’activité trouve-t-on le plus d’offres LinkedIn à temps plein destinées aux juniors ?

**Données** — [LinkedIn Job Postings sur Kaggle](https://www.kaggle.com/datasets/arshkon/linkedin-job-postings), 123 849 offres. L’analyse cible les offres `Entry level` et `Full-time`.

**Technologies** — Docker, HDFS 3.5 (1 NameNode et 3 DataNodes, blocs de 16 Mo, réplication 2), PySpark 4.2, Delta Lake 4.4, JupyterLab et Streamlit. L’environnement fonctionne sur PC (x86_64, Windows via WSL 2, Linux) et sur Mac Apple Silicon.

```mermaid
flowchart LR
    CSV["CSV Kaggle<br/>data_raw/"] --> B["Bronze<br/>/lakehouse/bronze"]
    B --> S["Silver<br/>/lakehouse/silver"]
    S --> G["Gold<br/>/lakehouse/gold"]
    G --> D["Dashboard<br/>localhost:8501"]
```

## 1. Lancer le projet

Prévoyez au moins **8 Go de RAM pour Docker** et activez **WSL 2 sous Windows**. Toutes les commandes se lancent depuis la racine du dépôt.

**Étape 1 — Démarrer le cluster**

```bash
docker compose up -d --build
docker compose ps
```

Les conteneurs `namenode`, `datanode1` à `datanode3`, `spark-jupyter` et `streamlit` doivent être *Up*. `hdfs-init` s’arrête tout seul après avoir créé les dossiers `/lakehouse/...`, c’est normal. Vérifiez sur [l’interface HDFS](http://localhost:9870) (onglet *Datanodes*) que les **3 DataNodes** sont en service.

**Étape 2 — Exécuter les notebooks dans l’ordre J1 → J2 → J3 → J4**

Ouvrez [JupyterLab](http://localhost:8888/?token=bigdata) (token : `bigdata`), ouvrez chaque notebook du dossier `notebooks/` puis **Run → Run All Cells**. Les notebooks sont déjà enregistrés avec leurs résultats : on peut les lire sans les relancer. Chaque notebook lit ce que le précédent a écrit : l’ordre est obligatoire.

J1 télécharge le dataset automatiquement. Si le téléchargement échoue, téléchargez le ZIP depuis Kaggle et décompressez-le dans `data_raw/linkedin-job-postings/`. Ce dossier doit contenir `postings.csv` et les sous-dossiers `companies/`, `jobs/` et `mappings/`.

**Étape 3 — Ouvrir le dashboard** : [http://localhost:8501](http://localhost:8501) (recharger la page une fois J4 terminé).

### Avec `mise` et `go-task` (optionnel)

```bash
mise trust && mise install   # installe task et uv
task up                      # démarre le cluster et attend les 3 DataNodes, Jupyter et Streamlit
task test:notebooks          # exécute J1 → J4 et vérifie les tables Delta Bronze / Silver / Gold
```

### Depuis VS Code (optionnel)

- **Dev Container** : extension *Dev Containers* → **Reopen in Container**. VS Code s’ouvre dans `spark-jupyter` avec le bon kernel.
- **Kernel distant** (plus léger) : ouvrir un notebook → *Select Kernel* → *Existing Jupyter Server* → `http://localhost:8888/?token=bigdata` → kernel **Python 3.15 (PySpark 4.2 + Delta Lake 4.4)**.

## 2. Interfaces

| Service | Adresse | Ce qu’on y voit |
|---|---|---|
| Dashboard Streamlit | http://localhost:8501 | Résultats (tables Gold, cache de 60 s) |
| JupyterLab | http://localhost:8888/?token=bigdata | Notebooks J1 à J4 |
| HDFS NameNode | http://localhost:9870 | *Datanodes*, et *Utilities → Browse the file system* → `/lakehouse` |
| Spark UI | http://localhost:4040 | DAG, stages, shuffle (pendant l’exécution d’un notebook) |

## 3. Pourquoi ce dataset répond aux critères du TP

| Critère | Dans notre projet |
|---|---|
| **Volumétrie** (50–500 Mo, un fichier > 20–32 Mo) | ~530 Mo au total. `postings.csv` (≈ 493 Mo) est découpé en **31 blocs de 16 Mo** répliqués 2 fois sur HDFS. |
| **Jointures** | Par identifiant : `job_id` (offres × `job_industries`) et `industry_id` (× libellés `industries`). Géographique : chaque offre est rattachée à un **État** américain. |
| **Colonne temporelle** | `listed_time` → tendance hebdomadaire et évolution avec `LAG`. |
| **Variable quantitative** | Salaire annualisé → asymétrie (`SKEWNESS`), médiane et IQR plutôt que la moyenne. |
| **Dimensions catégorielles** | Secteur, État, niveau d’expérience, type de contrat. |

## 4. Pipeline du Lakehouse

| Notebook | Traitement | Notions du TP mises en œuvre |
|---|---|---|
| **J1 — Bronze** | Importe les CSV dans HDFS (lecture multiligne) et crée les tables Delta brutes. | Blocs de 16 Mo, `fsck`, 1 bloc = 1 partition Spark, métadonnées d’ingestion |
| **J2 — Silver** | Nettoie les offres, les rattache à un État lorsque c’est possible et les relie à leurs secteurs. | Broadcast Hash Join, `_delta_log`, Schema Enforcement, `MERGE INTO`, Time Travel (`versionAsOf`) |
| **J3 — Gold** | Produit les agrégats SQL pour la carte, le classement des secteurs, la tendance hebdomadaire et la qualité du rattachement géographique. | `SKEWNESS`, `PERCENTILE_APPROX`, `DENSE_RANK`, Pareto cumulé, `LAG`, `OPTIMIZE` |
| **J4 — Statistiques** | Exécute les tests statistiques et segmente les États avec K-Means. | Kruskal-Wallis, χ², Mann-Whitney U, Spearman, K-Means (`log1p` + `StandardScaler`) |

Tables Gold lues par le dashboard : `junior_ft_state_industry`, `junior_ft_industry_pareto`, `junior_ft_weekly_trend`, `junior_ft_state_quality`, `state_junior_segments`.

## 5. Consulter le dashboard

- **Vue d’ensemble** — Le filtre par secteur met à jour les indicateurs, la carte et le classement des États.
- **Analyses complémentaires** — Classement des secteurs, tendance hebdomadaire, qualité du rattachement géographique et segmentation.
- **Méthodologie** — Définitions, requêtes SQL, justifications statistiques et détails HDFS/Delta Lake.

### Résultats attendus

| Filtre | Offres juniors | Localisées | Sans État identifié |
|---|---:|---:|---:|
| Tous secteurs | **29 399** | 27 845 | 1 554 |
| Hospitals and Health Care | 5 385 | 5 149 | 236 |
| Retail | 2 805 | 2 747 | 58 |

La carte couvre **50 États et Washington, D.C.** Le **Texas** arrive en tête avec **2 714 offres**. Une offre peut relever de plusieurs secteurs. Dans « Tous secteurs », elle est comptée une seule fois.

### Résultats des tests statistiques (J4)

| Test | Question | Résultat |
|---|---|---|
| Kruskal-Wallis | Le salaire junior varie-t-il selon le secteur (top 5) ? | Oui, p ≈ 10⁻⁷⁹, effet modéré (ε² = 0,13) |
| χ² | La part de juniors dépend-elle de la région ? | Oui, mais effet très faible (V de Cramér = 0,04) |
| Mann-Whitney U | Le télétravail paie-t-il mieux les juniors ? | Oui : médiane 79 500 $ contre 54 080 $, p ≈ 10⁻⁴³ |
| Spearman | Les États qui recrutent le plus paient-ils mieux ? | Non : ρ = 0,20, p = 0,20 (44 États) |

Chaque graphique du dashboard a un bloc dépliable **« Requête SQL & Justification statistique »** avec la requête Spark SQL de sa table Gold.

## 6. Commandes utiles

```bash
docker exec namenode hdfs dfs -ls /lakehouse/bronze /lakehouse/silver /lakehouse/gold   # tables créées
```

| Commande `task` | Rôle |
|---|---|
| `task status` | État des conteneurs et rapport HDFS |
| `task hdfs:ls` | Taille des couches Bronze / Silver / Gold |
| `task hdfs:fsck` | Blocs de 16 Mo et DataNodes qui les hébergent |
| `task hdfs:crash-dn2` puis `task hdfs:restore-dn2` | Démo de tolérance aux pannes : arrêt de `datanode2`, détection en ~50 s sur :9870, puis relance |
| `task test:docker` | Vérifie HDFS, JupyterLab et Streamlit |
| `task down` | Arrête les conteneurs en conservant les données HDFS |

> ⚠️ `task clean` (ou `docker compose down -v`) **efface les données HDFS** : il faudra relancer J1 à J4.

## 7. Dépannage et arrêt

- **Tables Gold introuvables** — Exécutez J1 à J4 dans l’ordre, puis rechargez Streamlit.
- **Moins de 3 DataNodes** — Attendez une minute, puis `docker compose restart datanode1 datanode2 datanode3`.
- **Docker manque de mémoire** — Arrêtez temporairement les autres projets Docker avant de relancer le cluster.
- **Le dashboard ne se met pas à jour** — `docker compose restart streamlit`, puis rechargez la page.
- **Windows + Git Bash** — Préfixez les commandes `docker exec` par `MSYS_NO_PATHCONV=1`. PowerShell n’est pas concerné.
- **Arrêter le projet** — Lancez `docker compose down`. Les volumes HDFS sont conservés : au prochain démarrage, le dashboard fonctionne sans relancer les notebooks.

## 8. Organisation du dépôt

```text
.
├── docker-compose.yml   # Cluster HDFS + JupyterLab/Spark + Streamlit
├── Taskfile.yml         # Raccourcis go-task
├── mise.toml            # Outils (task, uv, Python 3.15)
├── config/              # HDFS (blocs 16 Mo, réplication 2, détection de panne ~50 s) et Spark/Delta
├── docker/              # Images Hadoop et workspace PySpark
├── .devcontainer/       # Ouverture du projet dans le conteneur depuis VS Code
├── data_raw/            # CSV Kaggle (non versionnés, téléchargés par J1)
├── notebooks/           # J1 Bronze → J2 Silver → J3 Gold → J4 Statistiques
└── app/dashboard.py     # Dashboard Streamlit (lit uniquement les tables Gold)
```
