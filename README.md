# Alignly · Observatoire Big Data Lakehouse du Marché de l'Emploi Junior aux États-Unis (LinkedIn)

**Houdzi Anass & Koné Barakissa · M2 IPSSI · Projet Big Data Lakehouse (HDFS 3.5 · PySpark 4.2 · Delta Lake 4.4 · SciPy · Streamlit)**

---

## 1. Cadrage Métier, Problématique & Jeux de Données

### Problématique Centrale
> **Comment se structure le marché de l'emploi à temps plein (`Full-time`) pour les profils juniors (`Entry level`) aux États-Unis à travers les 50 États (+ Washington, D.C.) et les 286 secteurs d'activité LinkedIn, et quels sont les déterminants réels (secteur, géographie, télétravail, taille du bassin d'emploi) de la rémunération annuelle ?**

Pour répondre à cette problématique décisionnelle, notre étude décompose l'analyse en **4 sous-questions vérifiées statistiquement** :
1. **Concentration géographique & sectorielle (Loi de Pareto)** : Quels États américains et quels secteurs concentrent l'essentiel des **29 399 offres juniors à temps plein**, et quelle est la spécialisation dominante de chaque État ?
2. **Disparités salariales inter-sectorielles (*Kruskal-Wallis*)** : Le salaire annuel médian d'un profil junior varie-t-il significativement selon le secteur d'activité ?
3. **Impact du télétravail & de la région (*Mann-Whitney U* & $\chi^2$)** : Les offres juniors éligibles au télétravail offrent-elles une prime salariale significative par rapport au présentiel, et la part de recrutement junior dépend-elle de la région de recensement US ?
4. **Volume d'embauche vs Niveau de rémunération (*Spearman* & *K-Means*)** : Les grands bassins d'emploi junior (Texas, Californie, Floride, New York) rémunèrent-ils mieux que les marchés secondaires ou de niche ?

### Architecture Relationnelle du Dataset Kaggle
Source : [**LinkedIn Job Postings (`arshkon/linkedin-job-postings`)**](https://www.kaggle.com/datasets/arshkon/linkedin-job-postings) (~530 Mo bruts, **123 849 offres distinctes**).

| Fichier CSV Source | Table Bronze Delta | Volume | Clé Primaire / Jointure | Rôle dans le Lakehouse |
|---|---|---:|---|---|
| `postings.csv` (492,9 Mo) | `/lakehouse/bronze/postings` | 123 849 lignes | `job_id`, `company_id` | Table de faits principale (offres, contrat, expérience, lieu, FIPS, vues, candidatures) |
| `companies/companies.csv` (22,1 Mo) | `/lakehouse/bronze/companies` | 24 473 lignes | `company_id` | Référentiel des entreprises (nom officiel, taille, pays, État, ville) |
| `jobs/salaries.csv` (2,2 Mo) | `/lakehouse/bronze/salaries` | 40 785 lignes | `salary_id` → `job_id` | Rémunérations détaillées (`min`, `med`, `max`, périodicité `HOURLY`/`YEARLY`/`MONTHLY`) |
| `jobs/job_skills.csv` (3,3 Mo) | `/lakehouse/bronze/job_skills` | 213 768 lignes | `(job_id, skill_abr)` | Table pont offre × compétences techniques/métiers |
| `jobs/job_industries.csv` (2,4 Mo) | `/lakehouse/bronze/job_industries` | 164 808 lignes | `(job_id, industry_id)` | Table pont offre × secteurs d'activité (jusqu'à 3 secteurs par offre) |
| `mappings/industries.csv` (12 Ko) | `/lakehouse/bronze/industries` | 422 lignes | `industry_id` | Nomenclature officielle des libellés sectoriels LinkedIn (286 secteurs actifs) |

---

## 2. Architecture Technique & Composants du Data Lakehouse

Le projet met en œuvre une **Architecture Médaillon distribuée (Bronze → Silver → Gold)** reposant sur un véritable cluster **Apache Hadoop HDFS multi-nœuds** couplé à **Apache Spark 4.2** et **Delta Lake 4.4**.

```mermaid
flowchart LR
    subgraph Source["1. Sources Kaggle"]
        RAW["11 fichiers CSV (~530 Mo)<br/>data_raw/linkedin-job-postings/"]
    end

    subgraph HDFS["2. Cluster HDFS 3.5 (1 NameNode + 3 DataNodes · Blocs 16 Mo · Répl. 2)"]
        direction LR
        subgraph Bronze["Couche BRONZE (/lakehouse/bronze)"]
            B1["raw/ (CSV bruts · 31 blocs pour postings.csv)"]
            B2["6 Tables Delta Bronze<br/>postings · companies · salaries<br/>job_skills · job_industries · industries"]
        end

        subgraph Silver["Couche SILVER (/lakehouse/silver)"]
            S1["linkedin_jobs_enriched<br/>(123 849 offres · BroadcastHashJoin<br/>ACID · MERGE INTO · Time Travel)"]
            S2["linkedin_jobs_state_industry<br/>(212 315 lignes offre × secteur<br/>Cascade État US · 100 % concordant FIPS)"]
        end

        subgraph Gold["Couche GOLD (/lakehouse/gold)"]
            G1["junior_ft_state_industry (4 054 l.)"]
            G2["junior_ft_industry_pareto (286 l.)"]
            G3["junior_ft_weekly_trend (16 l.)"]
            G4["junior_ft_state_quality (4 l.)"]
            G5["state_junior_segments (51 États · K-Means)"]
        end

        B1 --> B2 --> S1 --> S2
        S2 --> G1 & G2 & G3 & G4 & G5
    end

    subgraph App["3. Restitution & Décision"]
        ST["Dashboard Streamlit Alignly<br/>http://localhost:8501<br/>(Lecture exclusive Couche Gold)"]
    end

    RAW --> B1
    G1 & G2 & G3 & G4 & G5 --> ST
```

### Composants Logiciels & Infrastructure Docker

| Composant | Version | Conteneur / Port | Rôle & Configuration Spécifique |
|---|---|---|---|
| **Système & JVM** | Ubuntu 26.04 LTS · OpenJDK 21 | Tous les conteneurs | Images multi-architectures natives (`linux/amd64` et `linux/arm64` Apple Silicon) |
| **HDFS NameNode** | Apache Hadoop `3.5.0` | `namenode` (`:9870`, `:9000`) | Gestionnaire de métadonnées HDFS, détection de panne accélérée à **~50 secondes** |
| **HDFS DataNodes (×3)** | Apache Hadoop `3.5.0` | `datanode1`, `datanode2`, `datanode3` | Stockage distribué physique avec `dfs.blocksize = 16 Mo` et `dfs.replication = 2` |
| **Moteur de Calcul** | Apache Spark / PySpark `4.2.0` | `spark-jupyter` (`:4040`) | Calcul distribué en mémoire, *Adaptive Query Execution (AQE)*, `BroadcastHashJoin`, Spark SQL |
| **Couche Transactionnelle** | Delta Lake `4.4.1` | `spark-jupyter` & `streamlit` | Garanties ACID sur HDFS (`_delta_log`), *Schema Enforcement*, `MERGE INTO`, *Time Travel*, `OPTIMIZE` |
| **Environnement Data Science** | Python `3.15.2` · JupyterLab `4.6` | `spark-jupyter` (`:8888`) | Exécution interactive des notebooks J1 à J4, `scipy.stats` (`1.18`), `scikit-learn` (`1.9`) |
| **Application Décisionnelle** | Streamlit `1.67` · Plotly `7.1` | `streamlit` (`:8501`) | Interface UI/UX **Alignly HR Bento** connectée uniquement aux 5 tables Delta de la couche Gold |

---

## 3. Chapitres du Pipeline Analytique (Notebooks J1 → J4)

Les 4 notebooks du dossier `notebooks/` sont pré-exécutés avec leurs sorties complètes et forment une chaîne séquentielle :

### Chapitre 1 — Stockage Distribué HDFS, Résilience & Couche Bronze ([`notebooks/J1_HDFS_Ingestion_Bronze.ipynb`](notebooks/J1_HDFS_Ingestion_Bronze.ipynb))
- **Acquisition & Téléversement HDFS** : copie des 11 fichiers CSV bruts dans `/lakehouse/bronze/raw/linkedin-job-postings/`.
- **Découpage physique en blocs de 16 Mo** : inspection via l'API `getFileBlockLocations` montrant le découpage de `postings.csv` (492,90 Mo) en **31 blocs de 16 Mo** répliqués 2 fois sur `datanode1`, `datanode2` et `datanode3`.
- **Tolérance aux pannes & Data Locality** : démonstration de lecture distribuée lors de l'arrêt de `datanode2` (`task hdfs:crash-dn2`) et auto-réplication par le NameNode en ~50 s.
- **Ingestion Delta Lake Multi-Lignes & Contrôle Qualité** : lecture avec `multiLine=true` et `escape='"'` (indispensable car les descriptions d'offres contiennent des sauts de ligne, évitant de casser les 123 849 offres en 1,84 million de fragments), normalisation `snake_case`, ajout des colonnes de lignage (`_ingested_at`, `_source_dataset`, `_source_file`) et validation d'unicité des clés sur les **6 tables Bronze**.

### Chapitre 2 — Modèle d'Exécution Spark, Jointures, ACID & Couche Silver ([`notebooks/J2_Spark_Delta_Silver.ipynb`](notebooks/J2_Spark_Delta_Silver.ipynb))
- **Profilage Qualité & Nettoyage** : audit des valeurs manquantes/vides et typage fort (`listed_at`, `listed_date`, `views_num`, `applies_num`, `is_remote`, annualisation des salaires horaires/mensuels/hebdomadaires en USD).
- **Table Silver #1 (`/lakehouse/silver/linkedin_jobs_enriched`)** :
  - Pré-agrégation de `salaries` et `job_skills` par `job_id` et dédoublonnage de `companies` par `company_id` pour garantir **0 explosion N-à-M** (`123 849` lignes avant et après jointure).
  - Jointures distribuées par diffusion (**`BroadcastHashJoin`** vérifié via `.explain("simple")`) avec un taux de rapprochement de **98,6 %** sur les entreprises et compétences.
  - **Démonstration ACID Delta Lake** : inspection de `_delta_log/00000000000000000000.json`, rejet automatique d'écriture invalide (*Schema Enforcement* `[DELTA_METADATA_MISMATCH]`), upsert transactionnel **`MERGE INTO`** (Version 1 : 123 850 lignes) et requête **`Time Travel` (`versionAsOf = 0`)**.
- **Table Silver #2 (`/lakehouse/silver/linkedin_jobs_state_industry`)** :
  - Extraction déterministe de l'État américain en 3 niveaux (`1. Code "Ville, ST"` → `2. Nom complet d'État` → `3. Préfixe du code comté FIPS` → `4. Non identifié`), validée par un audit croisé localisation vs FIPS affichant **100 % de concordance** (25 362 offres comparables sur 25 362).
  - Croisement avec les secteurs (`job_industries` × `industries`) à partir de la Version 0 de la Silver (excluant l'offre synthétique du `MERGE INTO`), produisant **212 315 lignes (offre × secteur)** pour **123 849 offres distinctes**.

### Chapitre 3 — Spark SQL Avancé, Rigueur Statistique & Couche Gold ([`notebooks/J3_Analytics_SQL_Gold.ipynb`](notebooks/J3_Analytics_SQL_Gold.ipynb))
- **Justification Statistique des Estimateurs Robustes** : démonstration par requête SQL que les distributions sont fortement asymétriques à droite (`SKEWNESS = +2,07` sur les volumes par État, `+8,89` par secteur, `+2,54` sur les salaires annuels juniors où la moyenne de `67 594 $` dépasse la médiane de `55 110 $` de **+22,6 %**), imposant le couple **Médiane (`PERCENTILE_APPROX`) + IQR**.
- **Construction des 4 Tables Gold SQL & Compaction `OPTIMIZE`** :
  1. `/lakehouse/gold/junior_ft_industry_pareto` (286 secteurs) : classement `DENSE_RANK()` et courbe cumulée de **Pareto** (`SUM(...) OVER (ORDER BY nb_offres DESC ROWS UNBOUNDED PRECEDING)`) montrant que **36 secteurs sur 286 concentrent 80 % des affectations**.
  2. `/lakehouse/gold/junior_ft_weekly_trend` (16 semaines) : dynamique hebdomadaire avec `LAG(nb_offres, 1) OVER (ORDER BY semaine)` et moyenne glissante sur 3 semaines.
  3. `/lakehouse/gold/junior_ft_state_industry` (4 054 lignes) : agrégats État × secteur + vue dédupliquée `Tous secteurs` (`COUNT(DISTINCT job_id)`) et identification du secteur n°1 par État via `ROW_NUMBER() OVER (PARTITION BY state_code ORDER BY nb_offres DESC)`.
  4. `/lakehouse/gold/junior_ft_state_quality` (4 lignes) : métriques d'audit du rattachement géographique et de concordance FIPS.

### Chapitre 4 — Inférence Statistique SciPy, Clustering K-Means & Dashboard ([`notebooks/J4_Stats_Segmentation_Dashboard.ipynb`](notebooks/J4_Stats_Segmentation_Dashboard.ipynb))
- **Exécution de 4 tests d'hypothèses non-paramétriques (`scipy.stats`)** sur projections agrégées/minimales :

| # | Test Statistique | Hypothèse Testée ($H_0$) | Statistique & $p$-value | Taille d'Effet | Décision & Conclusion Métier |
|---|---|---|---:|---:|---|
| **1** | **Kruskal-Wallis** | Égalité des distributions salariales juniors entre les 5 premiers secteurs | $H = 373,31$<br/>$p = 1,59 \times 10^{-79}$ | $\varepsilon^2 = 0,130$<br/>*(effet modéré)* | **$H_0$ rejetée** : écarts marqués (ex. *Retail* médiane $37\,440\ \$$ vs *IT / Staffing* $> 62\,400\ \$$). |
| **2** | **$\chi^2$ d'indépendance** | Indépendance entre la part d'offres juniors et la région Census US | $\chi^2 = 142,60$ (ddl=3)<br/>$p = 1,03 \times 10^{-30}$ | $V = 0,041$<br/>*(effet très faible)* | **$H_0$ rejetée** : variation statistiquement détectable mais faible en pratique (*Midwest* 33,8 % vs *Northeast* 29,2 %). |
| **3** | **Mann-Whitney U** | Égalité des salaires juniors entre Télétravail (*Remote*) et Sur site | $U = 2\,522\,612$<br/>$p = 4,70 \times 10^{-43}$ | $\|r\| = 0,374$<br/>*(effet moyen)* | **$H_0$ rejetée** : les offres juniors en télétravail offrent une médiane de **$79\,500\ \$$** contre **$54\,080\ \$$** sur site (**+47 %**). |
| **4** | **Spearman ($\rho$)** | Absence de corrélation monotone entre volume d'offres et salaire médian par État | $\rho = +0,196$<br/>$p = 0,202$ ($n = 44$) | $\rho = +0,20$<br/>*(non significatif)* | **$H_0$ non rejetée** : recruter massivement des juniors (ex. Texas, Floride) n'implique pas un salaire médian plus élevé. |

- **Segmentation Non Supervisée K-Means (`/lakehouse/gold/state_junior_segments`)** :
  - Agrégation PySpark des **51 juridictions (50 États + D.C.)** sur 5 variables (`nb_offres_juniors_ft`, `part_juniors_ft_pct`, `salaire_median_junior_usd`, `nb_secteurs_juniors`, `part_remote_juniors`), transformation `np.log1p` sur les volumes asymétriques, standardisation `StandardScaler` et clustering **`KMeans(n_clusters=4, n_init=20, random_state=42)`** :
    1. *Grands bassins d'emploi junior (faible part de juniors)* : **16 États** (CA, TX, FL, NY, IL, PA, GA, NC, VA, MA, WA, CO, MD, CT, AZ, MI — médiane **1 085 offres**, salaire médian **56 160 \$**).
    2. *Marchés juniors intermédiaires (faible part de juniors)* : **2 États** (DC, NJ — médiane **366 offres**, salaire médian **61 730 \$**).
    3. *Marchés juniors secondaires (forte part de juniors)* : **16 États** (OH, MN, MO, IN, TN, WI, SC, OR, KY, LA, AL, OK, UT, KS, IA, NV — médiane **396 offres**, salaire médian **52 000 \$**).
    4. *Marchés juniors de niche (forte part de juniors)* : **17 États** (AR, DE, HI, ID, ME, MS, MT, ND, NE, NH, NM, RI, SD, VT, WV, WY, AK — médiane **84 offres**, salaire médian **52 000 \$**).

---

## 4. Application Décisionnelle Streamlit (Design System *Alignly HR*)

Le dashboard ([`app/dashboard.py`](app/dashboard.py)), accessible sur **[http://localhost:8501](http://localhost:8501)**, adopte le design system **Alignly HR Management Dashboard** (cartes Bento `#f3f6f8` à rayon `24px`, accents *Sage Mint* `#7bc67e` et *Deep Petrol* `#3d6b82`, compatibilité native mode clair/sombre) et respecte strictement l'architecture Lakehouse en ne lisant **que les 5 tables Delta de la couche Gold** :

- **Page 1 — `Dashboard` (Vue d'ensemble & Explorateur Multi-Critères)** :
  - **Barre de contrôle Bento** : filtrage croisé par **Secteur d'activité** (286 secteurs), par **Segment K-Means d'État** ($k = 4$), bascule dynamique de la carte et du classement entre **Volume d'offres** et **Salaire médian (\$/an)**, et bouton **Exporter CSV**.
  - **5 Cartes KPI Bento alignées** : *Offres juniors*, *Localisées (94,7 %)*, *Sans État (5,3 % isolés en NA)*, *Zones actives (51/51)* et carte signature *Deep Petrol* *Salaire médian* avec badge d'écart à la référence nationale (`55 110 $`).
  - **Bandeau Podium Top 3 États** : mise en avant instantanée des 3 États leaders du filtre courant (`01`, `02`, `03`) avec volume, salaire médian et pilule de part nationale.
  - **Cartographie Choroplèthe US & Top 12 des États** : visualisation interactive côte à côte.
  - **Concentration Sectorielle (Pareto Top 15) & Secteur Dominant (#1) par État** : graphique de Pareto et tableau interactif doté d'une recherche instantanée et de jauges `ProgressColumn`.
  - **Analyses complémentaires (3 onglets)** : *Tendance hebdomadaire* (histogramme + courbe de moyenne glissante sur 3 semaines), *Fiabilité du rattachement* (cascade d'extraction + carte d'audit croisé `100 % Localisation = FIPS`) et *Segmentation des États K-Means* (carte des 4 clusters + nuage de points logarithmique *Volume vs Salaire médian*).
  - **Blocs dépliables `Requête SQL & Justification statistique`** sous chaque graphique.
- **Page 2 — `Méthodologie` (Soutenance & Audit Technique)** :
  - Frise Bento des 4 étapes du pipeline Médaillon (`01 Bronze` → `02 Silver` → `03 Gold` → `04 SciPy & Streamlit`), catalogue des requêtes Spark SQL, cartes de synthèse des 4 tests statistiques et inspection en direct des métadonnées HDFS/Delta (`DESCRIBE DETAIL` & `DESCRIBE HISTORY`).

### Valeurs de Référence Vérifiables dans le Dashboard

| Filtre Secteur | Offres Juniors Distinctes | Offres Localisées (50 États + D.C.) | Sans État Identifié (`NA`) | État n°1 (Volume) |
|---|---:|---:|---:|---|
| **Tous les secteurs** | **29 399** | **27 845** (94,7 %) | **1 554** (5,3 %) | **Texas (TX)** — 2 714 offres |
| **Hospitals and Health Care** | **5 385** | **5 149** (95,6 %) | **236** (4,4 %) | **Texas (TX)** — 570 offres |
| **Retail** | **2 805** | **2 747** (97,9 %) | **58** (2,1 %) | **Texas (TX)** — 279 offres |

---

## 5. Guide de Démarrage Rapide

Prévoyez au moins **8 Go de RAM pour Docker** (avec **WSL 2** activé sous Windows). Toutes les commandes s'exécutent depuis la racine du dépôt.

### Option A — Lancement Standard avec Docker Compose

```bash
# 1. Démarrer l'ensemble du cluster (NameNode, 3 DataNodes, Spark/JupyterLab et Streamlit)
docker compose up -d --build
docker compose ps
```

- Vérifiez sur **[http://localhost:9870](http://localhost:9870)** (onglet *Datanodes*) que les **3 DataNodes** sont actifs.
- Ouvrez **[JupyterLab (`http://localhost:8888/?token=bigdata`)](http://localhost:8888/?token=bigdata)** et exécutez les notebooks dans l'ordre **`J1` → `J2` → `J3` → `J4`** (*Run → Run All Cells*). Les notebooks sont déjà pré-exécutés et sauvegardés avec leurs résultats.
- Ouvrez le dashboard **[Streamlit (`http://localhost:8501`)](http://localhost:8501)**.

### Option B — Automatisation avec `mise` et `go-task`

```bash
mise trust && mise install   # Installe automatiquement go-task et uv
task up                      # Démarre le cluster et attend la disponibilité des 3 DataNodes, Jupyter et Streamlit
task test:notebooks          # Exécute automatiquement J1 → J2 → J3 → J4 et valide les couches Delta sur HDFS
```

### Option C — Utilisation depuis VS Code (Dev Container ou Mode Léger depuis l'Hôte)

- **Mode Léger depuis l'hôte *(recommandé sur PC portable 8 Go RAM)*** :
  1. Lancez `task up` (ou `docker compose up -d`).
  2. Ouvrez un notebook dans `notebooks/`, cliquez sur **Select Kernel** → **Existing Jupyter Server...** → entrez `http://localhost:8888/?token=bigdata` puis sélectionnez le kernel **Python 3.15 (PySpark 4.2 + Delta Lake 4.4)**.
- **Mode Dev Container** : installez l'extension *Dev Containers* puis **Reopen in Container** (ouvre directement VS Code dans le conteneur `spark-jupyter`).

---

## 6. Interfaces Web & Commandes d'Administration (`Taskfile.yml`)

### Interfaces Web Exposées

| Service | URL | Usage |
|---|---|---|
| **Dashboard Streamlit (Alignly)** | [http://localhost:8501](http://localhost:8501) | Application décisionnelle interactive connectée à `/lakehouse/gold/` |
| **JupyterLab** | [http://localhost:8888/?token=bigdata](http://localhost:8888/?token=bigdata) | Exécution interactive des notebooks `J1` à `J4` (token : `bigdata`) |
| **HDFS NameNode UI** | [http://localhost:9870](http://localhost:9870) | État des 3 DataNodes et explorateur de fichiers (`/lakehouse`) |
| **Spark Web UI** | [http://localhost:4040](http://localhost:4040) | Inspection du DAG, des Stages, du Shuffle et du `BroadcastHashJoin` |

### Commandes `task` Principales

| Commande | Description |
|---|---|
| `task up` | Construire et démarrer le cluster complet avec vérification de santé des 3 DataNodes |
| `task status` | Afficher l'état des conteneurs Docker et le rapport HDFS (`hdfs dfsadmin -report`) |
| `task hdfs:ls` | Lister les tables et l'espace consommé dans `/lakehouse/{bronze,silver,gold}` |
| `task hdfs:fsck` | Inspecter le découpage physique en blocs de 16 Mo et leur distribution sur les 3 DataNodes |
| `task hdfs:crash-dn2` | **[Démo J1]** Arrêter `datanode2` pour observer la détection de panne et l'auto-réparation en ~50 s |
| `task hdfs:restore-dn2` | **[Démo J1]** Redémarrer `datanode2` après le test de résilience |
| `task test:docker` | Tester la santé du cluster HDFS (3 DataNodes actifs), de JupyterLab et de Streamlit |
| `task test:notebooks` | Exécuter automatiquement `J1` → `J2` → `J3` → `J4` via `nbconvert` et contrôler les tables Delta |
| `task down` | Arrêter les conteneurs tout en conservant les volumes de données HDFS |
| `task clean` | ⚠️ Arrêter les conteneurs et supprimer les volumes HDFS (remise à zéro complète) |

---

## 7. Structure du Dépôt & Dépannage

```text
.
├── app/
│   └── dashboard.py                                  # Dashboard Streamlit (Design System Alignly HR, lecture exclusive Gold)
├── config/
│   ├── core-site.xml                                 # Configuration RPC HDFS (hdfs://namenode:9000)
│   ├── hdfs-site.xml                                 # Blocs de 16 Mo, réplication 2, détection de panne en ~50 s
│   └── spark-defaults.conf                           # Configuration Spark 4.2 + extensions Delta Lake 4.4.1
├── docker/
│   ├── hadoop/Dockerfile                             # Image Hadoop HDFS 3.5.0 (Ubuntu 26.04 + OpenJDK 21)
│   └── workspace/Dockerfile                          # Image PySpark 4.2 + Delta 4.4 + Python 3.15 + Jupyter + Streamlit
├── notebooks/
│   ├── J1_HDFS_Ingestion_Bronze.ipynb                # Chapitre 1 : HDFS, blocs 16 Mo, crash-test & ingestion Bronze (6 tables)
│   ├── J2_Spark_Delta_Silver.ipynb                   # Chapitre 2 : Nettoyage, BroadcastHashJoin, ACID, MERGE & Silver (2 tables)
│   ├── J3_Analytics_SQL_Gold.ipynb                   # Chapitre 3 : Asymétrie, Spark SQL Window Functions, OPTIMIZE & Gold (4 tables)
│   ├── J4_Stats_Segmentation_Dashboard.ipynb         # Chapitre 4 : Tests SciPy (Kruskal, χ², Mann-Whitney, Spearman) & K-Means (5e table Gold)
│   └── example/                                      # Notebooks d'exemple de référence du cours (E-commerce & Exo-planète)
├── data_raw/                                         # Fichiers CSV Kaggle téléchargés localement (ignorés par Git)
├── docker-compose.yml                                # Orchestration des 6 services Docker et des volumes persistants HDFS
├── Taskfile.yml                                      # Automatisation du cycle de vie, des opérations HDFS et des tests
├── pyproject.toml                                    # Dépendances Python 3.15 et configuration Pyrefly / Ruff
└── README.md                                         # Documentation complète du projet
```

### Dépannage Rapide
- **Message « Tables Gold introuvables » sur Streamlit** : exécutez les notebooks `J1` → `J4` dans l'ordre (ou lancez `task test:notebooks`), puis rafraîchissez `http://localhost:8501`.
- **Moins de 3 DataNodes actifs au démarrage** : patientez ~30 secondes ou exécutez `docker compose restart datanode1 datanode2 datanode3`.
- **Windows + Git Bash** : préfixez les commandes `docker exec` contenant des chemins Unix par `MSYS_NO_PATHCONV=1` (PowerShell et WSL 2 ne sont pas concernés).
