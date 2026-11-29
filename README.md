# LinkedIn Job Postings - Le radar Big Data du premier emploi

**Par Barakissa Koné et Anass Houdzi - M2 IPSSI**  


## Contexte

Quand on débute sur le marché du travail américain, toutes les régions et tous les secteurs ne se valent pas.  
**Notre problématique :** *Dans quels États et quels secteurs trouve-t-on le plus d'offres à temps plein pour les juniors sur LinkedIn, et qu'est-ce qui fait vraiment grimper le salaire de départ (secteur, région, télétravail) ?*

Pour y répondre, nous avons construit un **Data Lakehouse complet** qui traite **530 Mo de données brutes Kaggle** sur un cluster distribué **HDFS + Spark + Delta Lake** et restitue les résultats dans une web app **Streamlit** moderne et épurée.

---

## 1. Architecture & Stack Technique

```mermaid
flowchart LR
    A["CSV Kaggle (530 Mo)<br/>data_raw/"] --> B["1. BRONZE · HDFS<br/>6 tables Delta brutes"]
    B --> C["2. SILVER · PySpark<br/>Nettoyage, jointures & États US"]
    C --> D["3. GOLD · Spark SQL & IA<br/>5 tables métier & clustering"]
    D --> E["4. DASHBOARD · Streamlit<br/>http://localhost:8501"]
```

| Brique | Technologie | Rôle dans le projet |
|---|---|---|
| **Stockage distribué** | **Hadoop HDFS 3.5** | 1 NameNode + 3 DataNodes, fichiers découpés en blocs de 16 Mo (réplication ×2) |
| **Calcul distribué** | **PySpark 4.2** | Nettoyage, jointures rapides en mémoire (*Broadcast Join*) et agrégations SQL |
| **Format Lakehouse** | **Delta Lake 4.4** | Fiabilité des données (transactions ACID, historique des versions, fusion `MERGE`) |
| **Data Science & IA** | **Python 3.15 · SciPy · Scikit-Learn** | Comparaisons statistiques et regroupement automatique des États (**K-Means**) |
| **Application Web** | **Streamlit 1.67 · Plotly 7.1** | Dashboard interactif moderne (mode clair/sombre, carte US, filtres, export CSV) |

---

## 2. Les Données (Dataset Kaggle LinkedIn)

Source : [**LinkedIn Job Postings (`arshkon/linkedin-job-postings`)**](https://www.kaggle.com/datasets/arshkon/linkedin-job-postings)

| Table | Volume | Ce qu'elle contient |
|---|---:|---|
| **`postings`** | 123 849 offres | Titre du poste, contrat, niveau d'expérience, lieu, télétravail, vues, candidatures |
| **`companies`** | 24 473 entreprises | Nom officiel, taille de l'entreprise, siège social |
| **`salaries`** | 40 785 salaires | Fourchettes de rémunération ramenées en salaire annuel ($) |
| **`job_skills`** | 213 768 liens | Compétences associées à chaque offre |
| **`job_industries`** | 164 808 liens | Secteurs rattachés à chaque offre (jusqu'à 3 par offre) |
| **`industries`** | 422 secteurs | Liste officielle des noms de secteurs LinkedIn (286 actifs pour les juniors) |

---

## 3. Les 4 Chapitres du Pipeline (`notebooks/`)

Les notebooks sont déjà exécutés avec leurs résultats. Ils se lisent dans l'ordre **J1 → J2 → J3 → J4** :

| Chapitre | Notebook | Ce qui est fait |
|---|---|---|
| **Chapitre 1** | [`J1_HDFS_Ingestion_Bronze.ipynb`](notebooks/J1_HDFS_Ingestion_Bronze.ipynb) | Envoi des CSV sur HDFS (découpage en 31 blocs de 16 Mo), test de panne d'un serveur (`datanode2`) et création des **6 tables Bronze** propres. |
| **Chapitre 2** | [`J2_Spark_Delta_Silver.ipynb`](notebooks/J2_Spark_Delta_Silver.ipynb) | Nettoyage, croisement des offres avec les entreprises, salaires et secteurs, détection automatique de l'État américain et tests de sécurité Delta Lake. |
| **Chapitre 3** | [`J3_Analytics_SQL_Gold.ipynb`](notebooks/J3_Analytics_SQL_Gold.ipynb) | Requêtes Spark SQL avancées (classement des secteurs, règle des 80/20 de Pareto, évolution par semaine) et création des **tables Gold**. |
| **Chapitre 4** | [`J4_Stats_Segmentation_Dashboard.ipynb`](notebooks/J4_Stats_Segmentation_Dashboard.ipynb) | Vérification des hypothèses métier et regroupement automatique des 50 États + Washington D.C. en **4 profils de marchés (K-Means)**. |

---

## 4. Ce que révèle l'analyse (Résultats clés)

- **29 399 offres juniors à temps plein** identifiées aux États-Unis sur les **50 États + Washington, D.C.**
- **Top 3 des États qui recrutent le plus** : **Texas** (2 714 offres), **Californie** (2 450 offres) et **Floride** (1 592 offres).
- **36 secteurs sur 286** concentrent à eux seuls **80 % des offres juniors** (Santé, Retail, Services IT et Finance en tête).
- **Le télétravail booste le salaire de départ (+47 %)** : le salaire médian junior passe de **54 080 \$** sur site à **79 500 \$** en télétravail.
- **Le secteur compte plus que la région** : les salaires juniors varient fortement d'un secteur à l'autre (~37 400 \$ dans le commerce contre plus de 62 000 \$ dans la Tech et la Santé), alors qu'un État qui recrute beaucoup en volume ne paie pas forcément plus cher.

---

## 5. Lancer le projet en 3 étapes

> **Prérequis :** Docker Desktop (avec au moins **8 Go de RAM** et **WSL 2** sous Windows).

### Étape 1 — Démarrer le cluster
```bash
docker compose up -d --build
```
*(Ou `task up` si vous utilisez `go-task`).*

### Étape 2 — Explorer les notebooks (optionnel)
Ouvrez **[JupyterLab (`http://localhost:8888/?token=bigdata`)](http://localhost:8888/?token=bigdata)**.  
Les notebooks **J1 à J4** sont déjà exécutés. Si vous souhaitez tout relancer de zéro : **Run → Run All Cells** dans l'ordre `J1` → `J2` → `J3` → `J4` (ou lancez `task test:notebooks`).

### Étape 3 — Ouvrir le Dashboard Web
Rendez-vous sur **[http://localhost:8501](http://localhost:8501)** :
- **Vue Dashboard** : filtrez par secteur ou par profil d'État, basculez la carte US entre *Volume d'offres* et *Salaire médian ($)*, et exportez les classements en CSV.
- **Vue Méthodologie** : consultez l'architecture, les requêtes SQL et l'état en direct des tables sur HDFS.

> **Astuce VS Code (Mode Léger) :** Vous pouvez ouvrir les notebooks directement dans VS Code en choisissant *Select Kernel → Existing Jupyter Server → `http://localhost:8888/?token=bigdata`*.

---

## 6. Liens & Commandes Rapides

| Interface | Adresse |
|---|---|
| **Dashboard Streamlit** | [http://localhost:8501](http://localhost:8501) |
| **JupyterLab** | [http://localhost:8888/?token=bigdata](http://localhost:8888/?token=bigdata) |
| **Interface HDFS (NameNode)** | [http://localhost:9870](http://localhost:9870) |
| **Interface Spark UI** | [http://localhost:4040](http://localhost:4040) |

```bash
task up               # Démarrer tout le cluster
task status           # Vérifier l'état des conteneurs et des 3 DataNodes HDFS
task hdfs:ls          # Voir les tables créées dans /lakehouse/{bronze,silver,gold}
task hdfs:crash-dn2   # Simuler la panne du DataNode 2 (auto-réparation en ~50 s)
task hdfs:restore-dn2 # Rallumer le DataNode 2
task test:notebooks   # Ré-exécuter automatiquement J1 → J2 → J3 → J4
task down             # Arrêter les conteneurs (conserve les données HDFS)
```

---

## 7. Structure du dépôt

```text
.
├── app/dashboard.py          # Application web Streamlit (LinkedIn Job Postings - Le radar Big Data du premier emploi)
├── notebooks/                # Les 4 chapitres du projet (J1 Bronze → J2 Silver → J3 Gold → J4 IA)
├── config/                   # Configurations HDFS (blocs 16 Mo, réplication 2) et Spark/Delta
├── docker/                   # Images Docker Hadoop 3.5 et PySpark 4.2 / Python 3.15
├── data_raw/                 # Fichiers CSV Kaggle téléchargés localement
├── docker-compose.yml        # Orchestration des 6 conteneurs du cluster
├── Taskfile.yml              # Commandes rapides go-task
└── README.md                 # Guide du projet
```
---
![Dashboard LinkedIn Job Postings](https://github.com/Anass-HOUDZI/TP-Big-Data-Lakehouse/blob/main/Dashboard.png)
