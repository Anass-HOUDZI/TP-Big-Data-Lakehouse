# Où trouver un premier emploi à temps plein ? — Lakehouse LinkedIn

**Koné Barakissa et Houdzi Anass · M2 IPSSI · TP Big Data Lakehouse**

**Problématique** — Dans quels États américains et secteurs d’activité trouve-t-on le plus d’offres LinkedIn à temps plein destinées aux juniors ?

**Données** — [LinkedIn Job Postings sur Kaggle](https://www.kaggle.com/datasets/arshkon/linkedin-job-postings), 123 849 offres. L’analyse cible les offres `Entry level` et `Full-time`.

**Technologies** — Docker, HDFS (1 NameNode et 3 DataNodes), PySpark, Delta Lake et Streamlit.

## 1. Lancer le projet

Prévoyez au moins **8 Go de RAM pour Docker** et activez **WSL 2 sous Windows**. Depuis la racine du dépôt, lancez :

```bash
docker compose up -d --build
docker compose ps
```

Vérifiez sur [l’interface HDFS](http://localhost:9870) que les **3 DataNodes** sont en service.

Ouvrez [JupyterLab](http://localhost:8888/?token=bigdata), puis exécutez les notebooks dans l’ordre **J1 → J2 → J3 → J4**. Avec Go Task, vous pouvez aussi lancer `task test:notebooks`.

J1 télécharge le dataset automatiquement. Si le téléchargement échoue, téléchargez le ZIP depuis Kaggle et décompressez-le dans `data_raw/linkedin-job-postings/`. Ce dossier doit contenir `postings.csv` et les sous-dossiers `companies/`, `jobs/` et `mappings/`.

## 2. Pipeline du Lakehouse

| Notebook | Traitement |
|---|---|
| **J1 — Bronze** | Importe les CSV dans HDFS et crée les tables Delta brutes. |
| **J2 — Silver** | Nettoie les offres, les rattache à un État lorsque c’est possible et les relie à leurs secteurs. |
| **J3 — Gold** | Produit les agrégats SQL pour la carte, le classement des secteurs, la tendance hebdomadaire et la qualité du rattachement géographique. |
| **J4 — Statistiques** | Exécute les tests statistiques et segmente les zones avec K-Means. |

## 3. Consulter le dashboard

Une fois les notebooks exécutés, ouvrez ou rechargez [Streamlit](http://localhost:8501).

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

## 4. Dépannage et arrêt

- **Tables Gold introuvables** — Exécutez J1 à J4 dans l’ordre, puis rechargez Streamlit.
- **Docker manque de mémoire** — Arrêtez temporairement les autres projets Docker avant de relancer le cluster.
- **Arrêter le projet** — Lancez `docker compose down`. Les volumes HDFS sont conservés.