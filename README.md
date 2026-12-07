# PageRank et PageRank personnalisé sur Wikipédia (2018) avec Spark
 
### Réalisé par Kathleen MARTHE, Georgette AGBENSA, Aliman ASSAWA
 
## En bref
 
Wikipédia, ce sont des millions d'articles reliés par des liens. Nous avons cherché à répondre à deux questions :
 
- **Quelle est la page la plus « centrale » de Wikipédia ?** On utilise pour cela le **PageRank (PR)**, l'algorithme qu'utilisait Google pour classer les pages web.
- **À quoi ressemble Wikipédia vu depuis Nantes ?** On utilise une variante, le **PageRank personnalisé (PPR)**, qui part de la page Nantes.
 
En bonus, nous avons refait les calculs sur Wikipédia en 2008 pour voir ce qui a changé en dix ans.
 
Il y a environ 13,7 millions de pages et 163 millions de liens (en 2018), beaucoup trop pour un seul ordinateur.
Le calcul a donc été fait sur **plusieurs machines louées dans Google Cloud**, avec l'outil **Spark**, en Python.
 
## Les mots à connaître
 
| Mot | Ce que ça veut dire |
|---|---|
| **Rang** | Le score d'une page : plus il est grand, plus la page est importante. La somme des rangs de toutes les pages vaut 1. |
| **Itération** | Un tour de calcul. Les rangs s'améliorent à chaque tour ; nous en faisons 20. |
| **Cluster, nœud, worker** | Un cluster est un groupe de machines qui travaillent ensemble. Chaque machine est un nœud. Les **workers** font le calcul ; une machine en plus, le **maître**, organise le travail. |
| **Cœur (vCPU)** | Un processeur. Chaque machine en a 4, et chaque cœur fait une tâche à la fois. |
| **Partition** | Un morceau des données. Nous découpons les données en 64 morceaux, répartis entre les machines. |
| **Shuffle (ou Exchange)** | Le moment où les machines doivent s'envoyer des données par le réseau. C'est l'étape la plus lente, il faut l'éviter le plus possible. |
| **Plan d'exécution** | La « recette » que Spark choisit pour faire le calcul. On peut l'afficher pour vérifier ce qu'il fait vraiment. |
| **Parquet** | Un format de fichier découpé en morceaux, que plusieurs machines peuvent lire en même temps. |
 
## Contenu du dépôt
 
| Fichier | Ce qu'il fait |
|---|---|
| `prepare.py` | A été lancé **une seule fois**. Le fichier de départ (`.csv.gz`) ne peut être lu que par un seul cœur : ce programme le convertit en Parquet, que toutes les machines lisent en même temps. Il crée la table des liens, celle des titres des pages et un échantillon de 10 % pour les tests. |
| `pagerank.py` | Le **calcul principal**. Il fait 20 itérations de PageRank, puis de PageRank personnalisé depuis Nantes, avec un seul shuffle par itération. Il mesure les temps, enregistre le plan d'exécution et écrit les trois tops 20. |
| `pagerank_test.py` | Vérifie que notre formule est juste : il calcule le PR et le PPR sur un petit exemple de 6 pages et compare avec `networkx`, un outil de référence. Il tourne sans cloud (dans Colab ou sur un ordinateur). |
| `scalabilite.png` | Graphique du temps de calcul selon le nombre de machines (2, 4 et 6). |
| `bonus_2008.png` | Graphique du bonus : taille de Wikipédia et top 10 du PageRank, en 2008 et en 2018. |
 
## 1. Les données
 
- Fichier : `enwiki.wikilink_graph.2018-03-01.csv.gz` (2,4 Go compressé), tiré du jeu de données WikiLinkGraphs. Chaque ligne est un lien : « l'article A contient un lien vers l'article B ».
- Après nettoyage (lignes incomplètes et liens en double retirés) : **163 380 007 liens** entre **13 685 337 pages**.
 
### La préparation (`prepare.py`)
 
Le fichier est compressé en `.gz`. Ce format a un défaut : il se lit **d'un seul bloc, du début à la fin**, comme une cassette.
Une seule machine peut donc le lire, pendant que les autres attendent. Le relire à chaque calcul ferait perdre plus de 40 minutes à chaque fois.
 
Nous l'avons donc lu **une seule fois** et réenregistré au format **Parquet**, découpé en 64 morceaux.
Ensuite, chaque calcul lit ce Parquet avec toutes les machines en même temps.
 
- Durée, sur une seule machine : 2665 s pour la conversion, plus 1382 s pour créer les tables, soit **4064 s (environ 1 h 08)**.
- Ce temps n'est payé qu'une fois et **n'est pas compté** dans les temps de PageRank de la partie 4.
 
## 2. Comment marche le calcul
 
### L'idée
 
Imaginons un internaute qui se promène sur Wikipédia :
- la plupart du temps (85 % des cas), il clique sur un des liens de la page où il se trouve ;
- de temps en temps (15 % des cas), il s'arrête et repart d'une nouvelle page :
  - pour le **PR**, cette nouvelle page est choisie au hasard parmi toutes les pages ;
  - pour le **PPR**, il revient **toujours à Nantes**.
 
Le **rang** d'une page, c'est la proportion du temps que l'internaute passe sur cette page.
Une page reçoit donc un grand rang si beaucoup de pages importantes pointent vers elle.
 
### La formule
 
À chaque itération, chaque page partage son rang en parts égales entre les pages vers lesquelles elle pointe.
Puis chaque page calcule son nouveau rang :
 
````
r(p) ← (1 − d)·v(p) + d·( Σ r(u)/deg(u) + v(p)·D )
````
 
- `d = 0,85` : la probabilité de cliquer sur un lien ;
- `Σ r(u)/deg(u)` : la somme des parts reçues des pages `u` qui pointent vers `p` (`deg(u)` est le nombre de liens de `u`) ;
- `v(p)` : l'endroit où l'internaute « repart » :
  - **PR** : la même chance pour toutes les pages (`1/N`, avec N le nombre de pages) ;
  - **PPR** : `v(Nantes) = 1` et `0` pour toutes les autres pages ;
- `D` : le rang des pages **sans aucun lien**. L'internaute qui y arrive est bloqué : on renvoie ce rang vers le point de départ `v`, pour ne rien perdre.
 
Nous faisons **20 itérations**, et nous avons vérifié à chaque itération que la somme des rangs reste bien égale à 1.
 
### Vérification sur un petit exemple (`pagerank_test.py`)
 
Sur 13 millions de pages, impossible de vérifier les résultats à la main.
Nous avons donc appliqué exactement la même formule à un petit graphe de 6 pages (1→2, 2→1, 2→3, 3→1, 3→4, 4→1, 4→5, 6→1).
La page 5 n'a aucun lien, pour tester le cas des pages « bloquantes », et la page 3 joue le rôle de Nantes.
Nos résultats sont **identiques** à ceux de `networkx`, un outil de référence :
 
| page | PR Spark | PR networkx | PPR(3) Spark | PPR(3) networkx |
|---|---|---|---|---|
| 1 | 0,3104 | 0,3104 | 0,2822 | 0,2822 |
| 2 | 0,3005 | 0,3005 | 0,2399 | 0,2399 |
| 3 | 0,1643 | 0,1643 | 0,2976 | 0,2976 |
| 4 | 0,1064 | 0,1064 | 0,1265 | 0,1265 |
| 5 | 0,0818 | 0,0818 | 0,0538 | 0,0538 |
| 6 | 0,0366 | 0,0366 | 0,0000 | 0,0000 |
 
La page 6 a un PPR nul : aucune page ne pointe vers elle, donc on ne peut jamais l'atteindre en partant de la page 3.
 
## 3. Résultats
 
### Top 20 du PageRank : le centre de Wikipédia
 
| # | page | PR |
|---|---|---|
| 1 | United States | 1,4149e-3 |
| 2 | World War II | 6,551e-4 |
| 3 | United Kingdom | 6,188e-4 |
| 4 | Germany | 5,575e-4 |
| 5 | The New York Times | 5,273e-4 |
| 6 | Association football | 5,261e-4 |
| 7 | List of sovereign states | 5,239e-4 |
| 8 | Race and ethnicity in the United States Census | 5,002e-4 |
| 9 | India | 4,917e-4 |
| 10 | Canada | 4,687e-4 |
| 11 | New York City | 4,434e-4 |
| 12 | Animal | 4,123e-4 |
| 13 | Catholic Church | 4,095e-4 |
| 14 | China | 4,064e-4 |
| 15 | Australia | 3,971e-4 |
| 16 | Italy | 3,876e-4 |
| 17 | London | 3,850e-4 |
| 18 | Japan | 3,827e-4 |
| 19 | Russia | 3,798e-4 |
| 20 | England | 3,797e-4 |
 
(1,4149e-3 se lit 1,4149 × 10⁻³, soit 0,0014149.)
 
Le centre de Wikipédia, c'est **United States**, avec un rang plus de deux fois supérieur à celui de la 2ᵉ page.
Le Wikipédia anglais est en grande partie écrit par et pour des Américains.
Le reste du classement est surtout composé de **pays** et de grands **sujets généraux** (Seconde Guerre mondiale, football, Église catholique).
Ces pages sont citées par énormément d'articles, par exemple pour indiquer le pays de naissance d'une personne ou l'emplacement d'une ville.
 
Quelques pages sont là pour des raisons plus inattendues :
- *The New York Times* est très souvent cité comme source dans les références ;
- *Race and ethnicity in the United States Census* est liée depuis presque tous les articles de villes américaines (dans la partie population) ;
- *Animal* est liée depuis les fiches de toutes les espèces animales.
 
### Top 20 du PageRank personnalisé depuis Nantes
 
| # | page | PPR |
|---|---|---|
| 1 | Nantes | 0,1522 |
| 2 | Departments of France | 1,909e-3 |
| 3 | Communes of France | 1,691e-3 |
| 4 | Paris | 1,222e-3 |
| 5 | World War II | 1,061e-3 |
| 6 | Loire-Atlantique | 1,047e-3 |
| 7 | Loire | 1,040e-3 |
| 8 | United States | 1,038e-3 |
| 9 | Brittany | 8,42e-4 |
| 10 | Pays de la Loire | 8,36e-4 |
| 11 | Germany | 8,25e-4 |
| 12 | United Kingdom | 8,07e-4 |
| 13 | Communes of the Loire-Atlantique department | 7,65e-4 |
| 14 | Prefectures in France | 7,19e-4 |
| 15 | Italy | 6,89e-4 |
| 16 | Marseille | 6,81e-4 |
| 17 | Latin | 6,65e-4 |
| 18 | Nantes Metropolis | 6,44e-4 |
| 19 | French Revolution | 6,38e-4 |
| 20 | Spain | 5,99e-4 |
 
Nantes arrive logiquement en 1ʳᵉ place : l'internaute y revient dans 15 % des cas, d'où un score d'environ 0,15.
Ensuite, on trouve trois sortes de pages :
1. des **pages de la région** : Loire-Atlantique, Loire, Pays de la Loire, Bretagne, Nantes Métropole ;
2. des **pages sur l'organisation de la France** (départements, communes, préfectures), présentes dans tous les articles de villes françaises ;
3. des **pages très populaires** qu'on finit par atteindre depuis n'importe où, donc aussi depuis Nantes : United States, World War II, Germany…
 
Ce classement reste donc influencé par les pages les plus populaires de Wikipédia : elles sont proches de tout, et donc aussi de Nantes.
 
### Top 20 du rapport PPR / PR : ce qui est vraiment propre à Nantes
 
Pour enlever l'effet des pages populaires, on divise le score « vu depuis Nantes » (PPR) par le score général (PR).
Une page populaire partout a un rapport faible. Une page importante **seulement** vue depuis Nantes a un rapport très élevé.
 
Nous n'avons gardé que les pages avec un **PPR d'au moins 10⁻⁵**. Sans cette limite, une page presque jamais visitée, avec des scores minuscules,
pourrait obtenir un rapport énorme sans que cela ait de sens.
Nous avons essayé trois limites (10⁻⁶, 10⁻⁵ et 10⁻⁴), qui gardent 103 099, 8 525 et 722 pages : **le top 20 est le même dans les trois cas**,
donc le résultat ne dépend pas de ce choix.
 
| # | page | PPR / PR |
|---|---|---|
| 1 | Nantes | 14 066 |
| 2 | Château des Ducs de Bretagne | 8 276 |
| 3 | Brittany (region) | 8 276 |
| 4 | Ile de Nantes | 8 276 |
| 5 | West France | 7 851 |
| 6 | Passage Pommeraye | 7 821 |
| 7 | Coupes de France | 7 751 |
| 8 | Palais de la Bourse (Nantes) | 7 513 |
| 9 | Cantons of Nantes | 7 498 |
| 10 | Paul-Louis Rossi | 7 318 |
| 11 | Fouace | 7 118 |
| 12 | Île de Nantes | 6 711 |
| 13 | Tour Bretagne | 6 385 |
| 14 | Johanna Rolland | 6 230 |
| 15 | Order of the Ladies of the Cord | 6 075 |
| 16 | Estuaire (biennale) | 6 070 |
| 17 | A Little Tour in France | 5 986 |
| 18 | Timeline of Nantes | 5 738 |
| 19 | École de design Nantes Atlantique | 5 251 |
| 20 | Piriac-sur-Mer | 5 242 |
 
Cette fois, les pays et les pages populaires ont disparu. Il ne reste que des pages **typiquement nantaises** :
des monuments (Château des Ducs de Bretagne, Passage Pommeraye, Tour Bretagne, Palais de la Bourse), un quartier (Île de Nantes),
la maire (Johanna Rolland), une spécialité locale (la fouace), un événement culturel (Estuaire), une école…
 
On remarque que plusieurs pages ont **exactement le même rapport** (8 276). Ce sont des pages vers lesquelles **seule la page Nantes** pointe, ou presque.
Elles reçoivent toutes la même part de Nantes, qui partage son score entre ses quelque 585 liens.
Dans le reste de Wikipédia, presque personne ne pointe vers elles, donc leur PR est minuscule, et le rapport devient très grand.
 
## 4. Temps de calcul avec 2, 4 et 6 machines
 
**Matériel :** des machines Google Cloud identiques (modèle `e2-standard-4` : 4 cœurs, 16 Go de mémoire), avec 1 maître et 2, 4 ou 6 workers.
Les données sont découpées en 64 morceaux, et chaque calcul fait 20 itérations.
 
On sépare deux temps :
- **la préparation** : lire les données, retirer les doublons, compter les liens de chaque page et ranger les données sur les machines ;
- **le temps par itération** : la durée moyenne d'un tour de calcul (entre parenthèses, la durée totale des 20 tours).
 
| workers | cœurs qui calculent | préparation | PR : s/itération (total) | PPR : s/itération (total) |
|---|---|---|---|---|
| 2 | 8 | 156,7 s | 55,46 (1109,2 s) | 53,85 (1077,1 s) |
| 4 | 16 | 138,8 s | 32,00 (640,0 s) | 30,03 (600,6 s) |
| 6 | 24 | 135,2 s | 24,86 (497,2 s) | 20,44 (408,9 s) |
 
![scalabilité](scalabilite.png)
 
- On ne compte que les cœurs des workers (8, 16 et 24) : le maître organise le travail mais ne fait pas le calcul.
- **Plus de machines, c'est plus rapide.** Avec 2 fois plus de workers (de 2 à 4), un tour de PR va **1,73 fois plus vite** ; avec 3 fois plus (de 2 à 6), **2,23 fois plus vite** (2,63 fois pour le PPR).
- **Mais ce n'est pas 2 fois ni 3 fois plus rapide**, pour deux raisons :
  1. **Le découpage en 64 morceaux.** Chaque cœur traite un morceau à la fois. Avec 8 cœurs, il faut 8 « vagues » pour traiter les 64 morceaux ; avec 16 cœurs, 4 vagues ; avec 24 cœurs, il en faut encore 3 (64 ÷ 24 = 2,67), et pendant la dernière vague, une partie des cœurs n'a rien à faire. Le maximum possible à 6 workers est donc 8 ÷ 3 ≈ **2,67 fois plus vite**, et non 3. Avec 6 workers, un découpage en 48 ou 72 morceaux aurait été mieux adapté.
  2. **Les échanges entre machines.** À chaque tour, les machines doivent s'envoyer une partie des données par le réseau (le shuffle). Ajouter des machines ne rend pas ces échanges proportionnellement plus rapides. Chaque tour a aussi des petits coûts fixes (organiser les tâches, enregistrer les rangs).
- **Le PR et le PPR font exactement le même travail, mais n'ont pas la même accélération.** C'est surtout dû au hasard des mesures : les machines de Google Cloud sont partagées avec d'autres utilisateurs, donc leur vitesse varie. Par exemple, à 6 workers, un même tour a duré entre 16 et 33 secondes. Chaque configuration n'a été mesurée qu'une fois : pour conclure plus précisément, il faudrait répéter chaque mesure et faire la moyenne.
- **La préparation diminue peu** (157 s, puis 139 s, puis 135 s), car une bonne partie de ce temps est fixe : démarrer le calcul, lire les fichiers depuis le stockage de Google.
- Avant le vrai calcul, nous avons fait un essai avec 10 % des liens sur 2 workers : 14,06 s par tour pour le PR et 11,89 s pour le PPR.
- Les tops 20 sont **exactement les mêmes** quel que soit le nombre de machines.
 
## 5. Plan d'exécution : un seul échange réseau par itération
 
Le sujet demande deux choses : que la mise en commun des liens et des rangs se fasse **sans échange réseau**, et que la « mémoire » de Spark ne grossisse pas à chaque itération.
 
### Le problème
 
À chaque tour, il faut mettre ensemble chaque lien (par exemple « Nantes → Loire ») et le rang de sa page de départ (le rang de Nantes), pour calculer la part que Nantes donne à Loire.
Mais les données sont réparties sur plusieurs machines. Si le lien est sur une machine et le rang de Nantes sur une autre, il faut les envoyer par le réseau : c'est un **shuffle**, l'étape la plus lente.
 
### Notre solution : ranger les données dans les mêmes casiers
 
Imaginons 64 casiers numérotés, répartis entre les machines. Nous rangeons :
- chaque **lien** dans le casier qui correspond à sa **page de départ** ;
- chaque **rang** dans le casier qui correspond à sa **page**.
 
Le lien « Nantes → Loire » et le rang de Nantes tombent donc **toujours dans le même casier**, sur la même machine.
La mise en commun se fait sur place, **sans rien envoyer par le réseau**.
En Spark, ça s'écrit `repartition(64, "src")` pour les liens et `repartition(64, "page")` pour les rangs (on parle de **co-partitionnement**).
 
### Le seul échange qui reste
 
Il faut ensuite additionner toutes les parts que reçoit Loire. Elles viennent de pages rangées dans des casiers différents :
il faut donc les envoyer vers le casier de Loire. C'est **le seul échange réseau de chaque tour**, et c'est celui que le sujet autorise.
Avant de les envoyer, chaque machine additionne déjà sur place les parts qu'elle a pour Loire, pour envoyer moins de données.
 
### Empêcher la « mémoire » de grossir
 
Spark retient tout l'historique de chaque calcul (on appelle ça la **lignée**). Sans précaution, au 20ᵉ tour, il retiendrait les 19 tours précédents, et le calcul deviendrait de plus en plus lourd.
À la fin de chaque tour, nous utilisons `localCheckpoint()`, qui dit à Spark : « garde le résultat et oublie comment tu l'as obtenu ».
Avantage important : les rangs **restent dans les mêmes casiers**, donc l'astuce des casiers marche encore au tour suivant.
 
Nous avons aussi désactivé deux optimisations automatiques de Spark (l'**AQE** et le **broadcast**). Elles peuvent changer la façon de faire le calcul en cours de route, et casser le rangement dans les casiers.
 
### La preuve : le plan d'exécution
 
Voici la « recette » que Spark a réellement suivie pour un tour (affichée avec `explain()`, sur 6 workers).
Elle se lit **de bas en haut**. Chaque `Exchange` est un échange réseau ; nos explications sont après les flèches ←.
 
````
*(6) Project [page, deg, v, ((v * 0.15) + ((coalesce(s, 0.0) + (v * D)) * 0.85)) AS rang]
+- *(6) SortMergeJoin [page], [dst], LeftOuter                       ← nouveaux rangs : pas d'Exchange
   :- *(1) Project [page, deg, v]
   :  +- *(1) Scan ExistingRDD[page, deg, v, rang]                   ← rangs issus du localCheckpoint
   +- *(5) Sort [dst]
      +- *(5) HashAggregate(keys=[dst], functions=[sum(rang / deg)])
         +- Exchange hashpartitioning(dst, 64)                       ← LE SEUL shuffle de l'itération
            +- *(4) HashAggregate(keys=[dst], functions=[partial_sum(rang / deg)])   ← combiner
               +- *(4) Project [dst, deg, rang]
                  +- *(4) SortMergeJoin [src], [page], Inner          ← liens ⋈ rangs : pas d'Exchange
                     :- *(2) Sort [src]
                     :  +- InMemoryTableScan [src, dst]
                     :     +- InMemoryRelation [src, dst]            ← liens en cache (construits une seule fois)
                     :        +- Exchange hashpartitioning(src, 64)  ← repartition(64, "src") initial
                     :           +- ... FileScan parquet [src, dst]
                     +- *(3) Project [page, deg, rang]
                        +- *(3) Scan ExistingRDD[page, deg, v, rang]
````
 
Ce qu'il faut retenir :
- la mise en commun des liens et des rangs (`SortMergeJoin [src], [page]`) se fait **sans Exchange** ;
- il n'y a qu'**un seul Exchange** par tour : celui qui regroupe les parts par page d'arrivée (`dst`) ;
- l'Exchange tout en bas ne compte pas : c'est le rangement initial des liens dans les casiers, fait **une seule fois** au début, puis gardé en mémoire.
 
Notre programme compte lui-même les Exchange de chaque tour : il en trouve **1**, pour le PR comme pour le PPR, sur toutes les configurations.
 
## 6. Refaire le calcul
 
```bash
# Bucket et données
gcloud storage buckets create gs://NOM_DU_BUCKET --location=europe-west1
gcloud storage cp enwiki-2018.csv.gz gs://NOM_DU_BUCKET/raw/
gcloud storage cp prepare.py pagerank.py gs://NOM_DU_BUCKET/code/
 
# Cluster (n = 2, 4 ou 6 workers) ; --max-idle supprime le cluster s'il reste inactif
gcloud dataproc clusters create pr2 --region=europe-west1 --image-version=2.2-debian12 \
  --master-machine-type=e2-standard-4 --worker-machine-type=e2-standard-4 --num-workers=2 \
  --master-boot-disk-size=100 --worker-boot-disk-size=100 --max-idle=30m
 
# Préparation (une seule fois)
gcloud dataproc jobs submit pyspark gs://NOM_DU_BUCKET/code/prepare.py \
  --cluster=pr2 --region=europe-west1 -- gs://NOM_DU_BUCKET
 
# PageRank : arguments = base, table de liens, nom du run, P, nombre d'itérations
gcloud dataproc jobs submit pyspark gs://NOM_DU_BUCKET/code/pagerank.py \
  --cluster=pr2 --region=europe-west1 -- gs://NOM_DU_BUCKET liens full_2noeuds 64 20
 
# Toujours supprimer le cluster à la fin
gcloud dataproc clusters delete pr2 --region=europe-west1
```
 
Les résultats (tops 20, plans, temps) sont enregistrés dans `gs://NOM_DU_BUCKET/resultats/<nom du calcul>/`.
 
Pour le bonus 2008, on donne à `prepare.py` un autre dossier de sortie et le fichier de 2008, puis on lance `pagerank.py` sur ce dossier :

```bash
gcloud dataproc jobs submit pyspark prepare.py --cluster=pr2 --region=europe-west1 \
  -- gs://NOM_DU_BUCKET/2008 gs://NOM_DU_BUCKET/raw/enwiki-2008.csv.gz
gcloud dataproc jobs submit pyspark pagerank.py --cluster=pr2 --region=europe-west1 \
  -- gs://NOM_DU_BUCKET/2008 liens bonus_2008 64 20
```
 
Pour lancer seulement le petit test, sans cloud : `pip install pyspark networkx`, puis `python pagerank_test.py`.
 
## 7. Bonus : Wikipédia en 2008

Nous avons refait les deux calculs sur la version de Wikipédia du 1ᵉʳ mars 2008 (fichier `enwiki.wikilink_graph.2008-03-01.csv.gz`, 643 Mo), avec exactement les mêmes programmes, sur 2 workers.

**Taille :** 50 270 571 liens et 3 676 126 pages en 2008, contre 163 380 007 liens et 13 685 337 pages en 2018.
En dix ans, Wikipédia a eu **environ 3,7 fois plus de pages et 3,3 fois plus de liens**.

**Temps (2 workers) :** préparation 85,8 s ; PR 18,05 s par itération (360,9 s au total) ; PPR 15,17 s par itération (303,3 s au total).
Avec 2 workers, un tour prenait 55,46 s en 2018, soit environ 3 fois plus, ce qui correspond bien aux 3,3 fois plus de liens.
Le plan d'exécution est le même qu'en 2018 : **1 seul Exchange** par itération, et la somme des rangs reste égale à 1.

![comparaison 2008 et 2018](bonus_2008.png)

Les scores de 2018 sont plus petits que ceux de 2008 pour une raison simple : la somme des rangs vaut toujours 1, mais en 2018 elle est partagée entre 3,7 fois plus de pages.
Pour comparer les deux années, il faut donc regarder **l'écart entre les pages** plutôt que les valeurs elles-mêmes.

### Le centre de Wikipédia : 2008 et 2018

| # | 2008 | PR 2008 | 2018 (rappel) |
|---|---|---|---|
| 1 | United States | 3,4988e-3 | United States |
| 2 | United Kingdom | 1,4123e-3 | World War II |
| 3 | 2007 | 1,2939e-3 | United Kingdom |
| 4 | Germany | 1,1991e-3 | Germany |
| 5 | 2006 | 1,1828e-3 | The New York Times |
| 6 | England | 1,1591e-3 | Association football |
| 7 | Race and ethnicity in the United States Census | 1,1013e-3 | List of sovereign states |
| 8 | Canada | 1,0725e-3 | Race and ethnicity in the United States Census |
| 9 | 2005 | 9,908e-4 | India |
| 10 | World War II | 9,046e-4 | Canada |
| 11 | Australia | 8,281e-4 | New York City |
| 12 | 2004 | 8,151e-4 | Animal |
| 13 | Japan | 7,996e-4 | Catholic Church |
| 14 | English language | 7,722e-4 | China |
| 15 | India | 7,687e-4 | Australia |
| 16 | Italy | 7,220e-4 | Italy |
| 17 | 2003 | 6,591e-4 | London |
| 18 | London | 6,440e-4 | Japan |
| 19 | Spain | 6,129e-4 | Russia |
| 20 | 2001 | 6,032e-4 | England |

**Ce qui n'a pas changé :** **United States** est le centre de Wikipédia dans les deux cas, et la plupart des pays (Royaume-Uni, Allemagne, Canada, Inde, Australie, Japon, Italie) restent dans le top 20.

**Ce qui a changé :**
- En 2008, United States était encore plus dominante : son rang était **2,5 fois** celui de la 2ᵉ page (contre environ 2 fois en 2018). Le Wikipédia de 2008 était encore plus centré sur les États-Unis.
- **Six années** (2001, 2003 à 2007) sont dans le top 20 de 2008 et ont toutes disparu en 2018. À l'époque, l'habitude était de mettre un lien sur presque chaque date citée dans un article ; cette habitude a ensuite été abandonnée, et ces pages ont perdu leurs liens.
- En 2018 apparaissent des pages qui structurent l'encyclopédie devenue plus grande : *The New York Times* (cité comme source), *Animal* (fiches des espèces), *List of sovereign states*, *Association football* (des milliers d'articles sur des joueurs et des clubs).

### Le voisinage de Nantes : 2008 et 2018

| # | PPR 2008 | score 2008 | PPR 2018 (rappel) |
|---|---|---|---|
| 1 | Nantes | 0,1696 | Nantes |
| 2 | Departments of France | 2,681e-3 | Departments of France |
| 3 | Communes of France | 2,229e-3 | Communes of France |
| 4 | United States | 2,154e-3 | Paris |
| 5 | Germany | 1,939e-3 | World War II |
| 6 | 2007 | 1,846e-3 | Loire-Atlantique |
| 7 | England | 1,823e-3 | Loire |
| 8 | Loire-Atlantique | 1,817e-3 | United States |
| 9 | Paris | 1,769e-3 | Brittany |
| 10 | 2006 | 1,709e-3 | Pays de la Loire |
| 11 | Nantes Cathedral | 1,705e-3 | Germany |
| 12 | Château des ducs de Bretagne | 1,679e-3 | United Kingdom |
| 13 | Claude Cahun | 1,656e-3 | Communes of the Loire-Atlantique department |
| 14 | Brittany | 1,632e-3 | Prefectures in France |
| 15 | 2005 | 1,610e-3 | Italy |
| 16 | French language | 1,523e-3 | Marseille |
| 17 | Latin | 1,487e-3 | Latin |
| 18 | London | 1,472e-3 | Nantes Metropolis |
| 19 | 2004 | 1,471e-3 | French Revolution |
| 20 | Pays de la Loire | 1,448e-3 | Spain |

| # | rapport PPR/PR 2008 | rapport 2008 | rapport PPR/PR 2018 (rappel) |
|---|---|---|---|
| 1 | Nantes | 17 194 | Nantes |
| 2 | Alain Barbe-Torte | 9 006 | Château des Ducs de Bretagne |
| 3 | Passage Pommeraye | 9 006 | Brittany (region) |
| 4 | Castle of the Dukes of Brittany | 9 006 | Ile de Nantes |
| 5 | Nantes cathedral | 9 006 | West France |
| 6 | Théâtre Graslin | 8 874 | Passage Pommeraye |
| 7 | Université de Nantes | 8 769 | Coupes de France |
| 8 | Chronicle of Nantes | 8 768 | Palais de la Bourse (Nantes) |
| 9 | Notre-Dame-des-Landes | 7 986 | Cantons of Nantes |
| 10 | Machines of the Isle of Nantes | 7 791 | Paul-Louis Rossi |
| 11 | La Roche sur Yon | 6 620 | Fouace |
| 12 | Lucy Schwob | 6 569 | Île de Nantes |
| 13 | Duchess of Brittany | 6 343 | Tour Bretagne |
| 14 | Jean Graton | 6 009 | Johanna Rolland |
| 15 | École des mines de Nantes | 5 678 | Order of the Ladies of the Cord |
| 16 | Préfectures in France | 5 669 | Estuaire (biennale) |
| 17 | Claire Bretécher | 5 303 | A Little Tour in France |
| 18 | Jean-Marc Ayrault | 5 291 | Timeline of Nantes |
| 19 | Tri Yann | 5 213 | École de design Nantes Atlantique |
| 20 | Nantes Atlantique Airport | 5 183 | Piriac-sur-Mer |

(Comme en 2018, nous avons gardé les pages avec un PPR d'au moins 10⁻⁵. Les trois limites testées gardent 83 326, 9 067 et 600 pages, et donnent les mêmes 20 pages.)

**Ce qui n'a pas changé :** les pages qui décrivent l'organisation de la France (départements, communes) arrivent juste après Nantes, et certains monuments sont présents dans les deux classements (Château des ducs de Bretagne, Passage Pommeraye).

**Ce qui a changé :**
- **En 2008, la page Nantes avait beaucoup moins de liens** : environ **162**, contre environ 585 en 2018 (même calcul qu'en partie 3). Chaque lien recevait donc une plus grosse part. C'est pour ça que des pages locales (la cathédrale, le château, l'artiste Claude Cahun) entrent dans le top 20 du PPR de 2008. En 2018, cette part est diluée entre plus de liens, et les pages générales prennent leur place.
- **Les années (2004 à 2007) sont aussi présentes vue depuis Nantes en 2008**, pour la même raison que dans le PR général.
- **Le classement du rapport PPR/PR reflète l'actualité de chaque époque :**
  - le **maire** est Jean-Marc Ayrault en 2008, et Johanna Rolland (maire depuis 2014) en 2018 ;
  - en 2008, on trouve **Notre-Dame-des-Landes** et l'**aéroport Nantes Atlantique**, liées au projet de nouvel aéroport, déjà très discuté à l'époque ;
  - en 2018, le classement contient davantage de pages sur les quartiers, la culture et la gastronomie (**Île de Nantes**, la biennale **Estuaire**, la **fouace**).

**Conclusion :** en dix ans, le centre de Wikipédia n'a presque pas bougé (les États-Unis et les grands pays). Le voisinage de Nantes, lui, a été beaucoup enrichi : en 2018, la page Nantes a environ 3,6 fois plus de liens, et elle pointe vers des pages plus variées sur la ville.
