Kafka Streaming Mini-Pipeline
Description du Projet
Ce projet vise à déployer un mini-pipeline de traitement de données en streaming en temps réel à l’aide d’Apache Kafka.
Il simule un flux de données continu (par exemple, des événements e-commerce ou IoT), depuis la production jusqu'à la consommation, le tout orchestré via Docker et visualisé avec Kafka UI.

L’objectif est de démontrer la capacité à :

Configurer un environnement Big Data conteneurisé
Mettre en œuvre un exemple fonctionnel minimal de producteur/consommateur Kafka
Documenter les problèmes et solutions rencontrés

Outil choisi
Apache Kafka (avec Zookeeper)
Kafka UI (interface web de visualisation)

Pourquoi ce choix ?
Kafka est la solution de référence pour le traitement de flux en temps réel, largement utilisée dans l'industrie pour sa fiabilité, sa scalabilité et sa faible latence. Il s'intègre naturellement dans un écosystème Big Data moderne (data lakes, traitements stream, analytics).
Dans ce projet, Kafka permet de simuler facilement un pipeline de streaming avec un producteur et un consommateur, tout en offrant une bonne visibilité via Kafka UI.

/////////////////// A MODIFIER /////////////////////////////

Étapes d'installation réalisées
Docker Desktop déjà installé et fonctionnel

WSL2 (si sous Windows) activé

Création du fichier docker-compose.yml définissant les services Zookeeper, Kafka Broker et Kafka UI

Lancement des services avec la commande :

bash
docker-compose up -d
Installation des dépendances Python pour le producteur et le consommateur :

bash
pip install -r producer/requirements.txt
pip install -r consumer/requirements.txt
Minimal Working Example
1. Lancer l'infrastructure
bash
docker-compose up -d
2. Créer un topic Kafka
bash
docker exec -it kafka-broker kafka-topics --create --topic events --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
3. Exécuter le consumer (écoute les messages)
bash
python consumer/consumer.py
4. Exécuter le producer (envoie des événements)
bash
python producer/producer.py
Résultat attendu : Les événements JSON (ex: {"order_id": 123, "product": "laptop", "timestamp": "..."}) sont affichés en temps réel dans le terminal du consumer.

/////////////////// A MODIFIER /////////////////////////////

Preuves d'exécution
Screenshots (à ajouter dans /screenshots)
01-docker-running.png – Docker Desktop avec les conteneurs actifs

02-containers-up.png – Output de docker ps

03-kafka-ui-topic.png – Interface Kafka UI montrant le topic events

04-producer.png – Terminal du producer en cours d'exécution

05-consumer.png – Terminal du consumer affichant les messages

Logs (à copier ici après exécution)
text
[PRODUCER LOGS]
...
[CONSUMER LOGS]
...
Kafka dans l'écosystème Big Data
Kafka joue le rôle de système de messagerie distribuée et de bus d'événements dans une architecture Big Data.
Il permet :

Ingestion en temps réel : collecte de flux de données depuis diverses sources (capteurs, logs, applications)

Découplage : séparation entre producteurs et consommateurs de données

Intégration : interface avec des outils comme Spark Streaming, Flink, ou des bases de données (via Kafka Connect)

Stockage temporaire : les données sont conservées dans des topics avec une rétention configurable
Dans un pipeline complet, Kafka est souvent la première étape avant le traitement stream/ batch et le stockage dans un data lake (S3, HDFS) ou un entrepôt de données.

/////////////////// A MODIFIER /////////////////////////////

Challenges rencontrés et solutions
(À compléter après l’implémentation)
Exemple de structure :

Problème : Le consumer ne reçoit pas les messages.
Cause : Mauvais bootstrap-server ou topic inexistant.
Solution : Vérification de la configuration et création explicite du topic.

Problème : Kafka UI inaccessible sur le port 8080.
Cause : Port déjà occupé.
Solution : Modification du port dans docker-compose.yml.

My Setup Notes
(Section obligatoire – à rédiger après avoir surmonté un problème spécifique)

Problème : (Décrire brièvement le souci, par exemple : "Impossible de lancer Kafka Broker : erreur de connexion à Zookeeper")
Logs/Screenshots :

text
[Inclure ici un extrait de log ou une capture d'erreur]
Processus de résolution :

J’ai vérifié les logs de Zookeeper avec docker logs zookeeper.

J’ai constaté que le broker tentait de se connecter avant que Zookeeper ne soit prêt.

J’ai ajouté une dépendance depends_on et un healthcheck dans le docker-compose.yml.

Après redémarrage, les services se sont lancés correctement.

Leçon retenue : Dans un environnement conteneurisé, l'ordre de démarrage et les délais de disponibilité des services sont critiques. Il faut prévoir des mécanismes d'attente ou des vérifications de santé.

/////////////////// A MODIFIER /////////////////////////////

Structure du repository
text
kafka-streaming-mini-pipeline/
├── docker-compose.yml
├── README.md
├── producer/
│   ├── producer.py
│   └── requirements.txt
├── consumer/
│   ├── consumer.py
│   └── requirements.txt
├── data/
│   └── sample_events.json
├── screenshots/
│   ├── 01-docker-running.png
│   ├── 02-containers-up.png
│   ├── 03-kafka-ui-topic.png
│   ├── 04-producer.png
│   └── 05-consumer.png
└── notes/
    └── my-setup-notes.md
