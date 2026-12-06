# TP3 : Event-Driven Architecture avec Kafka, Spring Cloud Stream et Kafka Streams

- **Nom / Prénom :** AYOUB SAMY
- **Filière :** BDCC
- **Module :** Architectures pilotées par les événements (Event-Driven Architecture)
- **Date :** 06/12/2026

---

## 1. Objectif

- Démarrer un broker **Kafka** sans Docker, puis avec Docker, et le tester en ligne de commande.
- Développer avec **Spring Cloud Stream** un producer REST, un consumer et un supplier.
- Faire du traitement de flux en temps réel avec **Kafka Streams**.
- Afficher les résultats en temps réel dans une **page web**.

Événement manipulé : `PageEvent` (nom de la page, utilisateur, date, durée de visite en ms). Pages : `P1`, `P2`. Utilisateurs : `U1`, `U2`.

---

## 2. Architecture

```
Navigateur ──GET /publish──► PageEventController ──StreamBridge──► Topic T2 ──► pageEventConsumer (affichage console)

pageEventSupplier (1 événement / 200 ms) ──► Topic T3 ──► kStreamFunction (Kafka Streams)
                                                              │
                                                              ├──► Topic T4 (visites par page)
                                                              └──► State store "count-store"
                                                                          │
index.html ◄── SSE (1 fois / s) ── GET /analytics ◄───────────────────────┘
```

| Topic | Rôle |
|-------|------|
| `T1` | Test avec les outils console de Kafka |
| `T2` | Événements publiés par le contrôleur REST, lus par le consumer |
| `T3` | Flux continu produit par le supplier |
| `T4` | Résultat de Kafka Streams (nombre de visites par page) |

---

## 3. Technologies

- Java 21, Maven
- Spring Boot 4.1.1, Spring Cloud 2025.1.3
- Spring Cloud Stream (binders `kafka` et `kafka-streams`)
- Apache Kafka, Kafka Streams
- Docker / Docker Compose (images Confluent `cp-kafka` et `cp-zookeeper`)
- Smoothie Charts (graphiques temps réel côté navigateur)

### Structure du projet

```
src/main/java/net/ayoub/tp3kafkaspringcloudstream/
├── Tp3KafkaSpringCloudStreamApplication.java
├── conrollers/PageEventController.java   # /publish et /analytics
├── events/PageEvent.java                 # record de l'événement
└── handlers/PageEventHandler.java        # consumer, supplier, Kafka Streams
src/main/resources/
├── application.properties
└── static/index.html                     # page temps réel
docker-compose.yaml
```

---

## 4. Partie 1 : Kafka sans Docker

- Kafka téléchargé et décompressé dans `C:\kafka`.
- Mémoire du broker limitée avant le démarrage : `$env:KAFKA_HEAP_OPTS = "-Xmx512M -Xms512M"`.
- Démarrage du broker en mode **KRaft** (sans Zookeeper) :

```powershell
.\bin\windows\kafka-storage.bat random-uuid
.\bin\windows\kafka-storage.bat format --standalone -t <UUID> -c config\server.properties
.\bin\windows\kafka-server-start.bat config\server.properties
```

**Résultat :** le broker démarre et écoute sur `localhost:9092` (`Kafka Server started`).

![Démarrage du broker Kafka sans Docker](<images/Capture d'écran 2026-12-06 173546.png>)

- Test du topic `T1` avec un producer et un consumer en console (deux terminaux) :

```powershell
# Terminal 1 : consumer
.\bin\windows\kafka-console-consumer.bat --bootstrap-server localhost:9092 --topic T1

# Terminal 2 : producer
.\bin\windows\kafka-console-producer.bat --bootstrap-server localhost:9092 --topic T1
```

**Résultat :** les messages saisis dans le producer (`hello`, `my name is ayoub samy`) s'affichent dans le consumer.

![Producer et consumer console sur le topic T1](<images/Capture d'écran 2026-12-06 174048.png>)

---

## 5. Partie 2 : Kafka avec Docker

### 5.1 `docker-compose.yaml`

- Deux services : `zookeeper` et `broker` (Kafka).
- Deux listeners : `PLAINTEXT` (port 9092, pour le poste local) et `PLAINTEXT_INTERNAL` (port 29092, entre conteneurs).

```yaml
services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.3.0
    container_name: bdcc-ayoub-zookeeper
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000
    ports:
      - "2181:2181"

  broker:
    image: confluentinc/cp-kafka:7.3.0
    container_name: bdcc-kafka-ayoub-broker
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,PLAINTEXT_INTERNAL:PLAINTEXT
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092,PLAINTEXT_INTERNAL://broker:29092
      KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:9092,PLAINTEXT_INTERNAL://0.0.0.0:29092
      KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT_INTERNAL
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
```

### 5.2 Démarrage

```bash
docker compose up -d
docker ps
```

**Résultat :** les images sont téléchargées, puis les conteneurs Zookeeper et Kafka démarrent.

![docker compose up -d](<images/Capture d'écran 2026-12-06 180009.png>)

![Conteneurs Zookeeper et Kafka dans Docker Desktop](<images/Capture d'écran 2026-12-06 181344.png>)

### 5.3 Commandes de test dans le conteneur

```bash
# Lister les topics
docker exec -it bdcc-kafka-ayoub-broker kafka-topics --bootstrap-server localhost:9092 --list

# Consumer (ajouter --from-beginning pour relire tout l'historique)
docker exec -it bdcc-kafka-ayoub-broker kafka-console-consumer --bootstrap-server localhost:9092 --topic T2

# Producer
docker exec -it bdcc-kafka-ayoub-broker kafka-console-producer --bootstrap-server localhost:9092 --topic T2

# Lire T4 (clé String, valeur Long)
docker exec -it bdcc-kafka-ayoub-broker kafka-console-consumer --bootstrap-server localhost:9092 --topic T4 \
  --property print.key=true --property print.value=true \
  --property key.deserializer=org.apache.kafka.common.serialization.StringDeserializer \
  --property value.deserializer=org.apache.kafka.common.serialization.LongDeserializer
```

**Observations :**
- Le consumer reçoit les messages avec un léger décalage, car il fonctionne par **polling**.
- Sans option, le consumer ne lit que les **nouveaux** messages. `--from-beginning` relit tout le topic.

---

## 6. Partie 3 : Spring Cloud Stream et Kafka Streams

### 6.1 L'événement

```java
public record PageEvent(String name, String user, Date date, long duration) {}
```

### 6.2 Producer : contrôleur REST (`/publish`)

- Crée un `PageEvent` avec un utilisateur aléatoire (`U1` ou `U2`) et une durée aléatoire.
- L'envoie dans le topic passé en paramètre grâce à `StreamBridge`.

```java
@GetMapping("/publish")
public PageEvent publish(String name, String topic) {
    PageEvent event = new PageEvent(name, Math.random() > 0.5 ? "U1" : "U2",
            new Date(), 10 + new Random().nextInt(10000));
    streamBridge.send(topic, event);
    return event;
}
```

- Test : `http://localhost:8081/publish?name=P1&topic=T2` renvoie l'événement en JSON.

### 6.3 Consumer

- Fonction avec une entrée et sans sortie, abonnée au topic `T2`.
- Affiche chaque événement reçu dans la console.

```java
@Bean
public Consumer<PageEvent> pageEventConsumer() {
    return input -> {
        System.out.println("*************");
        System.out.println(input.toString());
        System.out.println("*************");
    };
}
```

### 6.4 Supplier

- Fonction sans entrée qui produit une valeur, appelée automatiquement par Spring.
- Simule un capteur : un `PageEvent` aléatoire toutes les **200 ms** dans le topic `T3`.

```java
@Bean
public Supplier<PageEvent> pageEventSupplier() {
    return () -> new PageEvent(
            Math.random() > 0.5 ? "P1" : "P2",
            Math.random() > 0.5 ? "U1" : "U2",
            new Date(),
            10 + new Random().nextInt(10000));
}
```

### 6.5 Kafka Streams : traitement en temps réel

- Lit le flux `T3` et écrit le résultat dans `T4`.
- Étapes du pipeline :
  - `map` : clé = nom de la page, valeur = durée ;
  - `groupBy` : regroupement par page ;
  - `windowedBy` : fenêtre de **5 secondes** ;
  - `count` : comptage des visites, stocké dans le state store `count-store` ;
  - `toStream` + `map` : résultat (page, nombre de visites).
- Le `filter` sur la durée (> 100 ms) a été testé puis mis en commentaire : toutes les visites sont comptées.

```java
@Bean
public Function<KStream<String, PageEvent>, KStream<String, Long>> kStreamFunction() {
    return input -> input
//          .filter((k, v) -> v.duration() > 100)
            .map((k, v) -> new KeyValue<>(v.name(), v.duration()))
            .groupBy((k, v) -> k, Grouped.with(Serdes.String(), Serdes.Long()))
            .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofSeconds(5)))
            .count(Materialized.as("count-store"))
            .toStream()
            .map((k, v) -> new KeyValue<>(k.key(), v));
}
```

### 6.6 Endpoint `/analytics` (Server-Sent Events)

- Interroge le state store `count-store` avec `InteractiveQueryService`.
- Renvoie chaque seconde le nombre de visites par page sur les **5 dernières secondes** (`text/event-stream`).

```java
@GetMapping(path = "/analytics", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
public Flux<Map<String, Long>> analytics() {
    return Flux.interval(Duration.ofSeconds(1)).map(sequence -> {
        Map<String, Long> map = new HashMap<>();
        ReadOnlyWindowStore<String, Long> store = interactiveQueryService
                .getQueryableStore("count-store", QueryableStoreTypes.windowStore());
        Instant now = Instant.now();
        KeyValueIterator<Windowed<String>, Long> it = store.fetchAll(now.minusMillis(5000), now);
        while (it.hasNext()) {
            KeyValue<Windowed<String>, Long> next = it.next();
            map.put(next.key.key(), next.value);
        }
        return map;
    });
}
```

- Exemple de sortie : `data:{"P1":7,"P2":16}`

### 6.7 Page web temps réel (`static/index.html`)

- S'abonne à `/analytics` avec un `EventSource`.
- Trace deux courbes avec **Smoothie Charts** : `P1` en vert, `P2` en rouge.

```javascript
var source = new EventSource("/analytics");
source.addEventListener("message", function (event) {
    var data = JSON.parse(event.data);
    pages.forEach(function (page, i) {
        courbe[i].append(new Date().getTime(), data[page]);
    });
});
```

**Résultat :** sur `http://localhost:8081/index.html`, les deux courbes évoluent en temps réel.

![Page temps réel : visites de P1 et P2 sur les 5 dernières secondes](<images/Capture d'écran 2026-12-06 221007.png>)

### 6.8 Configuration (`application.properties`)

```properties
spring.application.name=tp3-kafka-spring-cloud-stream
server.port=8081

spring.cloud.function.definition=pageEventConsumer;pageEventSupplier;kStreamFunction

spring.cloud.stream.bindings.pageEventConsumer-in-0.destination=T2

spring.cloud.stream.bindings.pageEventSupplier-out-0.destination=T3
spring.cloud.stream.bindings.pageEventSupplier-out-0.producer.poller.fixed-delay=200

spring.cloud.stream.bindings.kStreamFunction-in-0.destination=T3
spring.cloud.stream.bindings.kStreamFunction-out-0.destination=T4
spring.cloud.stream.kafka.streams.binder.configuration.commit.interval.ms=1000
```

- Chaque fonction est déclarée dans `spring.cloud.function.definition`, séparée par `;`.
- Les bindings suivent la convention `<nomDuBean>-in-0` (entrée) et `<nomDuBean>-out-0` (sortie).
- `commit.interval.ms=1000` : résultats visibles chaque seconde au lieu de 30 s par défaut.

---

## 7. Lancement et tests

```bash
docker compose up -d        # 1. démarrer Kafka
mvn spring-boot:run         # 2. démarrer l'application (port 8081)
```

| URL | Résultat attendu |
|-----|------------------|
| `http://localhost:8081/publish?name=P1&topic=T2` | JSON du `PageEvent`, affiché aussi dans la console par le consumer |
| `http://localhost:8081/analytics` | Flux SSE, une ligne par seconde : `data:{"P1":..,"P2":..}` |
| `http://localhost:8081/index.html` | Deux courbes temps réel (P1 en vert, P2 en rouge) |

---

## 8. Difficultés rencontrées

| Problème | Solution |
|----------|----------|
| Port `9092` déjà utilisé au lancement de Docker Compose | Arrêter l'autre broker Kafka, ou réutiliser celui qui tourne déjà |
| Aucun résultat pendant environ 30 s | `commit.interval.ms=1000` |
| Valeurs illisibles dans le consumer de `T4` | Utiliser `StringDeserializer` pour la clé et `LongDeserializer` pour la valeur |
| Une fonction n'est pas prise en compte | L'ajouter dans `spring.cloud.function.definition` |
| Le consumer console n'affiche pas les anciens messages | Ajouter `--from-beginning` |

---

## 9. Ce que j'ai retenu

- **Kafka** : broker organisé en topics. Le producer écrit, le consumer lit par polling.
- **Spring Cloud Stream** : le code ne dépend pas du broker. Les beans `Supplier`, `Consumer` et `Function` sont reliés aux topics par des bindings.
- **Kafka Streams** : traitement en temps réel (map, groupBy, fenêtres de temps, count) avec un state store interrogeable.
- **Server-Sent Events** : permettent de pousser les résultats vers le navigateur en continu.

## 10. Conclusion

- La chaîne complète fonctionne : le supplier simule un capteur, Kafka transporte les événements, Kafka Streams compte les visites par page sur 5 secondes, et la page web affiche le résultat en direct.
- Prochaine étape : les patterns **Event Sourcing** et **CQRS** avec **Axon**.
