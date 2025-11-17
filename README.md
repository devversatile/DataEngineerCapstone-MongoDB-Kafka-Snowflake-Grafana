
# 🔄 Stage 1: Install & Setup Kafka
## 1. Install Kafka using Docker

### 1. Make `docker-compose.yml`
- ZooKeeper → runs the cluster (behind the scenes).
- Kafka → message/event streaming backbone.
- Schema Registry → manage Avro/JSON schemas.
- Kafka Connect → plug in sources/sinks (MongoDB, Snowflake, etc.) easily.
- ksqlDB → process Kafka streams with SQL.
- Control Center (UI) → web dashboard to manage and monitor Kafka.
### 2. Start Kafka
``` bash
docker-compose up -d
```
### 3. Verify
Check if Kafka is running:
```bash
docker ps
```
You should see all containers running.
### 4. Access Control Center
```bash
http://127.0.0.1:9021
```

## 2. Test Kafka Basics
### 1. Create a Topic
```bash
docker exec -it kafka kafka-topics --create --topic test-topic --bootstrap-server kafka:9092 --partitions 1 --replication-factor 1
```

### 2. Produce messages
```bash
docker exec -it kafka kafka-console-producer --topic test-topic --bootstrap-server kafka:9092
```
Type:
```bash
hello
world
```

### 3. Consume messages
```bash
docker exec -it kafka kafka-console-consumer --topic test-topic --from-beginning --bootstrap-server kafka:9092
```
✅ If you see your messages, Kafka is healthy.

# 🔄 Stage 2: MongoDB → Kafka (CDC with Debezium)

## 1. Why we need CDC
- A new bid is inserted in `resumes.bids`.
- Debezium detects it in MongoDB’s `oplog`.
- It writes an event to Kafka topic: `mongo.resumes.bids`.

## 2. Add MongoDB Debezium Connector

### 1. Download the MongoDB connector plugin
- Visit Maven: https://repo1.maven.org/maven2/io/debezium/debezium-connector-mongodb/2.7.2.Final/
- Download this file:
    ```bash
    debezium-connector-mongodb-2.7.2.Final-plugin.tar.gz
    ```

### 2. Extract it into your local `plugins/` folder (next to your docker-compose.yml)
- Make `debezium-mongodb` folder and extract here.
    ```bash
    mkdir -p plugins/debezium-mongodb
    tar -xvzf debezium-connector-mongodb-2.7.2.Final-plugin.tar.gz -C plugins/debezium-mongodb
    ```

### 3. Update your `docker-compose.yml` for Connect
- Make sure it’s there
    ```bash
    connect:
      image: confluentinc/cp-kafka-connect:7.7.0
      volumes:
        - ./plugins:/usr/share/confluent-hub-components
      environment:
        CONNECT_PLUGIN_PATH: "/usr/share/java,/usr/share/confluent-hub-components"
    ```

### 4. Recreate containers
- Remove exsisting containers and create new ones.
  ```bash
  docker-compose down -v
  docker-compose up -d
  ```

### 5. Verification
- Verify the plugin is loaded:
  ```bash
  curl http://localhost:8083/connector-plugins
  ```

## 3. Register Debezium MongoDB Connector

### 1. Create a JSON config file `mongo-cdc.json`:
> ⚠️ Notes for MongoDB Atlas + Debezium

Replica Set Requirement
- Debezium CDC requires access to oplog.
- Atlas clusters (M0/M2/M5 free/shared) don’t expose oplog, so CDC won’t work there.
- You need a Replica Set cluster (M10 or higher) or a self-managed MongoDB.

Atlas Network Access
- Whitelist your Docker host’s IP in the Atlas network access settings.

SRV Connection
- Debezium supports `mongodb+srv://` starting from v1.9+.
- Your version (2.7.2) ✅ supports it.

### 2. Register the Connector
- Post it to Kafka Connect:
  ```bash
  curl -X POST -H "Content-Type: application/json" --data @mongo-cdc.json http://localhost:8083/connectors
  ```
At this stage, you can see the topic `mongo.resumes.bids` and `mongo.resumes.users` in http://127.0.0.1

### 3. Verification
```bash
curl http://localhost:8083/connectors/mongo-cdc/status
```
It should show "state":"RUNNING"

## 4. Verify CDC Events in Kafka
 Consume from the topic:
```bash
docker exec -it kafka kafka-console-consumer --topic mongo.resumes.bids --from-beginning --bootstrap-server kafka:9092
```
You should see CDC events when you insert/update/delete documents in `resumes.bids`

# 🔄 Stage 3: Stream Kafka events into Snowflake

## 1. Add Snowflake Sink Connector

### 1. Download Snowflake Kafka Connector
- Go to Maven Central: https://repo1.maven.org/maven2/com/snowflake/snowflake-kafka-connector/
- Pick a stable version (e.g., `3.3.0`)
- Download the tarball, e.g.:
  ```bash
  https://repo1.maven.org/maven2/com/snowflake/snowflake-kafka-connector/3.3.0/snowflake-kafka-connector-3.3.0.jar
  ```

### 2. Place the JAR into your `./plugins/snowflake-kafka-connector/` folder (on host machine):
- Make `snowflake-kafka-connector` folder and move the `snowflake-kafka-connector-3.3.0.jar` file to here.
  ```bash
  mkdir -p plugins/snowflake-kafka-connector
  mv snowflake-kafka-connector-3.3.0.jar plugins/snowflake-kafka-connector/
  ```

### 3. Restart Kafka Connect
- Since `connect` already mounts `./plugins:/usr/share/java`, the connector will be available automatically.
  ```bash
  docker-compose down -v
  docker-compose up -d
  ```

### 4. Verification
- Verify the plugin is loaded:
  ```bash
  curl http://localhost:8083/connector-plugins
  ```

## 2. Add Snowflake Sink Connector
> ⚠️ Notes:
Topic name must match the one from MongoDB CDC (likely `mongo.resumes.bids,mongo.resumes.users`).
### 1. Create a file `snowflake-sink.json`:
🔑 How to Generate and Use a Snowflake Private Key
1. Generate a Private Key
- On your local machine (Git Bash):
  ```bash
  # Generate a 2048-bit RSA private key
  openssl genrsa 2048 | openssl pkcs8 -topk8 -inform PEM -out rsa_key.p8 -nocrypt
  ```
  This creates a file called `rsa_key.p8` → this is your private key file.
  
  👉 Keep this safe; never commit to GitHub.

2. Extract the Public Key
- You need the public key to register with Snowflake:
  ```bash
  openssl rsa -in rsa_key.p8 -pubout -out rsa_key.pub
  ```
  Now you have:
  - `rsa_key.p8` → private key (for Kafka connector).
  - `rsa_key.pub` → public key (for Snowflake user).

3. Register the Public Key in Snowflake
- Log in to Snowflake as an admin (or the user you’ll use for Kafka Connect) and run:
  ```bash
  ALTER USER romanbalanty SET RSA_PUBLIC_KEY='MIIBIjANBgkqh...';
  ```

4. Use the Private Key in Kafka Connector Config
> ⚠️ Important Tips
- Always escape newlines (\n).
- Keep the -----BEGIN PRIVATE KEY----- and -----END PRIVATE KEY-----.
- Wrap the whole key in one JSON string.

### 2. Register the Connector
- Send the config to Kafka Connect REST API:
  ``` bash
  curl -X POST -H "Content-Type: application/json" --data @snowflake-sink.json http://localhost:8083/connectors
  ```

### 3. Verify status
```bash
curl http://localhost:8083/connectors/snowflake-sink/status
```
It should show "state":"RUNNING"

## 3. Verify the Snowflake
Check your Snowflake table:
```bash
  SELECT * FROM RESUMES.PUBLIC.BIDS;
```

## 4. Create a view in Snowflake
> ⚠️ Problem:
In Snowflake, a new table named `MONGO_RESUMES_BIDS_380835032` is created whenever the column definitions in the BIDS table do not match those in the corresponding MongoDB table.

- Solution: You can create the view called as `BIDS_SUMMARY` for `MONGO_RESUMES_BIDS_380835032`
  ```bash
  create or replace view RESUMES.PUBLIC.BIDS_SUMMARY(
    ID,
    JOB_DESC,
    JOB_URL,
    USER,
    STATUS,
    DATE,
    COMPANY_NAME,
    DOCX_URL
  ) as
  SELECT
      after_obj:"_id":"$oid"::STRING AS id,
      after_obj:"job_desc"::STRING   AS job_desc,
      after_obj:"job_url"::STRING   AS job_url,
      after_obj:"user":"$oid"::STRING   AS user,
      after_obj:"status"::STRING   AS status,
      after_obj:"date":"$date"::STRING   AS date,
      after_obj:"company_name"::STRING   AS company_name,
      after_obj:"docx_url"::STRING   AS docx_url
  FROM (
      SELECT PARSE_JSON(PARSE_JSON(RECORD_CONTENT):after::STRING) AS after_obj
      FROM MONGO_RESUMES_BIDS_380835032
  );
  ```

- In the same way, you can create a `USERS_SUMMARY` view for `MONGO_RESUMES_USERS_1061170042` table.
  ```bash
  create or replace view RESUMES.PUBLIC.USERS_SUMMARY(
    ID,
    NAME
  ) as
  SELECT
      after_obj:"_id":"$oid"::STRING AS id,
      after_obj:"name"::STRING   AS name
  FROM (
      SELECT PARSE_JSON(PARSE_JSON(RECORD_CONTENT):after::STRING) AS after_obj
      FROM MONGO_RESUMES_USERS_1061170042
  );
  ```

- Then create a `BIDS_WITH_USERS` view combining `BIDS_SUMMARY` and `USERS_SUMMARY` view.
  ```bash
  create or replace view RESUMES.PUBLIC.BIDS_WITH_USERS(
    JOB_DESC,
    JOB_URL,
    STATUS,
    DATE,
    COMPANY_NAME,
    DOCX_URL,
    USER_NAME
  ) as
  SELECT
      b.job_desc,
      b.job_url,
      b.status,
      b.date,
      b.company_name,
      b.docx_url,
      u.name       AS user_name
  FROM BIDS_SUMMARY b
  LEFT JOIN USERS_SUMMARY u
    ON b.user = u.id;
  ```

# 🔄 Stage 4: Build a dashboard in Grafana

## 1. Set up Grafana

- Sign up at Grafana Cloud (https://grafana.com/products/cloud/)

## 2. Add Snowflake as a Data Source in Grafana

1. In Grafana, go to **Configuration → Data Sources**.
2. Click **Add data source**.
3. Select **Snowflake**.
4. Configure:
   - **Account** → your Snowflake account.
   - **Warehouse** → name of your compute warehouse.
   - **Database** → where `BIDS_SUMMARY` lives.
   - **Schema** → schema name (e.g., `PUBLIC`).
   - **Role** → optional, defaults to your login role.
   - **Authentication** → usually Username/Password or OAuth.
   - Test & Save.

## 3. Create a Panel for Your Query

1. Go to **Dashboards → New Panel**.
2. Select your **Snowflake data source**.
3. Paste in the query:
    ```bash
    SELECT 
        USER_NAME,
        COUNT(*) AS total_bids_today
    FROM BIDS_WITH_USERS
    WHERE DATE::DATE = CURRENT_DATE
    GROUP BY USER_NAME
    ORDER BY total_bids_today DESC;
    ```
4. Pick a **Table** or **Bar chart** visualization.

## 4. Add an Alert

1. In the panel editor, switch to the **Alert** tab.
2.  Click **Create Alert Rule**.
3. Define your condition. For example:
   - Expression: `total_bids_today`
   - Condition: `IS ABOVE 10`
   - (This means if a user submits more than 10 bids today, the alert will fire.)
4. Set **evaluation interval** (e.g., Selecting "None" triggers the alert immediately once the condition is met.).
5. Choose **for duration** (e.g., Selecting "None" means the alert will be back to normal immediately.).

## 5. Configure Notifications

1. Go to **Alerting** → **Contact points**.
2. Add where you want notifications sent:
   - Email
   - Slack
   - Microsoft Teams
   - PagerDuty
3. Connect the contact point to your alert rule.

## 6. Save & Test
1. Save your dashboard with the alert rule.
2. Trigger a test (Grafana lets you simulate alert firing).

# 🔄 Additional commands
## Connector
- Check what connectors are running
  ```bash
  curl http://localhost:8083/connectors
  ```

- Delete a specific connector
  ```bash
  curl -X DELETE http://localhost:8083/connectors/snowflake-sink
  ```

## Topic
- Exec into the Kafka container
  ```bash
  docker exec -it kafka bash
  ```
- List all topics
  ```bash
  kafka-topics --list --bootstrap-server kafka:9092
  ```
- Delete a topic
  ```bash
  kafka-topics --delete --topic mongo.resumes.bids --bootstrap-server kafka:9092
  ```