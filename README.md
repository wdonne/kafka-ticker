# Kafka Ticker

This small tool writes a ticker message on a configured Kafka topic and then exits. The message is rounded to the minute. This is an example:

```json
{
  "_id": "22d43593-af7f-4408-8606-30365c7a2f33",
  "time": "2024-04-25T15:12:00Z"
}
```

Consumers of the topic can then do time-related things. It is best to set the retention period of the topic to one minute, which makes the topic a "hot" stream without any history.

## Kubernetes

You can run it as a cron job with a manifest like this:

```yaml
apiVersion: batch/v1
kind: CronJob
metadata:
  name: ticker
  namespace: my-namespace
spec:
  schedule: "* * * * *"
  jobTemplate:
    spec:
      template:
        spec:
          containers:
            - name: ticker
              image: wdonne/kafka-ticker:<version>
              imagePullPolicy: IfNotPresent
              volumeMounts:
                - mountPath: /conf
                  name: config
          volumes:
            - name: config
              configMap:
                name: ticker
          restartPolicy: OnFailure
```

And a config map like this:

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  namespace: my-namespace
  name: ticker
data:
  application.yaml: |
    topic: "ticker"

    kafka:
      request.timeout.ms: "20000"
      bootstrap.servers: "localhost:9092"
      retry.backoff.ms: "500"
      connections.max.idle.ms: "240000"
      client.id: "ticker"
```

The format of the configuration file can be anything described in [Rust Config](https://docs.rs/config/latest/config/). If your configuration has partly secret information and partly non-secret information, then you can load both a secret and a config map. Then you can include one in the other.

|Entry|Mandatory|Description|
|---|---|---|
|kafka|Yes|All Kafka settings come below this entry. So for example, the setting `bootstrap.servers` would go to the entry `kafka.bootstrap.servers`.|
|topic|Yes|The receiving Kafka topic.|


## Docker

Docker images can be found at [https://hub.docker.com/repository/docker/wdonne/kafka-ticker](https://hub.docker.com/repository/docker/wdonne/kafka-ticker).

[![Ask DeepWiki](https://deepwiki.com/badge.svg)](https://deepwiki.com/wdonne/kafka-ticker)
