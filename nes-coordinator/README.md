# NebulaStream Coordinator
     
The coordinator manages the control flow of a NebulaStream deployment.
     
It accepts statements from frontends, plans queries, stores the requested state in the coordinator catalog, and coordinates query execution on workers.  
Workers execute query fragments and exchange data directly with each other.
     
The coordinator controls their lifecycle and records their state, but it does not process the data stream.
     
## Role in the System
   
The coordinator connects NebulaStream frontends to the workers that execute queries.  
Frontends submit coordinator statements, and the coordinator records their effects in the catalog.  
The catalog stores workers and queries.  
It also stores the sources, sinks, and models used by those queries.  
The coordinator uses this state to control query fragments on the workers.  
The workers execute these fragments and exchange stream data directly with each other.

```mermaid
%%{init: {"flowchart": {"nodeSpacing": 15, "rankSpacing": 25, "diagramPadding": 4, "useMaxWidth": false}, "themeVariables": {"fontSize": "12px"}}}%%
flowchart TB
    User[User or Application]

    subgraph Frontends
        direction TB
        CLI[NebuCLI]
        REPL[NebulaStream REPL]
    end

    Coordinator[Coordinator]
    Catalog[(Coordinator Catalog)]

    subgraph Workers
        direction TB
        Worker1[Worker]
        Worker2[Worker]
        WorkerN[Worker]
    end

    User -->|SQL statements| Frontends
    Frontends -->|Submit statements| Coordinator
    Coordinator <--> Catalog
    Coordinator -->|Start, stop, and inspect query fragments| Workers
    Worker1 <-.->|Data streams| Worker2
    Worker2 <-.->|Data streams| WorkerN
```

## Statements

A frontend submits one SQL statement at a time.  
Every kind of catalog entry has statements that create, show, and drop it:

| Entry           | Statements                                                                                      |
|-----------------|-------------------------------------------------------------------------------------------------|
| Worker          | `CREATE WORKER`, `SHOW WORKERS`, `SHOW VERSION`, `DROP WORKER`                                  |
| Logical source  | `CREATE LOGICAL SOURCE`, `SHOW LOGICAL SOURCES`, `DROP LOGICAL SOURCE`                          |
| Physical source | `CREATE PHYSICAL SOURCE`, `SHOW PHYSICAL SOURCES`, `DROP PHYSICAL SOURCE`                       |
| Sink            | `CREATE SINK`, `SHOW SINKS`, `DROP SINK`                                                        |
| Model           | `CREATE MODEL`, `SHOW MODELS`, `DROP MODEL`                                                     |
| Query           | `SELECT ... INTO ...`, `CREATE QUERY`, `EXPLAIN`, `SHOW QUERIES`, `STOP QUERY`, `DROP QUERY`    |

The [handle documentation](coordinator/src/handle.rs) shows each statement and its result.

## Worker registration

The standalone coordinator listens on `127.0.0.1:7373` for HTTP and `127.0.0.1:7374` for gRPC.
Use `--http-listen` (also `--listen`) and `--grpc-listen` to change the addresses.
Both accept wildcard addresses and port zero. Startup prints the bound gRPC address first, then the HTTP address.
If the gRPC service stops unexpectedly, SQL and worker reconciliation continue. Restart the coordinator to accept joins again.

The [WorkerJoin RPC](../grpc/CoordinatorRPCService.proto) registers a remote worker directly in the catalog.
The reply confirms that the registration committed. The worker appears in `SHOW WORKERS` as `Active` only after a successful status probe.
Repeating the same name, control address, data address and capacity preserves the worker's configuration and links.
A worker can change its registration after removal finishes.

Worker names are case-sensitive across gRPC, SQL and YAML. The keys `worker-1`, `Worker-1` and `WORKER-1` select different workers.
Keys must match `[A-Za-z0-9][A-Za-z0-9._-]{0,254}`.
For example, `CREATE WORKER "Worker-1.example.org"` registers the key `Worker-1.example.org`.
Use `'Worker-1.example.org'` in SQL filters, `DOWNSTREAM`, `SOURCE.WORKER` and `SINK.WORKER`.

Worker addresses in gRPC, SQL and YAML require a nonzero port and a DNS hostname, IPv4 address or bracketed IPv6 address.
Use distinct control and data addresses, such as `worker-1:8080` and `worker-1:9090`.
Unspecified IP addresses such as `0.0.0.0` and `[::]` are valid only for binding.
DNS labels allow 1 to 63 ASCII letters, digits or hyphens, with no leading or trailing hyphen.
The catalog stores DNS hostnames in lowercase, preserves a trailing dot and uses canonical IP spelling.

Older development catalogs are neither migrated nor reset.
Previously accepted addresses such as `worker-1_bad:8080` can prevent a worker scan from completing.
An older spelling such as `WORKER-1:8080` can also bypass uniqueness checks against `worker-1:8080`.

### Register a standalone worker on startup

Pass `--hostname` after the worker's `--` separator to enable registration.
Use a hostname that the coordinator and other workers can resolve and reach.
The full hostname, including its case, becomes the catalog key.
Set `--name` to change only the key.
If you omit all registration options, you can still register the worker with `CREATE WORKER`.

The worker binds its control listener to `--grpc` and advertises the normalized hostname with the port that gRPC actually bound.
The data address defaults to the same host on port 9090 unless you set `--data_address`.
The worker contacts the coordinator at `127.0.0.1:7374` by default.
Across containers, bind the coordinator's gRPC listener to a reachable interface and set `--coordinator` to its network address.
Registration creates no downstream links.

### Docker Compose

These [packaged images](../cmake/PackageDockerImages.cmake) use the default local tag.
The coordinator image already binds HTTP to `0.0.0.0:7373`.
Save the following as `compose.yaml` and run `docker compose up -d`.

```yaml
services:
  coordinator:
    image: nebulastream/nes-coordinator:local
    command: ["--grpc-listen", "0.0.0.0:7374"]
  worker-1:
    image: nebulastream/nes-worker:local
    command: ["--", "--grpc=worker-1:8080", "--hostname=worker-1", "--coordinator=coordinator:7374"]
```

Check the registration from inside the coordinator container.
After the first successful probe, `worker-1` has `current_state` set to `Active`, `host_addr` set to `worker-1:8080` and `data_addr` set to `worker-1:9090`.

```sh
docker compose exec -T coordinator curl -fsS --data-binary 'SHOW WORKERS' http://localhost:7373/sql
```

### Kubernetes

Give each replica a [stable DNS name](https://kubernetes.io/docs/concepts/workloads/controllers/statefulset/#stable-network-id) with a StatefulSet and a headless Service.
The shared Service name can resolve to multiple Pods, so each worker advertises its own Pod address.
For example, Pod `worker-0` registers as `worker-0.workers.default.svc.cluster.local`.

This example assumes the `default` namespace, the `cluster.local` domain and a Service called `coordinator` that exposes gRPC on port 7374.
Make the worker image available on each node or replace the image reference with a tag that the cluster can pull.

```yaml
apiVersion: v1
kind: Service
metadata:
  name: workers
spec:
  clusterIP: None
  selector:
    app: worker
  ports:
    - name: control
      port: 8080
    - name: data
      port: 9090
---
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: worker
spec:
  serviceName: workers
  replicas: 2
  selector:
    matchLabels:
      app: worker
  template:
    metadata:
      labels:
        app: worker
    spec:
      containers:
        - name: worker
          image: nebulastream/nes-worker:local
          env:
            - name: POD_NAME
              valueFrom:
                fieldRef:
                  fieldPath: metadata.name
          args:
            - "--"
            - "--grpc=0.0.0.0:8080"
            - "--hostname=$(POD_NAME).workers.default.svc.cluster.local"
            - "--coordinator=coordinator:7374"
```

## Internal Architecture
 
The Rust runtime separates request processing from reconciliation, with the catalog acting as their shared source of truth.

```mermaid
flowchart TB
    Request[SQL or parsed statement]

    subgraph Runtime[Rust coordinator runtime]
        direction TB

        Handler[RequestHandler]
        Planner[SQL Planner]
        Catalog[(Catalog)]
        Controller[Controller]
        WorkerTasks[Worker Tasks]
        FragmentTasks[Query Fragment Tasks]

        Handler <-->|Plan raw SQL| Planner
        Handler -->|Commit desired state| Catalog
        Catalog -->|Read desired state| Controller
        Controller -->|Manage workers| WorkerTasks
        WorkerTasks -->|Manage assigned fragments| FragmentTasks

        FragmentTasks -.->|Persist observed state| Catalog
        Catalog -.->|Resolve waiting requests| Handler
    end

    Worker[Workers]

    Request --> Handler
    FragmentTasks <-->|Start, stop, and read status| Worker
```

The request handler accepts raw SQL or an already parsed coordinator statement.  
For raw SQL, it invokes the SQL planner, which uses catalog information to produce a typed statement and its placed query fragments.  
The request handler applies the result in one catalog transaction and records the desired state.  
It then returns immediately or waits for the catalog to satisfy the requested condition.

The controller starts the reconciliation process by reading the desired state from the catalog and managing the corresponding worker tasks.  
Each worker task manages the query fragments assigned to its worker.  
The fragment tasks drive the fragment lifecycle and persist observed state changes in the catalog.  
These changes allow the request handler to resolve waiting requests.  
The catalog derives the overall query state from the observed states of its fragments.

## Reconciliation

Reconciliation continues until the state observed on the workers matches the desired state stored in the catalog.  
Notifications allow the controller to react quickly when the catalog changes.  
Periodic reads ensure that reconciliation continues even when a notification is missed.  
Storing catalog state durably allows the coordinator to continue reconciliation after a restart.

Dropping a query changes the desired state of its fragments.  
Reconciliation then stops active fragments and records their terminal state.

The same reconciliation process supports remote and embedded workers.  
The controller communicates with remote workers through gRPC and with embedded workers through the language bridge.


## Components

### [Migration](migration/README.md)

The `migration` crate defines and applies the catalog schema.
Its migrations create the tables, indexes, and triggers that enforce catalog invariants and derive state across related rows.


### [Model](model/README.md)

The `model` crate defines the coordinator catalog and the Rust interfaces used to read and modify it.
It contains catalog entities for workers, sources, sinks, models, queries, and query fragments.
It also defines the desired and observed states used to manage workers and query fragments.


### [Controller](controller/README.md)

The `controller` crate reconciles the catalog with the workers.
It manages the task hierarchy for workers and query fragments and supports remote and embedded worker transports.

### [Request Handler](request-handler/README.md)

The `request-handler` crate processes coordinator requests and applies query wait conditions before returning results.

### [Coordinator](coordinator/src/lib.rs)

Frontends call `coordinator::start` and submit requests through the returned `Handle`.
After the last clone is dropped, the request handler finishes queued statements and the controller stops its worker loops.
A caller can obtain a `stopped()` future before dropping the handle to wait for shutdown or observe a failure.


### [Bridge](bridge/README.md)

The `bridge` connects the Rust coordinator with the C++ frontends, SQL planner, and embedded workers.

## Testing

The [coordinator simulation tests](simulation/README.md) check how the coordinator responds as workers and queries change over time, including during failures and network disruptions.
