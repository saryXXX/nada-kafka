# Implementation Plan - Node.js Microservices Architecture (REST, GraphQL, gRPC, Kafka 4 KRaft, Embedded DB)

This document details the implementation plan for the E-Commerce Microservices project. The architecture uses **Node.js** (TypeScript) with **gRPC** for internal service communication, **REST** and **GraphQL** for client-to-gateway communication, **Apache Kafka 4** (using KRaft mode, ZooKeeper-less) for asynchronous event-driven communication (Saga Pattern), and independent embedded **SQLite** databases for storage.

---

## User Review Required

> [!IMPORTANT]
> - **Kafka 4 & KRaft Mode**: We will run Kafka 4.0 in ZooKeeper-less (KRaft) mode. This reduces resource consumption and simplifies configuration. We will use the official Apache Kafka Docker image (`apache/kafka:latest` or `apache/kafka:4.0.0`).
> - **Embedded Databases**: We will use SQLite (`better-sqlite3`) as the embedded database for each service. Each microservice will manage its own embedded database file (`user.db`, `product.db`, and `order.db`) stored locally within its respective directory.
> - **TypeScript vs JavaScript**: We propose using **TypeScript** for the entire project because it provides outstanding type safety for gRPC service contracts, GraphQL resolvers, and Kafka payloads.

---

## Proposed Architecture & Subject

We will implement an **E-Commerce Marketplace** with 3 microservices and 1 API Gateway:

```mermaid
graph TD
    Client[Client Browser / Test Tool] -- REST / GraphQL --> Gateway[API Gateway]
    Gateway -- gRPC --> UserService[User Service]
    Gateway -- gRPC --> ProductService[Product Service]
    Gateway -- gRPC --> OrderService[Order Service]

    UserService -- SQLite-Embedded --> UserDB[(user.db)]
    ProductService -- SQLite-Embedded --> ProductDB[(product.db)]
    OrderService -- SQLite-Embedded --> OrderDB[(order.db)]

    OrderService -- "order.created" --> Kafka[Kafka Broker KRaft]
    Kafka -- "order.created" --> ProductService
    Kafka -- "order.created" --> UserService
    
    ProductService -- "inventory.reserved / inventory.failed" --> Kafka
    UserService -- "payment.completed / payment.failed" --> Kafka

    Kafka -- "events" --> OrderService
```

### Microservices & Embedded Database Responsibilities

1. **User Service**:
   - Manages user profiles (ID, Name, Email, Wallet Balance).
   - Database: `user.db` (SQLite - Embedded in-process).
   - gRPC service: `UserService`.
   - Kafka Consumer: Listens to `order.created` events to deduct wallet balance.
   - Kafka Producer: Emits `payment.completed` or `payment.failed`.

2. **Product Service**:
   - Manages catalog and stock (ID, Name, Price, Stock Quantity).
   - Database: `product.db` (SQLite - Embedded in-process).
   - gRPC service: `ProductService`.
   - Kafka Consumer: Listens to `order.created` to reserve stock or `payment.failed` to restock.
   - Kafka Producer: Emits `inventory.reserved` or `inventory.failed`.

3. **Order Service**:
   - Manages orders (ID, UserID, ProductID, Quantity, Total Price, Status: `PENDING`, `COMPLETED`, `FAILED`).
   - Database: `order.db` (SQLite - Embedded in-process).
   - gRPC service: `OrderService`.
   - Kafka Producer: Emits `order.created`.
   - Kafka Consumer: Listens to `inventory.reserved`, `inventory.failed`, `payment.completed`, `payment.failed` to finalize or fail orders.

---

## Proposed Changes

We will create a multi-package Node.js repository structure.

### Kafka 4.0 KRaft Docker Setup (`docker-compose.yml`)

The Kafka setup utilizes the official Apache Kafka Docker image in KRaft mode, eliminating the ZooKeeper dependency.

```yaml
version: '3.8'

services:
  kafka:
    image: apache/kafka:latest
    container_name: kafka
    ports:
      - "9092:9092"
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: 'broker,controller'
      KAFKA_LISTENERS: 'PLAINTEXT://:9092,CONTROLLER://:9093'
      KAFKA_ADVERTISED_LISTENERS: 'PLAINTEXT://localhost:9092'
      KAFKA_CONTROLLER_LISTENER_NAMES: 'CONTROLLER'
      KAFKA_CONTROLLER_QUORUM_VOTERS: '1@localhost:9093'
      KAFKA_CLUSTER_ID: 'Mk3OEYBSD34fcwNTJENDM2Qk'
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
    volumes:
      - kafka_data:/var/lib/kafka/data

volumes:
  kafka_data:
```

### Project Directory Structure

```text
grpc-kafka-microservices/
├── docker-compose.yml
├── package.json
├── gateway/
│   ├── src/
│   │   ├── index.ts           # Main Gateway entry
│   │   ├── rest/              # Express REST routes
│   │   ├── graphql/           # GraphQL schema & resolvers
│   │   └── grpc/              # gRPC client wrappers
│   ├── proto/                 # Shared proto files
│   └── package.json
├── services/
│   ├── user-service/
│   │   ├── src/
│   │   │   ├── index.ts       # gRPC Server & Kafka consumer/producer
│   │   │   └── db.ts          # SQLite Embedded DB connection
│   │   ├── proto/             # Service-specific proto symlink/copy
│   │   └── package.json
│   ├── product-service/
│   │   ├── src/
│   │   │   ├── index.ts
│   │   │   └── db.ts          # SQLite Embedded DB connection
│   │   ├── proto/
│   │   └── package.json
│   └── order-service/
│       ├── src/
│       │   ├── index.ts
│       │   └── db.ts          # SQLite Embedded DB connection
│       ├── proto/
│       └── package.json
└── shared/
    └── proto/                 # Centralized Protobuf contracts
        ├── user.proto
        ├── product.proto
        └── order.proto
```

---

## Phase-by-Phase Implementation Plan

### Phase 1: Environment Setup
- Initialize the root workspace and package.json.
- Create `docker-compose.yml` for Apache Kafka 4.0 in KRaft mode.
- Define central Protobuf contracts (`shared/proto/user.proto`, `shared/proto/product.proto`, `shared/proto/order.proto`).

### Phase 2: Microservices & Embedded Databases
- Implement **User Service** with `better-sqlite3` (writing to local `user.db` file) and a gRPC server.
- Implement **Product Service** with `better-sqlite3` (writing to local `product.db` file) and a gRPC server.
- Implement **Order Service** with `better-sqlite3` (writing to local `order.db` file) and a gRPC server.
- Seed mock data (users, products) into respective SQLite databases on start if empty.

### Phase 3: API Gateway
- Setup Express API Gateway for **REST** client interaction (endpoints: GET/POST/PUT/DELETE for users, products, orders).
- Setup Apollo Server Express middleware for **GraphQL** queries & mutations.
- Implement gRPC clients inside the gateway connecting to the three services.

### Phase 4: Kafka Event-Driven Workflow
- Setup `kafkajs` helper files.
- Wire up Kafka event consumer/producer in each microservice to handle the asynchronous checkout/Saga flow:
  1. REST/GraphQL initiates Order via Order gRPC service.
  2. Order Service stores order as `PENDING` and publishes `order.created` event.
  3. User Service consumes `order.created` -> checks balance -> deducts balance -> publishes `payment.completed` (or `payment.failed`).
  4. Product Service consumes `order.created` -> checks stock -> decrements stock -> publishes `inventory.reserved` (or `inventory.failed`).
  5. Order Service consumes these events:
     - If both succeed: Updates order status to `COMPLETED`.
     - If payment fails: Updates order to `FAILED`, publishes `compensation.restock` to restock items.
     - If inventory fails: Updates order to `FAILED`, publishes `compensation.refund` to refund wallet balance.

### Phase 5: Testing and Integration
- Create scripts to run everything (using concurrently/workspaces).
- Provide postman collections / sample requests for verification of REST, GraphQL, and the Kafka flows.

---

## Verification Plan

### Automated / Semi-Automated Verification
- **gRPC connection**: Verify API gateway successfully queries data from each service.
- **REST CRUD Operations**:
  - `GET /users`, `POST /users`
  - `GET /products`, `POST /products`
  - `GET /orders`, `POST /orders`
- **GraphQL Queries & Mutations**:
  - Query: `getUser`, `getProduct`, `getOrder`
  - Mutation: `createUser`, `createProduct`, `createOrder`
- **Kafka Flow**:
  - Place an order. Verify order status transitions from `PENDING` to `COMPLETED`.
  - Place an order with insufficient funds. Verify order status transitions to `FAILED` and product stock is not decremented (or restored).
  - Place an order with insufficient stock. Verify order status transitions to `FAILED` and user balance is not decremented (or restored).

### Manual Verification
- View SQLite databases directly using terminal CLI tool `sqlite3` or check logs to verify correct data insertion.
- Monitor Kafka topics via docker-compose console logs or Kafka GUI if configured.
