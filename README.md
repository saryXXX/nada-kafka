# 🛒 E-Commerce Microservices Architecture
> A production-grade Node.js microservices ecosystem featuring **gRPC** for low-latency internal communication, **Apache Kafka 4 (KRaft)** for event-driven coordination, **SQLite** for embedded transactional storage, and an **API Gateway** exposing unified **REST** and **GraphQL** APIs.

---

## 🏗️ Architecture Design & Flow

```mermaid
graph TD
    Client[Client / Postman] -- REST / GraphQL --> Gateway[API Gateway]
    
    subgraph Services ["gRPC Services"]
        Gateway -- "gRPC (Port 50051)" --> UserService[User Service]
        Gateway -- "gRPC (Port 50052)" --> ProductService[Product Service]
        Gateway -- "gRPC (Port 50053)" --> OrderService[Order Service]
    end

    subgraph Storage ["Embedded Databases"]
        UserService --> UserDB[(user.db)]
        ProductService --> ProductDB[(product.db)]
        OrderService --> OrderDB[(order.db)]
    end

    subgraph MessageBroker ["Kafka Event Stream"]
        OrderService -- "order.created" --> Broker[Kafka Broker KRaft]
        Broker -- "order.created" --> ProductService
        Broker -- "order.created" --> UserService
        
        ProductService -- "inventory.reserved / inventory.failed" --> Broker
        UserService -- "payment.completed / payment.failed" --> Broker

        Broker -- "payment/inventory events" --> OrderService
        
        OrderService -- "compensation.refund" --> Broker
        Broker -- "compensation.refund" --> UserService
        
        OrderService -- "compensation.restock" --> Broker
        Broker -- "compensation.restock" --> ProductService
    end

    classDef db fill:#f9f,stroke:#333,stroke-width:2px;
    classDef service fill:#bbf,stroke:#333,stroke-width:2px;
    classDef gateway fill:#bfb,stroke:#333,stroke-width:2px;
    classDef broker fill:#fbb,stroke:#333,stroke-width:2px;
    
    class UserDB,ProductDB,OrderDB db;
    class UserService,ProductService,OrderService service;
    class Gateway gateway;
    class Broker broker;
```

### The Saga Transaction Pattern
Distributed transactions are managed using the **Choreographed Saga Pattern** with compensating actions:
1. **Order Initiation**: The API Gateway issues a gRPC request to the `Order Service` to create an order. The order is stored as `PENDING`.
2. **Event Dispatch**: The `Order Service` publishes an `order.created` event to Kafka.
3. **Parallel Processing**:
   - **User Service** checks user balance, deducts funds, and publishes `payment.completed` (or `payment.failed`).
   - **Product Service** checks catalog stock, decrements quantity, and publishes `inventory.reserved` (or `inventory.failed`).
4. **Resolution**: The `Order Service` listens for results. It waits until **both** responses arrive:
   - **Success**: If both are successful, the status changes to `COMPLETED`.
   - **Compensation (Refund)**: If inventory fails but payment succeeded, `Order Service` publishes `compensation.refund`. `User Service` refunds the wallet balance. Order marked as `FAILED`.
   - **Compensation (Restock)**: If payment fails but inventory succeeded, `Order Service` publishes `compensation.restock`. `Product Service` returns the items to stock. Order marked as `FAILED`.

---

## 🗄️ Directory Structure
```text
nada-kafka/
├── gateway/                  # API Gateway
│   └── index.js              # REST (Express) & GraphQL (Apollo Server) setup
├── services/                 # Microservices
│   ├── user-service/         # Wallet balance & profile service
│   ├── product-service/      # Inventory and product service
│   └── order-service/        # Order tracker & Saga orchestrator
├── shared/                   # Shared resources
│   ├── proto/                # Protocol Buffer Contracts
│   └── kafka.js              # Shared KafkaJS wrapper with retry functionality
├── postman_collection.json   # Ready-to-import Postman testing profile
├── install.sh / run.sh       # Unix startup scripts
└── install.bat / run.bat     # Windows startup scripts
```

---

## ⚙️ Service Catalog & Ports

| Service | Port | Database | Responsibilities |
| :--- | :--- | :--- | :--- |
| **API Gateway** | `3000` | — | REST Router & Apollo GraphQL Server. Translates client requests to gRPC. |
| **User Service** | `50051` | `user.db` | User profiles, wallet balances, payments, refunds. |
| **Product Service**| `50052` | `product.db` | Catalog lookup, inventory check, reservations, restocks. |
| **Order Service** | `50053` | `order.db` | Checkout orchestrator, Saga transaction monitoring. |
| **Kafka KRaft Broker**| `9092` | — | ZooKeeper-less high-speed event streaming. |

---

## 🚀 Installation & Running

### Prerequisites
- Node.js (v18+)
- Docker & Docker Compose

### Unix (macOS / Linux)
```bash
# 1. Install dependencies & start Kafka container
./install.sh

# 2. Launch the services concurrently
./run.sh
```

### Windows (CMD / PowerShell)
```cmd
:: 1. Install dependencies & start Kafka container
install.bat

:: 2. Launch the services concurrently
run.bat
```

---

## 🧪 API & Testing Reference

### REST Endpoints

#### Users
* **Get All**: `GET /api/users`
* **Get Single**: `GET /api/users/:id`
* **Create**: `POST /api/users`
  ```json
  {
    "name": "Sarah",
    "email": "sarah@example.com",
    "balance": 350.00
  }
  ```

#### Products
* **Get All**: `GET /api/products`
* **Get Single**: `GET /api/products/:id`
* **Create**: `POST /api/products`
  ```json
  {
    "name": "Mechanical Keyboard",
    "price": 129.99,
    "stock": 25
  }
  ```

#### Orders
* **Get All**: `GET /api/orders`
* **Get Single**: `GET /api/orders/:id`
* **Create (Checkout)**: `POST /api/orders`
  ```json
  {
    "userId": "user-alice-id-1111",
    "productId": "product-headphones-id-3333",
    "quantity": 1
  }
  ```

---

### GraphQL Queries & Mutations
Endpoint: `POST http://localhost:3000/graphql`

#### Query List
```graphql
query GetStorefrontData {
  users {
    id
    name
    balance
  }
  products {
    id
    name
    price
    stock
  }
}
```

#### Mutation Checkout
```graphql
mutation PlaceNewOrder {
  createOrder(
    userId: "user-charlie-id-3333", 
    productId: "product-phone-id-2222", 
    quantity: 1
  ) {
    id
    totalPrice
    status
  }
}
```

---

## 🔒 Verification Playbook

Import **[postman_collection.json](./postman_collection.json)** into Postman to execute the following Saga validations:

1. **Success Flow**: Alice (`$100.00` balance) buys 1 Headphones (`$99.99`). Alice balance updates to `$0.01` and stock updates to `99`. Order updates to `COMPLETED`.
2. **Out of Funds**: Bob (`$20.00` balance) buys 1 Laptop (`$999.99`). Balance and stock remain unchanged (`10` laptops). Order updates to `FAILED`.
3. **Out of Stock**: Charlie (`$500.00` balance) buys 2 Collectibles (`$100.00` each, only 1 in stock). Charlie is temporarily charged `$200.00` but immediately receives a compensating refund, ending at `$500.00`. Order updates to `FAILED`.
