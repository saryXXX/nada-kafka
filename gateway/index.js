import express from 'express';
import cors from 'cors';
import grpc from '@grpc/grpc-js';
import protoLoader from '@grpc/proto-loader';
import { join, dirname } from 'path';
import { fileURLToPath } from 'url';
import { ApolloServer } from '@apollo/server';
import { expressMiddleware } from '@apollo/server/express4';

const __dirname = dirname(fileURLToPath(import.meta.url));

// Setup gRPC Clients
const USER_PROTO = join(__dirname, '../shared/proto/user.proto');
const userDef = protoLoader.loadSync(USER_PROTO, { keepCase: true, longs: String, enums: String, defaults: true, oneofs: true });
const userProto = grpc.loadPackageDefinition(userDef).user;
const userClient = new userProto.UserService('localhost:50051', grpc.credentials.createInsecure());

const PRODUCT_PROTO = join(__dirname, '../shared/proto/product.proto');
const productDef = protoLoader.loadSync(PRODUCT_PROTO, { keepCase: true, longs: String, enums: String, defaults: true, oneofs: true });
const productProto = grpc.loadPackageDefinition(productDef).product;
const productClient = new productProto.ProductService('localhost:50052', grpc.credentials.createInsecure());

const ORDER_PROTO = join(__dirname, '../shared/proto/order.proto');
const orderDef = protoLoader.loadSync(ORDER_PROTO, { keepCase: true, longs: String, enums: String, defaults: true, oneofs: true });
const orderProto = grpc.loadPackageDefinition(orderDef).order;
const orderClient = new orderProto.OrderService('localhost:50053', grpc.credentials.createInsecure());

// Promisified gRPC Wrappers
const userGrpc = {
  listUsers: () => new Promise((resolve, reject) => {
    userClient.ListUsers({}, (err, res) => err ? reject(err) : resolve(res.users || []));
  }),
  getUser: (id) => new Promise((resolve, reject) => {
    userClient.GetUser({ id }, (err, res) => err ? reject(err) : resolve(res));
  }),
  createUser: (name, email, balance) => new Promise((resolve, reject) => {
    userClient.CreateUser({ name, email, balance }, (err, res) => err ? reject(err) : resolve(res));
  }),
};

const productGrpc = {
  listProducts: () => new Promise((resolve, reject) => {
    productClient.ListProducts({}, (err, res) => err ? reject(err) : resolve(res.products || []));
  }),
  getProduct: (id) => new Promise((resolve, reject) => {
    productClient.GetProduct({ id }, (err, res) => err ? reject(err) : resolve(res));
  }),
  createProduct: (name, price, stock) => new Promise((resolve, reject) => {
    productClient.CreateProduct({ name, price, stock }, (err, res) => err ? reject(err) : resolve(res));
  }),
};

const orderGrpc = {
  listOrders: () => new Promise((resolve, reject) => {
    orderClient.ListOrders({}, (err, res) => err ? reject(err) : resolve(res.orders || []));
  }),
  getOrder: (id) => new Promise((resolve, reject) => {
    orderClient.GetOrder({ id }, (err, res) => err ? reject(err) : resolve(res));
  }),
  createOrder: (userId, productId, quantity) => new Promise((resolve, reject) => {
    orderClient.CreateOrder({ userId, productId, quantity }, (err, res) => err ? reject(err) : resolve(res));
  }),
};

// Express Setup
const app = express();
app.use(cors());
app.use(express.json());

// REST - Users
app.get('/api/users', async (req, res) => {
  try {
    const users = await userGrpc.listUsers();
    res.json(users);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

app.get('/api/users/:id', async (req, res) => {
  try {
    const user = await userGrpc.getUser(req.params.id);
    res.json(user);
  } catch (err) {
    res.status(404).json({ error: err.message });
  }
});

app.post('/api/users', async (req, res) => {
  try {
    const { name, email, balance } = req.body;
    const user = await userGrpc.createUser(name, email, parseFloat(balance));
    res.status(201).json(user);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// REST - Products
app.get('/api/products', async (req, res) => {
  try {
    const products = await productGrpc.listProducts();
    res.json(products);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

app.get('/api/products/:id', async (req, res) => {
  try {
    const product = await productGrpc.getProduct(req.params.id);
    res.json(product);
  } catch (err) {
    res.status(404).json({ error: err.message });
  }
});

app.post('/api/products', async (req, res) => {
  try {
    const { name, price, stock } = req.body;
    const product = await productGrpc.createProduct(name, parseFloat(price), parseInt(stock));
    res.status(201).json(product);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// REST - Orders
app.get('/api/orders', async (req, res) => {
  try {
    const orders = await orderGrpc.listOrders();
    res.json(orders);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

app.get('/api/orders/:id', async (req, res) => {
  try {
    const order = await orderGrpc.getOrder(req.params.id);
    res.json(order);
  } catch (err) {
    res.status(404).json({ error: err.message });
  }
});

app.post('/api/orders', async (req, res) => {
  try {
    const { userId, productId, quantity } = req.body;
    const order = await orderGrpc.createOrder(userId, productId, parseInt(quantity));
    res.status(201).json(order);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// GraphQL Setup
const typeDefs = `#graphql
  type User {
    id: ID!
    name: String!
    email: String!
    balance: Float!
  }

  type Product {
    id: ID!
    name: String!
    price: Float!
    stock: Int!
  }

  type Order {
    id: ID!
    userId: ID!
    productId: ID!
    quantity: Int!
    totalPrice: Float!
    status: String!
    paymentStatus: String!
    inventoryStatus: String!
  }

  type Query {
    users: [User!]!
    user(id: ID!): User
    products: [Product!]!
    product(id: ID!): Product
    orders: [Order!]!
    order(id: ID!): Order
  }

  type Mutation {
    createUser(name: String!, email: String!, balance: Float!): User!
    createProduct(name: String!, price: Float!, stock: Int!): Product!
    createOrder(userId: ID!, productId: ID!, quantity: Int!): Order!
  }
`;

const resolvers = {
  Query: {
    users: () => userGrpc.listUsers(),
    user: (_, { id }) => userGrpc.getUser(id),
    products: () => productGrpc.listProducts(),
    product: (_, { id }) => productGrpc.getProduct(id),
    orders: () => orderGrpc.listOrders(),
    order: (_, { id }) => orderGrpc.getOrder(id),
  },
  Mutation: {
    createUser: (_, { name, email, balance }) => userGrpc.createUser(name, email, balance),
    createProduct: (_, { name, price, stock }) => productGrpc.createProduct(name, price, stock),
    createOrder: (_, { userId, productId, quantity }) => orderGrpc.createOrder(userId, productId, quantity),
  },
};

const server = new ApolloServer({
  typeDefs,
  resolvers,
});

await server.start();
app.use('/graphql', expressMiddleware(server));

const PORT = 3000;
app.listen(PORT, () => {
  console.log(`[API Gateway] REST Endpoints: http://localhost:${PORT}/api`);
  console.log(`[API Gateway] GraphQL Playground: http://localhost:${PORT}/graphql`);
});
